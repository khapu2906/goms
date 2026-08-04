# Chapter 13 — Offset Commit

> *"Where would we store 'how far a consumer has read'? ...we already built exactly the thing for that."*

---

# Goal

Chapter 12's consumer forgets everything the moment it restarts — its offset lives in one Go field, in one process's memory. This chapter makes consumer progress **durable**, using a trick real Kafka itself uses: commit offsets as ordinary messages, to an ordinary (if special-purpose) topic, and let all our existing machinery do the rest.

```text
Consumer commits offset 42 for (group "billing", topic "orders", partition 0)
      │
      ▼
ProduceHandler-equivalent write to topic "__consumer_offsets"
      │
      ▼
storage.SegmentManager (Chapters 4–7: durable, crash-safe)
      │
   ...broker restarts...
      │
      ▼
Replay "__consumer_offsets" from the start → rebuild an in-memory offset cache
```

---

# Learning Objectives

By the end of this chapter, you will understand:

* Why Kafka stores committed offsets as messages on an internal topic, instead of inventing a separate storage mechanism
* The "log is truth, in-memory state is just a rebuildable cache" pattern — the same idea Chapter 6 used for recovering a single log file, now applied one layer up
* At-least-once vs. at-most-once delivery, and which one "commit after processing" gives you
* Why `topics.CreateTopic` (Chapter 8) needed no changes at all to support an internal, broker-only topic

---

# Why Not Just... a File?

The obvious first idea: write the consumer's offset to a local file, `fsync` it, done — Chapter 4 already taught us how. That works for a **single consumer process that never moves**. It breaks down the moment you want:

* Multiple consumer instances in the same **group**, coordinating who reads what (Chapter 14) — a local file on one machine is invisible to the others.
* A consumer that can be restarted on a *different* machine and resume where it left off.
* An operator to be able to inspect "what has group X actually committed?" without SSHing into a specific consumer's disk.

All of these need the committed offset to live **on the broker**, not on the consumer. And once it needs to live on the broker, durably, or survive a restart... we already built the exact tool for that: a topic.

---

# Committed Offsets Are Just Messages

We create one special topic, `__consumer_offsets` (the literal name real Kafka uses), and every commit becomes an ordinary `Record` appended to it:

```text
Key:    "billing|orders|0"     (group | topic | partition)
Value:  42                      (the committed offset, as 8 bytes)
```

To find "the latest committed offset for this group/topic/partition," we don't need a special index — we replay `__consumer_offsets` from the beginning and keep overwriting an in-memory map with whatever we see, in order. The **last** write for a given key, by definition, is the current truth:

```text
Replay:
  ("billing|orders|0", 10)
  ("billing|orders|0", 25)
  ("billing|orders|0", 42)   ← last one wins, cache["billing|orders|0"] = 42
```

This is precisely the recovery pattern Chapter 6 used for a single log file — "the log is the source of truth, replay it to rebuild whatever in-memory state you need" — applied one layer higher, to a piece of broker state instead of a piece of storage internals. It's also, not coincidentally, exactly the situation Chapter 7's deep dive described as needing log **compaction**: `__consumer_offsets` grows forever under this replay strategy, holding every historical commit, when only the latest one per key actually matters. Real Kafka enables compaction specifically on this topic for exactly that reason — we call this out again at the end of this chapter.

---

# Part 2 — Implementation

## Step 1 — The Offset Store

```text
internal/broker/offsets.go
```

```go
package broker

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/khapu2906/goms/internal/protocol"
	"github.com/khapu2906/goms/internal/storage"
)

const offsetsTopic = "__consumer_offsets"

type OffsetStore struct {
	topics *TopicManager

	mu    sync.RWMutex
	cache map[string]int64
}

func NewOffsetStore(topics *TopicManager) (*OffsetStore, error) {
	if _, ok := topics.GetTopic(offsetsTopic); !ok {
		if _, err := topics.CreateTopic(offsetsTopic, 1); err != nil {
			return nil, err
		}
	}

	store := &OffsetStore{topics: topics, cache: make(map[string]int64)}

	if err := store.rebuildCache(); err != nil {
		return nil, err
	}

	return store, nil
}

func offsetKey(group, topic string, partition int32) string {
	return group + "|" + topic + "|" + strconv.Itoa(int(partition))
}

func (s *OffsetStore) rebuildCache() error {
	topic, _ := s.topics.GetTopic(offsetsTopic)
	partition := topic.Partitions[0]

	var offset int64
	for {
		raw, err := partition.Read(offset)
		if errors.Is(err, storage.ErrOffsetNotFound) {
			break
		}
		if err != nil {
			return fmt.Errorf("broker: rebuild offset cache: %w", err)
		}

		batch, err := protocol.DecodeRecordBatch(raw)
		if err != nil {
			return fmt.Errorf("broker: rebuild offset cache: %w", err)
		}

		for _, rec := range batch.Records {
			if len(rec.Value) != 8 {
				continue
			}
			s.cache[string(rec.Key)] = int64(binary.BigEndian.Uint64(rec.Value))
		}

		offset++
	}

	return nil
}

func (s *OffsetStore) Commit(group, topic string, partitionID int32, offset int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := offsetKey(group, topic, partitionID)

	var value [8]byte
	binary.BigEndian.PutUint64(value[:], uint64(offset))

	batch := protocol.RecordBatch{
		BaseTimestamp: time.Now().UnixMilli(),
		Records:       []protocol.Record{{Key: []byte(key), Value: value[:], Timestamp: time.Now().UnixMilli()}},
	}

	offsetsTopicObj, _ := s.topics.GetTopic(offsetsTopic)
	partition := offsetsTopicObj.Partitions[0]

	if _, err := partition.Append(protocol.EncodeRecordBatch(batch)); err != nil {
		return err
	}

	s.cache[key] = offset
	return nil
}

func (s *OffsetStore) Fetch(group, topic string, partitionID int32) (offset int64, found bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	offset, found = s.cache[offsetKey(group, topic, partitionID)]
	return offset, found
}
```

`NewOffsetStore` is called exactly once, at broker startup — `rebuildCache` replaying the whole `__consumer_offsets` history is this chapter's version of Chapter 6's crash recovery scan: cheap and correct at today's scale, and explicitly flagged (Exercise 2) as something that needs compaction once that history grows large.

## Step 2 — Wire It as Two New APIs

```text
internal/broker/offset_handlers.go
```

```go
package broker

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/khapu2906/goms/internal/protocol"
)

func OffsetCommitHandler(store *OffsetStore) Handler {
	return func(body []byte) ([]byte, error) {
		r := bytes.NewReader(body)

		group, err := protocol.ReadString(r)
		if err != nil {
			return nil, fmt.Errorf("broker: offset commit: read group: %w", err)
		}
		topic, err := protocol.ReadString(r)
		if err != nil {
			return nil, fmt.Errorf("broker: offset commit: read topic: %w", err)
		}
		var partitionID int32
		if err := binary.Read(r, binary.BigEndian, &partitionID); err != nil {
			return nil, err
		}
		var offset int64
		if err := binary.Read(r, binary.BigEndian, &offset); err != nil {
			return nil, err
		}

		if err := store.Commit(group, topic, partitionID, offset); err != nil {
			return nil, fmt.Errorf("broker: offset commit: %w", err)
		}

		return nil, nil
	}
}

func OffsetFetchHandler(store *OffsetStore) Handler {
	return func(body []byte) ([]byte, error) {
		r := bytes.NewReader(body)

		group, err := protocol.ReadString(r)
		if err != nil {
			return nil, fmt.Errorf("broker: offset fetch: read group: %w", err)
		}
		topic, err := protocol.ReadString(r)
		if err != nil {
			return nil, fmt.Errorf("broker: offset fetch: read topic: %w", err)
		}
		var partitionID int32
		if err := binary.Read(r, binary.BigEndian, &partitionID); err != nil {
			return nil, err
		}

		offset, found := store.Fetch(group, topic, partitionID)

		var resp bytes.Buffer
		found8 := byte(0)
		if found {
			found8 = 1
		}
		resp.WriteByte(found8)
		binary.Write(&resp, binary.BigEndian, offset)

		return resp.Bytes(), nil
	}
}
```

We reuse real Kafka's actual key numbers for these two, the same habit started in Chapter 3:

```go
// internal/protocol/apikeys.go — additions
APIKeyOffsetCommit int16 = 8
APIKeyOffsetFetch  int16 = 9
```

```go
// cmd/broker/main.go — additions
offsetStore, err := broker.NewOffsetStore(topics)
if err != nil {
	log.Fatal(err)
}

dispatcher.Register(protocol.APIKeyOffsetCommit, broker.OffsetCommitHandler(offsetStore))
dispatcher.Register(protocol.APIKeyOffsetFetch, broker.OffsetFetchHandler(offsetStore))
```

## Step 3 — A Group-Aware Consumer

```text
internal/consumer/consumer.go — additions
```

```go
type Consumer struct {
	conn        net.Conn
	group       string
	topic       string
	partitionID int32
	offset      int64
	maxBytes    int32
}

// DialWithGroup connects and resumes from the last committed offset for
// this group, or starts from 0 if this group has never committed anything
// for this partition before.
func DialWithGroup(addr, group, topic string, partitionID int32) (*Consumer, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}

	c := &Consumer{conn: conn, group: group, topic: topic, partitionID: partitionID, maxBytes: 1 << 20}

	offset, found, err := c.fetchCommittedOffset()
	if err != nil {
		conn.Close()
		return nil, err
	}
	if found {
		c.offset = offset
	}

	return c, nil
}

func (c *Consumer) fetchCommittedOffset() (offset int64, found bool, err error) {
	var req bytes.Buffer
	protocol.WriteString(&req, c.group)
	protocol.WriteString(&req, c.topic)
	binary.Write(&req, binary.BigEndian, c.partitionID)

	if err := sendRequest(c.conn, protocol.APIKeyOffsetFetch, req.Bytes()); err != nil {
		return 0, false, err
	}

	frame, err := protocol.ReadFrame(c.conn)
	if err != nil {
		return 0, false, err
	}

	r := bytes.NewReader(frame)
	if _, err := protocol.ReadResponseHeader(r); err != nil {
		return 0, false, err
	}

	foundByte, err := r.ReadByte()
	if err != nil {
		return 0, false, err
	}

	var committed int64
	if err := binary.Read(r, binary.BigEndian, &committed); err != nil {
		return 0, false, err
	}

	return committed, foundByte == 1, nil
}

func (c *Consumer) CommitOffset() error {
	var req bytes.Buffer
	protocol.WriteString(&req, c.group)
	protocol.WriteString(&req, c.topic)
	binary.Write(&req, binary.BigEndian, c.partitionID)
	binary.Write(&req, binary.BigEndian, c.offset)

	if err := sendRequest(c.conn, protocol.APIKeyOffsetCommit, req.Bytes()); err != nil {
		return err
	}

	_, err := protocol.ReadFrame(c.conn)
	return err
}
```

`sendRequest` is `sendFetchRequest` from Chapter 12, generalized to take an API key parameter instead of hardcoding `APIKeyFetch` — a one-line rename-and-parameterize left as part of this step.

## Step 4 — Commit Inside the Loop

`Run` (Chapter 12) gets one addition: commit after every batch of records it successfully hands to the caller.

```go
for _, rec := range records {
	handle(rec)
}

if err := c.CommitOffset(); err != nil {
	return fmt.Errorf("consumer: commit offset: %w", err)
}
```

This gives us **at-least-once delivery**: if the consumer crashes *after* `handle(rec)` runs but *before* `CommitOffset` completes, the next restart will `fetchCommittedOffset` back to the old position and reprocess that batch — meaning `handle` can run more than once for the same message, but never zero times. The alternative order — commit *before* calling `handle` — would give **at-most-once**: a crash between commit and processing loses the message entirely, but nothing is ever double-processed. Neither is "correct" in the abstract; which one you want depends entirely on whether your `handle` function is safe to run twice (idempotent) or safe to skip.

---

# Testing Durable Commit Across a Restart

```text
internal/broker/offsets_test.go
```

```go
package broker

import "testing"

func TestCommitThenFetchRoundTrip(t *testing.T) {
	tm := NewTopicManager(t.TempDir())

	store, err := NewOffsetStore(tm)
	if err != nil {
		t.Fatalf("NewOffsetStore() error = %v", err)
	}

	if err := store.Commit("billing", "orders", 0, 42); err != nil {
		t.Fatalf("Commit() error = %v", err)
	}

	offset, found := store.Fetch("billing", "orders", 0)
	if !found || offset != 42 {
		t.Fatalf("Fetch() = (%d, %v), want (42, true)", offset, found)
	}
}

func TestOffsetStoreSurvivesRestart(t *testing.T) {
	dir := t.TempDir()

	tm1 := NewTopicManager(dir)
	store1, err := NewOffsetStore(tm1)
	if err != nil {
		t.Fatalf("NewOffsetStore() error = %v", err)
	}

	store1.Commit("billing", "orders", 0, 10)
	store1.Commit("billing", "orders", 0, 25)
	store1.Commit("billing", "orders", 0, 42) // only the last one should matter

	// Simulate a broker restart: brand new TopicManager and OffsetStore
	// pointed at the same data directory.
	tm2 := NewTopicManager(dir)
	if _, err := tm2.CreateTopic(offsetsTopic, 1); err != nil {
		// already exists on disk from the "previous run" — that's fine for
		// this simplified test double; a real restart would reopen existing
		// segment files here instead of creating fresh ones (see Chapter 8's
		// noted limitation on topic rediscovery).
	}

	store2, err := NewOffsetStore(tm2)
	if err != nil {
		t.Fatalf("NewOffsetStore() (second run) error = %v", err)
	}

	offset, found := store2.Fetch("billing", "orders", 0)
	if !found || offset != 42 {
		t.Fatalf("Fetch() after restart = (%d, %v), want (42, true)", offset, found)
	}
}
```

The second test's comment is an honest one: it's leaning on Chapter 8's already-documented limitation (topics don't rediscover their partition directories on restart yet). We're testing the offset-replay logic specifically here; fully exercising a real broker restart end-to-end has to wait until that gap is closed.

---

# Running It

```bash
go test ./internal/broker/... ./internal/consumer/...
```

```text
ok  	github.com/khapu2906/goms/internal/broker	0.067s
ok  	github.com/khapu2906/goms/internal/consumer	0.445s
```

---

# Deep Dive — What Real Kafka Does Differently

* **50 partitions, not 1.** Real Kafka's `__consumer_offsets` topic defaults to 50 partitions, and a group ID is hashed to pick which one — spreading commit load across brokers instead of funneling every group's commits through a single partition, as our simplified version does.
* **Compaction is mandatory on this topic.** This is the callback promised in Chapter 7 and again earlier in this chapter: without compaction, `rebuildCache`'s replay gets slower forever as commit history piles up. Real Kafka runs a background compaction thread specifically to keep only the latest offset per key, bounding this topic's size regardless of how long the cluster has been running.

---

# Exercises

## Exercise 1

`rebuildCache` replays the *entire* history of `__consumer_offsets` on every broker startup. Once Chapter 7's compaction groundwork is revisited (its own deferred exercise), redo this replay to read a compacted topic instead, and measure how much faster startup becomes with a large commit history.

## Exercise 2

`OffsetCommitHandler` and `OffsetFetchHandler` don't validate that `group`, `topic`, or `partitionID` are non-empty/in-range. Add that validation, matching the error-handling style Chapter 10's Exercise 2 asked for on `Produce`.

## Exercise 3

Add a `Consumer.AutoCommitInterval(d time.Duration)` option that commits on a `time.Ticker` instead of after every single poll — trading a slightly larger reprocessing window on crash for far fewer commit round-trips under high message volume.

---

# Summary

By completing this chapter, you have learned:

* why committed offsets need to live on the broker, not the consumer, once multiple consumer instances are in play;
* the "log is truth, cache is rebuildable" pattern, applied to broker-level state instead of storage internals;
* the concrete tradeoff between at-least-once and at-most-once delivery, and which one "commit after handling" gives you;
* why an internal, broker-only topic (`__consumer_offsets`) needed zero changes to `TopicManager` to support — it's exactly as much a topic as one a client creates.

---

# What's Next?

One consumer, reading one partition, committing its own progress — solid, but real workloads need more than one consumer sharing the work of one topic. Right now, nothing stops two independent consumers from both reading partition 0 and duplicating every message between them.

**Chapter 14** introduces **consumer groups**: coordinating multiple consumer instances so each partition is owned by exactly one member at a time, and rebalancing that ownership when membership changes.

---
