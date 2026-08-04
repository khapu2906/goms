# Chapter 8 — Topics & Partitions

> *"A topic is a name. A partition is where the bytes actually live."*

---

# Goal

We now have a solid, crash-safe storage engine (`internal/storage`, Chapters 4–7) and a request dispatcher (`internal/broker`, Chapter 3) — but nothing connects them yet. The dispatcher doesn't know storage exists; storage doesn't know what a "topic" is.

This chapter starts **Phase 3 — Broker Domain**. We introduce the two concepts every Kafka client thinks in terms of — **topics** and **partitions** — and build the routing logic that decides, for a given message, exactly which `storage.SegmentManager` it belongs to.

```text
Topic "orders"
  ├── Partition 0  →  storage.SegmentManager (its own directory, its own segments)
  ├── Partition 1  →  storage.SegmentManager
  └── Partition 2  →  storage.SegmentManager
```

---

# Learning Objectives

By the end of this chapter, you will understand:

* Why Kafka splits a topic into multiple partitions instead of one log per topic
* How a message's **key** determines which partition it lands in — and why that matters for ordering
* Implementing consistent hash-based partition selection with `hash/fnv`
* Round-robin partition selection for keyless messages, using `sync/atomic`
* `map[string]*Topic` as the broker's in-memory topic registry, guarded by `sync.RWMutex`

---

# Why Partitions Exist

A **topic** is a name — `"orders"`, `"page-views"`. It has no storage of its own. A **partition** is a physical, independently-ordered log — exactly one `storage.SegmentManager`, exactly one directory of segment files, from Chapters 4–7.

```text
goms-data/
  orders/
    0/   ← partition 0: its own segment files
    1/   ← partition 1: its own segment files
    2/   ← partition 2: its own segment files
```

Splitting a topic into multiple partitions buys us the thing a single append-only log fundamentally can't give us on its own: **parallelism**. One partition can only be appended to by one writer at a time (Chapter 4's mutex), and read sequentially by however many consumers want it — that's a hard ceiling on throughput. Three partitions triple it, because they're independent files that can be written and read concurrently, on different disks, by different goroutines, eventually by different machines entirely (Chapter 15 onward).

The cost: Kafka only guarantees message **ordering within a single partition**, never across partitions of the same topic. Two messages sent to different partitions of `"orders"` have no defined order relative to each other.

---

# Why the Key Decides the Partition

If ordering is only guaranteed within a partition, then **which partition a message lands in is a correctness decision**, not just a load-balancing one.

Suppose you're processing orders for user `u42`, and you need every one of `u42`'s orders processed in the order they happened. If those messages could land on different partitions, a slow consumer on one partition and a fast consumer on another could process them out of order.

The fix: **hash the message key to choose the partition**. The same key always maps to the same partition, every time:

```text
key = "u42"  →  hash("u42") % numPartitions  →  always partition 2
```

Every message about `u42` — regardless of when it's sent — lands in the same partition, and partition ordering guarantees they're processed in send order.

Messages with **no key** (`nil`/empty) have no ordering requirement to preserve, so we distribute them round-robin across partitions instead, purely for load balancing.

---

# Part 2 — Implementation

## Step 1 — The Partition Type

```text
internal/broker/partition.go
```

```go
package broker

import (
	"github.com/khapu2906/goms/internal/storage"
)

type Partition struct {
	Topic string
	ID    int

	log *storage.SegmentManager
}

func (p *Partition) Append(record []byte) (offset int64, err error) {
	return p.log.Append(record)
}

func (p *Partition) Read(offset int64) ([]byte, error) {
	return p.log.Read(offset)
}
```

`Partition` is intentionally thin — it's a name-and-ID wrapper around a `*storage.SegmentManager`. All the actual durability, indexing, and recovery logic stays exactly where Chapters 4–7 built it. This is the same "thin wrapper now, room to grow later" move we made with `network.Connection` back in Chapter 1.

## Step 2 — The Topic Type and Partition Selection

```text
internal/broker/topic.go
```

```go
package broker

import (
	"hash/fnv"
	"sync/atomic"
)

type Topic struct {
	Name       string
	Partitions []*Partition

	roundRobin uint64 // only touched via sync/atomic
}

// Select picks the partition a message with the given key belongs to.
// A nil or empty key is distributed round-robin across partitions.
func (t *Topic) Select(key []byte) *Partition {
	n := len(t.Partitions)

	if len(key) == 0 {
		next := atomic.AddUint64(&t.roundRobin, 1)
		return t.Partitions[int(next)%n]
	}

	h := fnv.New32a()
	h.Write(key)
	return t.Partitions[int(h.Sum32())%n]
}
```

`hash/fnv` is standard library, fast, and — crucially for us — **deterministic across runs**: the same key always produces the same hash, on any machine, any time. That's a harder requirement than it sounds; Go's built-in `map` iteration order and `maphash` are intentionally randomized per-process specifically to prevent this kind of dependency, which is exactly why we don't reach for either here.

`roundRobin` is only ever touched through `sync/atomic`, not a mutex — a single `uint64` counter being incremented by many goroutines is the textbook case for an atomic instead of a full lock: no critical section to protect, just one number that needs to change safely under concurrent access.

## Step 3 — The Topic Registry

```text
internal/broker/topics.go
```

```go
package broker

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"

	"github.com/khapu2906/goms/internal/storage"
)

type TopicManager struct {
	dataDir string

	mu     sync.RWMutex
	topics map[string]*Topic
}

func NewTopicManager(dataDir string) *TopicManager {
	return &TopicManager{
		dataDir: dataDir,
		topics:  make(map[string]*Topic),
	}
}

func (tm *TopicManager) CreateTopic(name string, numPartitions int) (*Topic, error) {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	if _, exists := tm.topics[name]; exists {
		return nil, fmt.Errorf("broker: topic %q already exists", name)
	}

	topic := &Topic{Name: name}

	for i := 0; i < numPartitions; i++ {
		dir := filepath.Join(tm.dataDir, name, strconv.Itoa(i))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}

		sm, err := storage.OpenSegmentManager(dir)
		if err != nil {
			return nil, err
		}

		topic.Partitions = append(topic.Partitions, &Partition{
			Topic: name,
			ID:    i,
			log:   sm,
		})
	}

	tm.topics[name] = topic
	return topic, nil
}

func (tm *TopicManager) GetTopic(name string) (*Topic, bool) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()

	t, ok := tm.topics[name]
	return t, ok
}
```

We use `sync.RWMutex`, not a plain `sync.Mutex`: topic **reads** (routing every single produce/fetch request) will vastly outnumber topic **creations**, which happen rarely. `RWMutex` lets any number of readers proceed concurrently, only blocking when a writer (`CreateTopic`) needs exclusive access.

---

# Testing Routing Behavior

```text
internal/broker/topic_test.go
```

```go
package broker

import "testing"

func TestSelectSameKeyAlwaysSamePartition(t *testing.T) {
	tm := NewTopicManager(t.TempDir())
	topic, err := tm.CreateTopic("orders", 4)
	if err != nil {
		t.Fatalf("CreateTopic() error = %v", err)
	}

	first := topic.Select([]byte("u42"))

	for i := 0; i < 100; i++ {
		got := topic.Select([]byte("u42"))
		if got.ID != first.ID {
			t.Fatalf("key %q routed to partition %d, then partition %d", "u42", first.ID, got.ID)
		}
	}
}

func TestSelectDistributesKeylessMessagesRoundRobin(t *testing.T) {
	tm := NewTopicManager(t.TempDir())
	topic, err := tm.CreateTopic("orders", 3)
	if err != nil {
		t.Fatalf("CreateTopic() error = %v", err)
	}

	seen := make(map[int]int)
	for i := 0; i < 9; i++ {
		p := topic.Select(nil)
		seen[p.ID]++
	}

	for id, count := range seen {
		if count != 3 {
			t.Fatalf("partition %d received %d messages, want exactly 3 (perfect round robin over 9 sends / 3 partitions)", id, count)
		}
	}
}

func TestPartitionAppendAndReadRoundTrip(t *testing.T) {
	tm := NewTopicManager(t.TempDir())
	topic, err := tm.CreateTopic("orders", 2)
	if err != nil {
		t.Fatalf("CreateTopic() error = %v", err)
	}

	p := topic.Select([]byte("u1"))

	offset, err := p.Append([]byte("order placed"))
	if err != nil {
		t.Fatalf("Append() error = %v", err)
	}

	record, err := p.Read(offset)
	if err != nil {
		t.Fatalf("Read() error = %v", err)
	}

	if string(record) != "order placed" {
		t.Fatalf("got %q, want %q", record, "order placed")
	}
}

func TestCreateTopicRejectsDuplicateName(t *testing.T) {
	tm := NewTopicManager(t.TempDir())

	if _, err := tm.CreateTopic("orders", 1); err != nil {
		t.Fatalf("first CreateTopic() error = %v", err)
	}

	if _, err := tm.CreateTopic("orders", 1); err == nil {
		t.Fatal("expected error creating duplicate topic, got nil")
	}
}
```

---

# Running It

```bash
go test ./internal/broker/...
```

```text
ok  	github.com/khapu2906/goms/internal/broker	0.021s
```

---

# Current Limitations

* Nothing on the wire creates a topic yet — `CreateTopic` has no matching `Dispatcher`-registered API. That's this chapter's Exercise 1, and becomes load-bearing in Chapter 10.
* Topics created via `CreateTopic` don't survive a broker restart — `TopicManager` never scans `dataDir` on startup to rediscover existing topic/partition directories. Chapter 15 (Multi-Broker Metadata) is where topic existence becomes durable, cluster-wide state, so we defer solving it properly until then.
* Partition count is fixed at creation time; real Kafka allows adding partitions later (never removing them, since that would break the hashing guarantee for existing keys). Out of scope for this book.

---

# Exercises

## Exercise 1

Add a `CreateTopic` API to the dispatcher (API key of your choosing) with a request body of `(topic name, partition count)`. Wire it through `broker.Dispatcher` the same way Chapter 3 wired `Ping`.

## Exercise 2

`Topic.Select` uses `hash/fnv`. Swap it for `hash/crc32` (already used elsewhere in this codebase) and rerun `TestSelectSameKeyAlwaysSamePartition`. Does anything actually need to change? What does that tell you about what properties a partitioner's hash function actually needs (versus, say, a checksum's)?

## Exercise 3

`TopicManager.GetTopic` returns `(*Topic, bool)`, forcing every caller to handle "topic doesn't exist." Sketch what would need to change to instead support **auto-creating** a topic with a default partition count the first time it's referenced — a real (if debated) Kafka behavior via `auto.create.topics.enable`.

---

# Summary

By completing this chapter, you have learned:

* why Kafka splits a topic into partitions — parallelism, at the cost of only guaranteeing order within a partition;
* why a message's key, not random chance, should decide its partition, whenever ordering per key matters;
* how to implement deterministic hash-based routing with `hash/fnv`, and why the hash must be stable across processes and runs;
* when to reach for `sync/atomic` (one counter, many writers) instead of a full mutex;
* why `sync.RWMutex` fits a registry that's read constantly and written rarely.

---

# What's Next?

We can now route a message to the correct partition and store raw bytes in it — but we've been treating "a message" as an undifferentiated `[]byte` this whole time. Real messages have structure: a key, a value, a timestamp, and they're usually sent and stored in **batches**, not one at a time.

**Chapter 9** designs that message format.

---
