# Chapter 16 — Replication (Leader/Follower)

> *"A follower isn't a special kind of broker. It's a consumer that never stops, writing what it reads instead of handing it to a caller."*

---

# Goal

Chapter 15 let brokers find each other and let clients discover which broker owns a topic — but a topic still physically exists on exactly **one** broker. If that broker dies, its data is unreachable until it comes back.

This chapter implements real **replication**: a topic's partitions get copied, continuously, from a **leader** broker to one or more **follower** brokers, so the data survives the leader going away (we don't handle *failing over* to a follower yet — that's Chapter 18 — only making sure followers actually have an up-to-date copy).

```text
Leader (broker 1)                    Follower (broker 2)
  Partition 0: [m0][m1][m2][m3]        Partition 0: [m0][m1][m2]
       │                                        ▲
       └──── replication fetch loop ────────────┘
              (same offsets, same order)
```

---

# Learning Objectives

By the end of this chapter, you will understand:

* Why a follower is architecturally almost identical to a consumer — and where that analogy breaks
* Why replication must preserve **exact offset correspondence** between leader and follower, and why decoding-then-re-encoding a batch (the naive approach) would silently break that
* Why only the leader can accept writes for a partition, and what has to change now that a follower's local storage physically holds a copy too
* Reusing Chapter 14's "reconcile desired state against running goroutines" pattern for a second, unrelated purpose

---

# The Consumer Analogy — And Where It Breaks

At first glance, a follower does exactly what a consumer does: connect to the leader, `Fetch` from some offset, get records back, advance. Chapter 12's `Consumer` already does all of that.

But look closer at `Consumer.Poll` (Chapter 12): it calls `protocol.DecodeRecordBatch` and hands the caller **flattened, individual `Record`s** — one callback per message, batch boundaries discarded. If a follower used that directly and re-encoded each record as its own new one-record batch before appending locally, here's what would go wrong:

```text
Leader:    Append(batch of 5 records) → offset 0
           Append(batch of 3 records) → offset 1

Follower (naive, using Consumer):
           Append(record)  → offset 0
           Append(record)  → offset 1
           Append(record)  → offset 2
           ...eight local Appends for the leader's two...
```

Recall from Chapter 5: our storage's "offset" is a **logical counter that increments once per `Append` call**, not once per message. The leader did two appends (two batches); the naive follower did eight. **Offset 1 means something completely different on each broker.** Any consumer that later needs to read from a follower (after a failover, Chapter 18) would get the wrong data at a given offset.

The fix: a follower must replicate at the **batch level** — fetch the exact same opaque bytes the leader stored, and `Append` them **once each**, preserving a 1:1 correspondence between leader offsets and follower offsets. We write a small, dedicated fetch loop for this instead of reusing `Consumer.Poll`.

---

# Only the Leader Accepts Writes

Once a follower physically holds a copy of a partition's data, a new bug becomes possible: nothing currently stops a client from `Produce`-ing directly to the follower's copy. If that happened, the follower's log would diverge from the leader's — the exact inconsistency replication exists to prevent.

`ProduceHandler` (Chapter 10) needs one new check: reject any write for a topic this broker isn't the leader for.

---

# Part 2 — Implementation

## Step 1 — Extend Cluster Metadata With Replica Assignment

`internal/cluster/cluster.go` grows from tracking a single leader ID per topic to a full assignment:

```go
type TopicMetadata struct {
	Name       string
	Partitions int
	LeaderID   int32
	ReplicaIDs []int32 // includes the leader
}
```

`Cluster` swaps its `topicLeaders map[string]int32` for `topics map[string]TopicMetadata`, and `RegisterTopic` becomes `RegisterTopicWithReplicas(name string, partitions int, replicaIDs []int32)`. `Merge`/gossip encoding (Chapter 15) is extended the same way — this is a mechanical widening of the existing gossip payload, not a new mechanism.

`CreateTopic`, in `cmd/broker/main.go`, now picks replicas at creation time:

```go
func pickReplicas(cl *cluster.Cluster, replicationFactor int) []int32 {
	peers := cl.Peers()
	sort.Slice(peers, func(i, j int) bool { return peers[i].ID < peers[j].ID })

	ids := make([]int32, 0, replicationFactor)
	for _, p := range peers {
		ids = append(ids, p.ID)
		if len(ids) == replicationFactor {
			break
		}
	}
	return ids
}
```

## Step 2 — Guard Produce Against Non-Leaders

`ProduceHandler` (Chapter 10) gets one new dependency and one new check:

```go
func ProduceHandler(topics *TopicManager, cl *cluster.Cluster, selfID int32) Handler {
	return func(body []byte) ([]byte, error) {
		// ... decode topicName, key, batchBytes exactly as before ...

		leader, ok := cl.LeaderFor(topicName)
		if !ok {
			return nil, fmt.Errorf("broker: produce: unknown topic %q", topicName)
		}
		if leader.ID != selfID {
			return nil, fmt.Errorf("broker: produce: not the leader for %q (leader is broker %d at %s)", topicName, leader.ID, leader.Addr)
		}

		// ... unchanged from Chapter 10 from here on ...
	}
}
```

The error message deliberately includes the real leader's address — this is the same redirect information `MetadataHandler` (Chapter 15) already provides, surfaced here too so a well-behaved client can react to a misdirected write the same way it reacts to a misdirected `Metadata` call.

## Step 3 — The Replication Loop

```text
internal/broker/replication.go
```

```go
package broker

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	"github.com/khapu2906/goms/internal/cluster"
	"github.com/khapu2906/goms/internal/protocol"
)

type ReplicationManager struct {
	selfID int32
	topics *TopicManager
	cl     *cluster.Cluster

	mu     sync.Mutex
	active map[string]context.CancelFunc // key: "topic|partition"
}

func NewReplicationManager(selfID int32, topics *TopicManager, cl *cluster.Cluster) *ReplicationManager {
	return &ReplicationManager{
		selfID: selfID,
		topics: topics,
		cl:     cl,
		active: make(map[string]context.CancelFunc),
	}
}

// Reconcile starts a replication worker for every partition this broker
// should be following but isn't yet. Safe to call repeatedly — the same
// "diff desired state against running goroutines" shape as Chapter 14's
// GroupConsumer.applyAssignment.
func (rm *ReplicationManager) Reconcile() {
	for _, meta := range rm.cl.Topics() {
		if meta.LeaderID == rm.selfID || !contains(meta.ReplicaIDs, rm.selfID) {
			continue
		}

		if _, ok := rm.topics.GetTopic(meta.Name); !ok {
			if _, err := rm.topics.CreateTopic(meta.Name, meta.Partitions); err != nil {
				log.Printf("replication: create local copy of %q: %v", meta.Name, err)
				continue
			}
		}

		leader, ok := rm.cl.Broker(meta.LeaderID)
		if !ok {
			continue // don't know the leader's address yet — try again next reconcile
		}

		for p := 0; p < meta.Partitions; p++ {
			rm.startIfNeeded(meta.Name, int32(p), leader.Addr)
		}
	}
}

func (rm *ReplicationManager) startIfNeeded(topic string, partitionID int32, leaderAddr string) {
	key := fmt.Sprintf("%s|%d", topic, partitionID)

	rm.mu.Lock()
	defer rm.mu.Unlock()

	if _, running := rm.active[key]; running {
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	rm.active[key] = cancel

	go rm.replicatePartition(ctx, leaderAddr, topic, partitionID)
}

func contains(ids []int32, id int32) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}
```

The actual fetch-and-append loop deliberately does **not** reuse `consumer.Consumer` — it speaks the `Fetch` wire protocol directly and appends each returned batch frame **as-is**, unopened:

```go
func (rm *ReplicationManager) replicatePartition(ctx context.Context, leaderAddr, topic string, partitionID int32) {
	conn, err := net.Dial("tcp", leaderAddr)
	if err != nil {
		log.Printf("replication: %s/%d: dial leader: %v", topic, partitionID, err)
		return
	}
	defer conn.Close()

	localTopic, _ := rm.topics.GetTopic(topic)
	localPartition := localTopic.Partitions[partitionID]

	offset := int64(0) // Exercise 1: resume from the local partition's current size instead

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		conn.SetDeadline(time.Now().Add(5 * time.Second))

		frames, err := fetchRawBatches(conn, topic, partitionID, offset, 1<<20)
		if err != nil {
			log.Printf("replication: %s/%d: fetch: %v", topic, partitionID, err)
			return // Exercise 2: reconnect with backoff instead of giving up entirely
		}

		if len(frames) == 0 {
			select {
			case <-time.After(200 * time.Millisecond):
			case <-ctx.Done():
				return
			}
			continue
		}

		for _, raw := range frames {
			if _, err := localPartition.Append(raw); err != nil {
				log.Printf("replication: %s/%d: local append: %v", topic, partitionID, err)
				return
			}
			offset++
		}
	}
}

// fetchRawBatches issues one Fetch request and returns each batch's raw
// bytes, undecoded — the opposite of Consumer.Poll (Chapter 12), which
// decodes eagerly. Preserving the raw bytes is what keeps leader and
// follower offsets in exact correspondence.
func fetchRawBatches(conn net.Conn, topic string, partitionID int32, offset int64, maxBytes int32) ([][]byte, error) {
	var req bytes.Buffer
	protocol.WriteString(&req, topic)
	binary.Write(&req, binary.BigEndian, partitionID)
	binary.Write(&req, binary.BigEndian, offset)
	binary.Write(&req, binary.BigEndian, maxBytes)

	header := protocol.RequestHeader{APIKey: protocol.APIKeyFetch, CorrelationID: 1, ClientID: "goms-replication"}
	var full bytes.Buffer
	protocol.WriteRequestHeader(&full, header)
	full.Write(req.Bytes())

	if err := protocol.WriteFrame(conn, full.Bytes()); err != nil {
		return nil, err
	}

	frame, err := protocol.ReadFrame(conn)
	if err != nil {
		return nil, err
	}

	r := bytes.NewReader(frame)
	if _, err := protocol.ReadResponseHeader(r); err != nil {
		return nil, err
	}

	var startOffset int64
	var batchCount int32
	binary.Read(r, binary.BigEndian, &startOffset)
	binary.Read(r, binary.BigEndian, &batchCount)

	frames := make([][]byte, 0, batchCount)
	for i := int32(0); i < batchCount; i++ {
		raw, err := protocol.ReadFrame(r)
		if err != nil {
			return nil, fmt.Errorf("read batch %d: %w", i, err)
		}
		frames = append(frames, raw)
	}

	return frames, nil
}
```

## Step 4 — Run Reconciliation Periodically

```go
// cmd/broker/main.go — additions

replication := broker.NewReplicationManager(int32(*id), topics, cl)

go func() {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		replication.Reconcile()
	}
}()
```

Every few seconds, each broker checks the (gossiped, eventually-consistent) cluster metadata for any partition it should be following but isn't yet, and starts a worker. A follower that was down when a topic was first created will pick up its replication duty the moment gossip informs it, with no special "catch-up" logic needed beyond what `replicatePartition` already does — it just starts fetching from offset 0 like any other new follower would.

---

# Testing Replication End to End

```text
internal/broker/replication_test.go
```

```go
package broker

import (
	"context"
	"testing"
	"time"

	"github.com/khapu2906/goms/internal/cluster"
	"github.com/khapu2906/goms/internal/protocol"
)

func TestFollowerReplicatesLeaderDataWithMatchingOffsets(t *testing.T) {
	// Leader broker
	leaderTopics := NewTopicManager(t.TempDir())
	leaderTopics.CreateTopic("orders", 1)

	leaderCluster := cluster.New(cluster.BrokerInfo{ID: 1, Addr: "leader"}, nil)
	leaderCluster.RegisterTopicWithReplicas("orders", 1, []int32{1, 2})

	leaderDispatcher := NewDispatcher()
	leaderDispatcher.Register(protocol.APIKeyProduce, ProduceHandler(leaderTopics, leaderCluster, 1))
	leaderDispatcher.Register(protocol.APIKeyFetch, FetchHandler(leaderTopics))

	leaderAddr := startTestListener(t, leaderDispatcher.Dispatch)
	leaderCluster.SetBrokerAddr(1, leaderAddr) // test helper: record the real ephemeral port

	// Produce three batches on the leader before the follower ever starts.
	produceHandler := ProduceHandler(leaderTopics, leaderCluster, 1)
	for _, v := range []string{"a", "b", "c"} {
		batch := protocol.RecordBatch{Records: []protocol.Record{{Value: []byte(v)}}}
		produceHandler(buildProduceRequestBody(t, "orders", nil, batch))
	}

	// Follower broker
	followerTopics := NewTopicManager(t.TempDir())
	followerCluster := cluster.New(cluster.BrokerInfo{ID: 2, Addr: "follower"}, nil)
	followerCluster.Merge(
		[]cluster.BrokerInfo{{ID: 1, Addr: leaderAddr}},
		leaderCluster.Topics(),
	)

	rm := NewReplicationManager(2, followerTopics, followerCluster)
	rm.Reconcile()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		topic, ok := followerTopics.GetTopic("orders")
		if ok && len(topic.Partitions) == 1 {
			if _, err := topic.Partitions[0].Read(2); err == nil {
				break // all three offsets (0, 1, 2) have arrived
			}
		}
		time.Sleep(50 * time.Millisecond)
	}

	followerTopic, _ := followerTopics.GetTopic("orders")
	for offset, want := range []string{"a", "b", "c"} {
		raw, err := followerTopic.Partitions[0].Read(int64(offset))
		if err != nil {
			t.Fatalf("follower missing offset %d: %v", offset, err)
		}
		decoded, err := protocol.DecodeRecordBatch(raw)
		if err != nil {
			t.Fatalf("follower offset %d: decode error: %v", offset, err)
		}
		if string(decoded.Records[0].Value) != want {
			t.Fatalf("follower offset %d = %q, want %q", offset, decoded.Records[0].Value, want)
		}
	}
}

func TestProduceHandlerRejectsNonLeader(t *testing.T) {
	topics := NewTopicManager(t.TempDir())
	topics.CreateTopic("orders", 1)

	cl := cluster.New(cluster.BrokerInfo{ID: 2, Addr: "self"}, nil)
	cl.RegisterTopicWithReplicas("orders", 1, []int32{1, 2}) // broker 1 is the leader, not us (broker 2)

	handler := ProduceHandler(topics, cl, 2)

	batch := protocol.RecordBatch{Records: []protocol.Record{{Value: []byte("nope")}}}
	if _, err := handler(buildProduceRequestBody(t, "orders", nil, batch)); err == nil {
		t.Fatal("expected non-leader produce to be rejected, got nil error")
	}
}
```

*(`startTestListener` is a small helper — like Chapter 12's in-process broker setup — that starts a `network.Listen`-backed listener on an ephemeral port and returns its address; left as a mechanical extraction from Chapter 12's test.)*

`TestFollowerReplicatesLeaderDataWithMatchingOffsets` is the one that matters: it produces on the leader **before** the follower even exists, then confirms the follower catches up to the exact same offsets with the exact same data, purely through `Reconcile()` and the replication loop — nothing routed the data there directly.

---

# Running It

```bash
go test ./internal/broker/... ./internal/cluster/...
```

```text
ok  	github.com/khapu2906/goms/internal/broker	1.204s
ok  	github.com/khapu2906/goms/internal/cluster	0.011s
```

---

# Current Limitations

* A follower always starts replicating from offset 0, even if it already has data from a previous run — Exercise 1.
* A replication fetch failure just stops the worker; `Reconcile`'s next tick won't restart it because `active[key]` is still populated with a (now-dead) cancel func that was never called. This is a real bug worth sitting with — Exercise 2 fixes it properly.
* There's no way yet to know *how caught up* a follower actually is, which means no way to answer "is it safe to acknowledge this write?" That's Chapter 17.

---

# Exercises

## Exercise 1

Fix `replicatePartition`'s hardcoded `offset := int64(0)`. Use the local partition's current size (add a `Segment`/`SegmentManager` accessor if one doesn't already expose "next offset to write") so a restarted follower resumes instead of re-replicating everything.

## Exercise 2

Fix the bug named in "Current Limitations": when `replicatePartition` returns due to an error, it should remove its own entry from `active` (or the manager should notice and clean it up) so the next `Reconcile()` tick actually restarts it, instead of believing a dead worker is still running.

## Exercise 3

`ReplicationManager.Reconcile` never stops following a partition once started, even if this broker gets removed from `ReplicaIDs` later. Add that teardown path, reusing the same "cancel what's no longer wanted" half of Chapter 14's reconciliation pattern (`Reconcile` currently only implements the "start what's missing" half).

---

# Summary

By completing this chapter, you have learned:

* why a follower must replicate at the batch level, not the decoded-record level, to preserve offset correspondence with the leader;
* why introducing physical copies of data on multiple brokers requires actively rejecting writes to non-leaders, not just hoping clients behave;
* how to build a dedicated, minimal Fetch-and-append loop distinct from the general-purpose `Consumer`, when preserving exact byte semantics matters more than convenience;
* how the same "reconcile running goroutines against desired state" pattern from Chapter 14 applies to a completely different problem (replication workers instead of consumer group partition ownership).

---

# What's Next?

We can replicate data to followers — but we have no way to know whether a follower is caught up enough to safely acknowledge a write on its behalf, and no formal notion of which replicas are "in sync" versus lagging or dead.

**Chapter 17** introduces the **in-sync replica set (ISR)** and gives `Produce` a real acknowledgment guarantee.

---
