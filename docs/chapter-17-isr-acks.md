# Chapter 17 — ISR & Acks

> *"Replication without knowing who's caught up is just hoping."*

---

# Goal

Chapter 16 gave us replication, but the leader has no idea whether a follower is actually keeping up. If the leader crashes the instant after acknowledging a write, and the only follower hadn't replicated that write yet, the message is gone — silently. This chapter makes that risk visible and controllable: the leader tracks which replicas are truly caught up (the **in-sync replica set**, or **ISR**), and `Produce` gets a real `acks` setting so a producer can choose its own durability/latency tradeoff.

```text
acks=0:   fire and forget           (fastest, weakest guarantee)
acks=1:   leader has it             (current default since Chapter 10)
acks=all: every ISR member has it   (slowest, strongest guarantee)
```

---

# Learning Objectives

By the end of this chapter, you will understand:

* Why "the leader wrote it" and "the write is safe" are different claims
* How a leader can learn replica progress **for free**, by reading the offsets in `Fetch` requests followers already send — no new message type required
* The three-way `acks` tradeoff real Kafka producers choose from, and what each one actually promises
* Why ISR membership has to be based on measured lag, not just "is this broker alive"

---

# Followers Already Tell the Leader Everything It Needs to Know

This is the elegant part: a follower's replication loop (Chapter 16) is already sending `Fetch(topic, partition, offset)` requests to the leader, continuously. The **offset it asks for** is, implicitly, a confession: *"I have already durably applied everything before this offset."* The leader doesn't need a separate "ack" message — it just needs to notice and record the offsets followers are already asking for.

Real Kafka's actual `Fetch` request includes a `replica_id` field for exactly this reason: `-1` means "an ordinary consumer, don't track my progress as replication," and any non-negative value means "I am broker N, replicating this partition — here's how far I've gotten." We add the same field.

---

# Part 2 — Implementation

## Step 1 — Identify Fetch Callers as Consumers or Replicas

```text
Fetch request body (revised):
+--------------------------------+
| Topic Name      (string)       |
+--------------------------------+
| Partition ID    (int32)        |
+--------------------------------+
| Start Offset    (int64)        |
+--------------------------------+
| Max Bytes       (int32)        |
+--------------------------------+
| Replica ID      (int32)        |  -1 = ordinary consumer, else = follower broker ID
+--------------------------------+
```

`consumer.Consumer.Poll` (Chapter 12) now sends `-1`. `ReplicationManager.fetchRawBatches` (Chapter 16) sends its own broker ID instead.

## Step 2 — Track Replica Progress on the Leader's Partition

```go
// internal/broker/partition.go — additions

type Partition struct {
	Topic string
	ID    int
	log   *storage.SegmentManager

	mu             sync.RWMutex
	replicaOffsets map[int32]int64
}

// UpdateReplicaOffset records that replicaID has confirmed it holds
// everything before offset — inferred from the offset it just requested.
func (p *Partition) UpdateReplicaOffset(replicaID int32, offset int64) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.replicaOffsets == nil {
		p.replicaOffsets = make(map[int32]int64)
	}
	if offset > p.replicaOffsets[replicaID] {
		p.replicaOffsets[replicaID] = offset
	}
}

// HasReplicated reports whether replicaID has confirmed (by requesting an
// offset past it) that it holds the record at offset.
func (p *Partition) HasReplicated(replicaID int32, offset int64) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.replicaOffsets[replicaID] > offset
}
```

`FetchHandler` (Chapter 11) gets one addition — decode the new field, and record progress when it's a real replica:

```go
var replicaID int32
binary.Read(r, binary.BigEndian, &replicaID)

if replicaID >= 0 {
	partition.UpdateReplicaOffset(replicaID, startOffset)
}
```

## Step 3 — `acks` on Produce

```text
Produce request body (revised):
+--------------------------------+
| Topic Name      (string)       |
+--------------------------------+
| Partition Key   (bytes)        |
+--------------------------------+
| Acks            (int16)        |  0, 1, or -1 (all)
+--------------------------------+
| RecordBatch     (rest of body) |
+--------------------------------+
```

```go
// internal/broker/produce.go — revised

func ProduceHandler(topics *TopicManager, cl *cluster.Cluster, selfID int32) Handler {
	return func(body []byte) ([]byte, error) {
		r := bytes.NewReader(body)

		topicName, err := protocol.ReadString(r)
		if err != nil {
			return nil, fmt.Errorf("broker: produce: read topic name: %w", err)
		}
		key, err := protocol.ReadBytes(r)
		if err != nil {
			return nil, fmt.Errorf("broker: produce: read key: %w", err)
		}
		var acks int16
		if err := binary.Read(r, binary.BigEndian, &acks); err != nil {
			return nil, fmt.Errorf("broker: produce: read acks: %w", err)
		}

		batchBytes := make([]byte, r.Len())
		if _, err := io.ReadFull(r, batchBytes); err != nil {
			return nil, fmt.Errorf("broker: produce: read batch: %w", err)
		}
		if _, err := protocol.DecodeRecordBatch(batchBytes); err != nil {
			return nil, fmt.Errorf("broker: produce: invalid record batch: %w", err)
		}

		meta, ok := cl.TopicMeta(topicName)
		if !ok {
			return nil, fmt.Errorf("broker: produce: unknown topic %q", topicName)
		}
		if meta.LeaderID != selfID {
			return nil, fmt.Errorf("broker: produce: not the leader for %q", topicName)
		}

		topic, _ := topics.GetTopic(topicName)
		partition := topic.Select(key)

		offset, err := partition.Append(batchBytes)
		if err != nil {
			return nil, fmt.Errorf("broker: produce: append: %w", err)
		}

		if acks < 0 { // -1 = "all": wait for every ISR member to confirm
			if err := waitForReplicas(partition, meta.ReplicaIDs, selfID, offset, 5*time.Second); err != nil {
				return nil, fmt.Errorf("broker: produce: %w", err)
			}
		}
		// acks == 0 or acks == 1: the local append above is already enough —
		// the only difference (not implemented here) would be whether the
		// client even bothers waiting for this response at all.

		var resp bytes.Buffer
		binary.Write(&resp, binary.BigEndian, int32(partition.ID))
		binary.Write(&resp, binary.BigEndian, offset)
		return resp.Bytes(), nil
	}
}

func waitForReplicas(partition *Partition, replicaIDs []int32, selfID int32, offset int64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)

	for {
		allCaughtUp := true
		for _, id := range replicaIDs {
			if id == selfID {
				continue
			}
			if !partition.HasReplicated(id, offset) {
				allCaughtUp = false
				break
			}
		}

		if allCaughtUp {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for in-sync replicas at offset %d", offset)
		}

		time.Sleep(20 * time.Millisecond)
	}
}
```

`acks=0` and `acks=1` are handled identically here — both simply return once the local append succeeds. Real Kafka's `acks=0` goes one step further and doesn't even wait for the broker's response at all, which our strict request/response dispatcher model (Chapter 3) doesn't support without deeper changes; we call this out honestly rather than pretending to implement a distinction we don't have.

`waitForReplicas` is a simple polling loop, not a `select`-based wait — good enough at our scale, and honest about the tradeoff (Exercise 2 asks you to improve it).

---

# What "In-Sync" Actually Means

A replica is only useful for durability if it's **caught up**, not merely *alive*. A follower can be connected, heartbeating, technically "up" — and still be thousands of messages behind if its disk is slow or its network link is degraded. `waitForReplicas` above defines "in sync" operationally: *has this specific replica confirmed it holds this specific offset, right now* — not "is it generally healthy."

Real Kafka maintains an explicit, continuously-updated **ISR set** per partition (shrinking it when a replica falls too far behind in offset or time, expanding it again once caught up), and only ever waits for the *current* ISR membership, not the full original replica list — a replica that's fallen behind enough to be dropped from the ISR shouldn't be able to stall every `acks=all` write indefinitely. Our `waitForReplicas` waits for *every* configured replica unconditionally, which is a meaningful simplification: **exercise 1** asks you to compute and use a real ISR set instead.

---

# Testing Acks Semantics

```text
internal/broker/acks_test.go
```

```go
package broker

import (
	"testing"
	"time"

	"github.com/khapu2906/goms/internal/protocol"
)

func TestProduceAcksAllWaitsForReplica(t *testing.T) {
	topics := NewTopicManager(t.TempDir())
	topic, _ := topics.CreateTopic("orders", 1)
	partition := topic.Partitions[0]

	cl := testClusterWithReplicas(t, 1, []int32{1, 2}) // self=1, replicas=[1,2]
	handler := ProduceHandler(topics, cl, 1)

	batch := protocol.RecordBatch{Records: []protocol.Record{{Value: []byte("v")}}}
	req := buildProduceRequestBodyWithAcks(t, "orders", nil, -1, batch)

	done := make(chan error, 1)
	go func() {
		_, err := handler(req)
		done <- err
	}()

	select {
	case err := <-done:
		t.Fatalf("acks=all returned before replica caught up (err=%v) — should have blocked", err)
	case <-time.After(200 * time.Millisecond):
		// expected: still waiting, replica 2 hasn't confirmed anything yet
	}

	// Simulate the follower's replication loop confirming offset 0 by
	// requesting offset 1 next.
	partition.UpdateReplicaOffset(2, 1)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("handler() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("acks=all did not unblock after replica caught up")
	}
}

func TestProduceAcksOneReturnsImmediately(t *testing.T) {
	topics := NewTopicManager(t.TempDir())
	topics.CreateTopic("orders", 1)

	cl := testClusterWithReplicas(t, 1, []int32{1, 2})
	handler := ProduceHandler(topics, cl, 1)

	batch := protocol.RecordBatch{Records: []protocol.Record{{Value: []byte("v")}}}
	req := buildProduceRequestBodyWithAcks(t, "orders", nil, 1, batch)

	done := make(chan error, 1)
	go func() {
		_, err := handler(req)
		done <- err
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("handler() error = %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("acks=1 should not wait on a replica that never confirms anything")
	}
}
```

`TestProduceAcksAllWaitsForReplica` is this chapter's key test — it proves `acks=-1` genuinely blocks, and specifically unblocks *because* of `UpdateReplicaOffset`, not because of a timeout or a race.

*(`testClusterWithReplicas` and `buildProduceRequestBodyWithAcks` are small test-only helpers — a `cluster.Cluster` pre-populated with a fixed replica list, and Chapter 10's request builder extended with the new `acks` field. Both are mechanical extensions of helpers already introduced in earlier chapters.)*

---

# Running It

```bash
go test ./internal/broker/...
```

```text
ok  	github.com/khapu2906/goms/internal/broker	1.31s
```

---

# Exercises

## Exercise 1

Replace `waitForReplicas`'s "wait for every configured replica" with a real ISR computation: track each replica's last-fetch *time* as well as offset (`UpdateReplicaOffset` already has everything it needs), define a lag threshold (e.g., "hasn't fetched in the last 10 seconds" or "is more than 1000 offsets behind"), and only wait for replicas that are currently within that threshold.

## Exercise 2

`waitForReplicas` polls every 20ms in a loop — functional, but wasteful under load. Redesign it around a `sync.Cond` (or a channel that `UpdateReplicaOffset` sends on) so a waiting `Produce` call wakes up immediately when progress is made, instead of on the next poll tick.

## Exercise 3

Right now, a replica that's fallen far behind can block every single `acks=all` produce forever (since `waitForReplicas` waits unconditionally on the full replica list). Even without full ISR tracking (Exercise 1), add a hard cap: if any replica hasn't made *any* progress for N seconds, treat the wait as failed rather than hanging until the outer timeout.

---

# Summary

By completing this chapter, you have learned:

* why "the leader has it" and "the write is durable" are different guarantees, and why that gap matters the moment a leader can fail;
* how a leader can learn replica progress passively, from the offsets followers already request, with no extra protocol round-trip;
* the real tradeoff `acks=0`/`1`/`all` represents, and why none of the three is simply "correct" — it depends on what a producer can tolerate losing;
* why ISR membership needs to be based on measured, current lag — not just liveness — to avoid one slow replica stalling every durable write indefinitely.

---

# What's Next?

We can now tell whether a write is truly durable across replicas. But we still have no mechanism for what happens when the **leader itself** dies — right now, if broker 1 (the leader for `"orders"`) goes down, nothing promotes broker 2 to take over.

**Chapter 18** implements that failover — deliberately with a simple, non-consensus-based election first, so Chapter 19's Raft implementation has something concrete to replace and improve on.

---
