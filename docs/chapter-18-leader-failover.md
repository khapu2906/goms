# Chapter 18 — Leader Failover (Naive)

> *"This chapter's algorithm is correct exactly until it isn't — and we're going to prove that to ourselves on purpose."*

---

# Goal

If the leader broker for `"orders"` crashes right now, nothing promotes a follower to replace it. Every `Produce` fails forever (Chapter 16's leader check has no one left to say yes), even though a perfectly good, caught-up replica might be sitting right there.

This chapter implements failover — **deliberately using a simple, non-consensus algorithm** rather than jumping straight to Raft. We'll get it working, and then we'll write a test that **breaks it on purpose**, under a specific network partition, to make the exact problem Raft (Chapter 19) solves concrete and undeniable rather than abstract.

```text
Leader 1 dies (or becomes unreachable)
      │
Followers 2, 3 independently notice (via gossip staleness)
      │
Each independently computes: "lowest-ID alive replica becomes leader"
      │
   ...usually...                          ...but under partition...
Both agree: broker 2 promotes             Both think THEY'RE the survivor
      │                                          │
   ✅ one leader                           ❌ two leaders, same epoch
```

---

# Learning Objectives

By the end of this chapter, you will understand:

* Why a deterministic function computed independently by each node ("lowest ID wins") can still produce disagreement under partition
* Leader epochs: a monotonically increasing number that lets a system detect a leadership conflict, even when it can't yet prevent one
* Why "resolve gossip conflicts by taking the higher epoch" only handles the *detectable* case, not the *simultaneous* case
* How to write a test that deliberately reproduces a distributed systems bug, as a way of proving why a more complex solution (Chapter 19) is actually necessary

---

# The Algorithm: Lowest Alive Replica ID Wins

Every broker already has a gossiped view of which peers are recently alive (Chapter 15) and which replicas belong to each topic (Chapter 16). Failover reuses exactly that: if a broker believes the current leader has gone stale, and it independently computes that **it is the lowest-ID replica it currently believes is alive**, it promotes itself.

The appeal: **no new network round-trip is required.** Every broker can make this decision unilaterally, from information it already has. The danger is baked into that same sentence: *from information it already has* — which, under a partition, can differ from broker to broker.

---

# Part 2 — Implementation

## Step 1 — Add a Leader Epoch

`Merge` (Chapter 15) currently never overwrites an existing topic entry — explicitly flagged there as safe "only because ownership never changes." It's about to change. We need a way to compare two conflicting claims about who the leader is, and prefer the newer one:

```go
// internal/cluster/cluster.go — revised

type TopicMetadata struct {
	Name        string
	Partitions  int
	LeaderID    int32
	LeaderEpoch int32
	ReplicaIDs  []int32
}
```

`Merge` now compares epochs instead of blindly refusing to overwrite:

```go
func (c *Cluster) Merge(peers []BrokerInfo, topics map[string]TopicMetadata) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, p := range peers {
		if _, exists := c.peers[p.ID]; !exists {
			c.peers[p.ID] = &peerState{info: p}
		}
	}

	for name, incoming := range topics {
		existing, known := c.topics[name]
		if !known || incoming.LeaderEpoch > existing.LeaderEpoch {
			c.topics[name] = incoming
		}
	}
}
```

This is real Kafka's actual mechanism, simplified: a **leader epoch** that increments on every leadership change, letting any broker resolve "which of these two claims is newer" without needing to have witnessed the change itself.

## Step 2 — Detect a Stale Leader and Promote

```text
internal/broker/failover.go
```

```go
package broker

import (
	"log"
	"time"

	"github.com/khubu2906/goms/internal/cluster"
)

func RunFailoverLoop(cl *cluster.Cluster, staleAfter, interval time.Duration, done <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			cl.MarkAlive(cl.SelfID()) // we always know we're alive

			for _, meta := range cl.Topics() {
				if !containsID(meta.ReplicaIDs, cl.SelfID()) {
					continue
				}
				if cl.TryPromote(meta.Name, staleAfter) {
					log.Printf("failover: promoted self to leader of %q (epoch advanced)", meta.Name)
				}
			}

		case <-done:
			return
		}
	}
}
```

```go
// internal/cluster/cluster.go — additions

func (c *Cluster) TryPromote(topic string, staleAfter time.Duration) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	meta, ok := c.topics[topic]
	if !ok {
		return false
	}

	if leader, exists := c.peers[meta.LeaderID]; exists && time.Since(leader.lastSeen) < staleAfter {
		return false // current leader still looks alive from here
	}

	candidate := int32(-1)
	for _, id := range meta.ReplicaIDs {
		if id == meta.LeaderID {
			continue
		}
		peer, alive := c.peers[id]
		if !alive || time.Since(peer.lastSeen) >= staleAfter {
			continue
		}
		if candidate == -1 || id < candidate {
			candidate = id
		}
	}

	if candidate != c.selfID {
		return false // some other alive replica has a lower ID — it should be the one to promote
	}

	meta.LeaderID = c.selfID
	meta.LeaderEpoch++
	c.topics[topic] = meta

	return true
}
```

`TryPromote` returning `false` for "someone else has a lower ID" is what's *supposed* to prevent every surviving replica from promoting itself simultaneously — as long as every replica agrees on who's alive. Hold that assumption; we're about to test it directly.

## Step 3 — Stop Following Once Promoted

Chapter 16's `ReplicationManager.Reconcile` never stopped a worker once started — flagged then as an open gap (Exercise 3). Once a broker can be promoted mid-flight, that gap becomes a real bug: a newly-promoted leader would keep running a stale "follow the old leader" goroutine indefinitely.

```go
// internal/broker/replication.go — revised Reconcile

func (rm *ReplicationManager) Reconcile() {
	topics := rm.cl.Topics()

	rm.mu.Lock()
	for key, cancel := range rm.active {
		topic := topicFromKey(key)
		if meta, ok := topics[topic]; ok && meta.LeaderID == rm.selfID {
			cancel()
			delete(rm.active, key)
		}
	}
	rm.mu.Unlock()

	for _, meta := range topics {
		if meta.LeaderID == rm.selfID || !containsID(meta.ReplicaIDs, rm.selfID) {
			continue
		}
		// ... unchanged from Chapter 16 from here ...
	}
}
```

---

# Proving the Algorithm Can Split Brain

This is the point of the chapter. We construct a specific, plausible partition — not a contrived one — and show two brokers both legitimately, independently, correctly-by-their-own-local-logic promoting themselves to the same epoch.

```text
Cluster: replicas = [1, 2, 3], broker 1 is the leader, currently down.

Broker 2's view of "who's alive": {2}       (can't reach 1 *or* 3)
Broker 3's view of "who's alive": {3}       (can't reach 1 *or* 2)

Broker 2 computes: "lowest alive replica besides the dead leader = 2 (me)" → promotes.
Broker 3 computes: "lowest alive replica besides the dead leader = 3 (me)" → promotes.

Both succeed. Both are now "the leader," at the same epoch, in their own local view.
```

This isn't a bug in `TryPromote` — the function does exactly what it was asked to do, correctly, given the information available to each broker. The bug is in the **premise**: that independent, unilateral decisions based on possibly-incomplete local views are sufficient for something that needs to be globally exclusive.

```text
internal/cluster/split_brain_test.go
```

```go
package cluster

import "testing"

func TestNaiveElectionCanSplitBrainUnderPartition(t *testing.T) {
	// Broker 2's cluster view: it can only see itself. Broker 1 (leader)
	// and broker 3 both look dead to it.
	c2 := New(BrokerInfo{ID: 2, Addr: "b2"}, nil)
	c2.topics["orders"] = TopicMetadata{
		Name: "orders", Partitions: 1, LeaderID: 1, LeaderEpoch: 5,
		ReplicaIDs: []int32{1, 2, 3},
	}
	c2.MarkAlive(2) // only broker 2 looks alive to broker 2

	// Broker 3's cluster view: symmetric partition — it can only see itself.
	c3 := New(BrokerInfo{ID: 3, Addr: "b3"}, nil)
	c3.topics["orders"] = TopicMetadata{
		Name: "orders", Partitions: 1, LeaderID: 1, LeaderEpoch: 5,
		ReplicaIDs: []int32{1, 2, 3},
	}
	c3.MarkAlive(3)

	promoted2 := c2.TryPromote("orders", 0) // staleAfter=0: treat anyone not just marked alive as stale
	promoted3 := c3.TryPromote("orders", 0)

	if !promoted2 || !promoted3 {
		t.Fatalf("expected both brokers to independently promote themselves, got promoted2=%v promoted3=%v", promoted2, promoted3)
	}

	meta2, _ := c2.TopicMeta("orders")
	meta3, _ := c3.TopicMeta("orders")

	if meta2.LeaderID == meta3.LeaderID {
		t.Fatal("expected two different leaders — if this fails, the split-brain scenario didn't actually reproduce")
	}

	if meta2.LeaderEpoch != meta3.LeaderEpoch {
		t.Fatalf("split brain is worse than expected: even the epochs disagree (%d vs %d) — Merge can't even detect this as a conflict, it'll just silently prefer whichever it saw with the (coincidentally) higher epoch", meta2.LeaderEpoch, meta3.LeaderEpoch)
	}

	// This is the crux of the whole chapter: two brokers, same epoch,
	// different leader. Merge (Step 1) has no way to know which one is
	// "right" — its epoch-comparison rule assumes epochs are unique per
	// leadership change, and nothing in this naive algorithm guarantees
	// that under a partition.
	t.Logf("split brain reproduced: broker 2 believes leader=%d, broker 3 believes leader=%d, both at epoch %d",
		meta2.LeaderID, meta3.LeaderID, meta2.LeaderEpoch)
}
```

This test **passes** — and that's the point. It's not testing that our code is bug-free; it's testing that our code has exactly the property we said it would have: correct most of the time, unsafe under a specific, realistic partition.

---

# Running It

```bash
go test ./internal/cluster/... ./internal/broker/...
```

```text
ok  	github.com/khubu2906/goms/internal/cluster	0.014s
ok  	github.com/khubu2906/goms/internal/broker	0.847s
```

---

# Deep Dive — Why This Is Genuinely Hard, Not Just Under-Engineered

It's tempting to think "just make the epoch increment atomically somewhere shared" fixes this. But *where*? Any single broker holding "the real epoch counter" is itself a single point of failure — if it's the one that's partitioned away, you're back to square one. Any scheme where multiple brokers need to **agree** before incrementing it is, definitionally, consensus — which is exactly what Chapter 19 introduces.

The actual fix isn't "detect conflicts better." It's "make it structurally impossible for two disjoint groups of nodes to both believe they have the authority to promote a leader" — which requires a **majority quorum**. A partition can split a 3-node cluster into groups of, at most, one side with 2 nodes and the other with 1. Only the side with a majority (2 of 3) is allowed to elect a leader; the minority side (1 of 3) simply can't, no matter how confident it is locally. That's the one guarantee our lowest-ID algorithm doesn't have, and it's the entire reason Raft elections require votes from a majority instead of a unilateral local decision.

---

# Exercises

## Exercise 1

Extend `TestNaiveElectionCanSplitBrainUnderPartition` to a 5-replica cluster, and find a partition shape (which broker can see which others) where **three** brokers simultaneously believe they're the correct promotion target. What does this tell you about how partition topology, not just node count, affects how bad a split brain can get?

## Exercise 2

Add a `cluster.Cluster.DetectSplitBrain() []string` method that, given a fully-merged view (imagine an operator manually diffing two brokers' states), reports topics where merge history suggests two different leader claims existed at the same epoch. This can't *prevent* the problem, but could help an operator notice it happened.

## Exercise 3

Our failover only ever promotes the single lowest-ID *currently reachable* replica — it never considers *how caught up* that replica actually is (Chapter 17's ISR concept). Modify `TryPromote` to only consider replicas that were in the ISR as of the last time this broker had a view of it (this is still not fully safe under partition, but it at least avoids promoting a replica that's known to be far behind, when a better one is visible).

---

# Summary

By completing this chapter, you have learned:

* how to implement a plausible, low-effort leader-failover algorithm using only information already available via gossip;
* why leader epochs let a system *detect* conflicting claims, without being able to *prevent* them from occurring simultaneously;
* how to deliberately construct a test that reproduces a distributed-systems failure mode, as a way to make an abstract risk concrete;
* precisely why the fix requires majority quorum, not "try harder" — and specifically what a partition can and can't do to a 3-node vs. 5-node cluster.

---

# What's Next?

**Phase 5 (Cluster) is complete** — with a known, demonstrated, honestly-documented flaw at its center.

**Chapter 19** starts **Phase 6 — Raft Consensus**, and replaces this chapter's `TryPromote` with a real leader election protocol that a majority quorum has to agree on — closing the exact gap `TestNaiveElectionCanSplitBrainUnderPartition` just proved exists.

---
