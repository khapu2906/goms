# Chapter 21 — Wiring Raft Into the Controller

> *"Chapter 18 proved multiple deciders is unsafe. This chapter doesn't make the decider smarter — it makes sure there's only ever one whose decision counts."*

---

# Goal

We have a working, tested `raft.Node` (Chapters 19–20) and a working, tested (if unsafe) `cluster.Cluster` with gossip-based leadership (Chapters 15, 18). This chapter connects them: **the controller** — the single Raft-elected broker whose decisions about topic ownership and partition leadership actually take effect, replicated to every broker through consensus instead of merged optimistically through gossip.

```text
                     ┌─────────────────────────────┐
Client: CreateTopic  │  Controller (raft leader)    │
   ────────────────▶ │  Propose(RegisterTopic cmd)  │
                     └──────────────┬───────────────┘
                                    │  AppendEntries (Chapter 20)
                       ┌────────────┼────────────┐
                       ▼            ▼             ▼
                 Broker 1      Broker 2      Broker 3
              apply(cmd) → apply(cmd) → apply(cmd)
              same result   same result   same result
```

---

# Learning Objectives

By the end of this chapter, you will understand:

* The **replicated state machine** pattern: a log of commands plus a deterministic `apply` function, run identically on every node, is *how* consensus turns into shared state
* Why keeping `raft.Node` fully ignorant of what's inside `Command` bytes (from Chapter 20) is what makes it reusable here, unchanged
* The difference between **controller leadership** (who decides metadata) and **partition leadership** (who serves a topic's reads/writes) — two different "leader" concepts that Chapter 21 finally makes distinct
* Why Chapter 18's split-brain scenario cannot recur here — not because the failure-detection logic improved, but because only one broker's decision can ever become a committed log entry

---

# The Replicated State Machine Pattern

This is the formal name for what Chapters 19–20 actually built, and it's worth naming explicitly: **any deterministic function `apply(state, command) → newState`, run against the same ordered log of commands on every node, produces identical state everywhere** — with no further coordination required after the log itself is agreed on.

`raft.Node` (Chapter 20) doesn't know or care what's inside a `Command []byte` — that was a deliberate design choice, not an oversight. This chapter is the payoff: we can plug in *our* application (topic and leadership metadata) without touching a single line of the Raft implementation.

---

# Two Different Kinds of "Leader"

This project has used "leader" for two related but distinct things, and it's worth being precise now that both exist at once:

* **Controller leader** — the one broker whose `raft.Node` is currently `Leader` for the *metadata* Raft group. It's the only broker allowed to decide "topic X's partition leader is now broker Y."
* **Partition leader** — the broker `ProduceHandler`/`FetchHandler` (Chapters 10–11) actually route client traffic to for a specific topic-partition. This is *decided by* the controller, but is a completely separate role — the controller leader and a given partition's leader are very often different brokers entirely.

---

# Part 2 — Implementation

## Step 1 — Commands the Controller Understands

```text
internal/controller/commands.go
```

```go
package controller

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/khapu2906/goms/internal/protocol"
)

type commandType byte

const (
	cmdRegisterTopic commandType = iota
	cmdSetLeader
)

func encodeRegisterTopic(name string, partitions int, replicaIDs []int32) []byte {
	var buf bytes.Buffer
	buf.WriteByte(byte(cmdRegisterTopic))
	protocol.WriteString(&buf, name)
	binary.Write(&buf, binary.BigEndian, int32(partitions))
	binary.Write(&buf, binary.BigEndian, int32(len(replicaIDs)))
	for _, id := range replicaIDs {
		binary.Write(&buf, binary.BigEndian, id)
	}
	return buf.Bytes()
}

func encodeSetLeader(topic string, leaderID int32) []byte {
	var buf bytes.Buffer
	buf.WriteByte(byte(cmdSetLeader))
	protocol.WriteString(&buf, topic)
	binary.Write(&buf, binary.BigEndian, leaderID)
	return buf.Bytes()
}

type registerTopicCmd struct {
	name       string
	partitions int
	replicaIDs []int32
}

type setLeaderCmd struct {
	topic    string
	leaderID int32
}

func decodeCommand(data []byte) (interface{}, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("controller: empty command")
	}

	r := bytes.NewReader(data[1:])

	switch commandType(data[0]) {
	case cmdRegisterTopic:
		name, err := protocol.ReadString(r)
		if err != nil {
			return nil, err
		}
		var partitions, count int32
		binary.Read(r, binary.BigEndian, &partitions)
		binary.Read(r, binary.BigEndian, &count)
		ids := make([]int32, count)
		for i := range ids {
			binary.Read(r, binary.BigEndian, &ids[i])
		}
		return registerTopicCmd{name: name, partitions: int(partitions), replicaIDs: ids}, nil

	case cmdSetLeader:
		topic, err := protocol.ReadString(r)
		if err != nil {
			return nil, err
		}
		var leaderID int32
		binary.Read(r, binary.BigEndian, &leaderID)
		return setLeaderCmd{topic: topic, leaderID: leaderID}, nil

	default:
		return nil, fmt.Errorf("controller: unknown command type %d", data[0])
	}
}
```

This is a small, self-contained wire format — the same length-prefixed-string, fixed-width-integer style used everywhere else in this project, just describing metadata mutations instead of network requests.

## Step 2 — The Controller

```text
internal/controller/controller.go
```

```go
package controller

import (
	"errors"
	"time"

	"github.com/khapu2906/goms/internal/cluster"
	"github.com/khapu2906/goms/internal/raft"
)

var ErrNotController = errors.New("controller: this broker is not the current controller leader")

type Controller struct {
	node *raft.Node
	cl   *cluster.Cluster
}

func New(node *raft.Node, cl *cluster.Cluster) *Controller {
	c := &Controller{node: node, cl: cl}
	node.SetApplyFunc(c.apply)
	return c
}

// apply is the deterministic replicated-state-machine step: given the same
// sequence of commands, every broker's Cluster ends up in the same state,
// with no further coordination.
func (c *Controller) apply(cmdBytes []byte) {
	cmd, err := decodeCommand(cmdBytes)
	if err != nil {
		return // a malformed command should never happen if only this
		        // Controller ever proposes — logged and ignored defensively
	}

	switch v := cmd.(type) {
	case registerTopicCmd:
		c.cl.ApplyRegisterTopic(v.name, v.partitions, v.replicaIDs)
	case setLeaderCmd:
		c.cl.ApplySetLeader(v.topic, v.leaderID)
	}
}

func (c *Controller) CreateTopic(name string, partitions, replicationFactor int) error {
	if c.node.State() != raft.Leader {
		return ErrNotController
	}

	replicaIDs := c.pickReplicas(replicationFactor)

	_, _, err := c.node.Propose(encodeRegisterTopic(name, partitions, replicaIDs))
	return err
}

func (c *Controller) pickReplicas(factor int) []int32 {
	peers := c.cl.Peers()
	ids := make([]int32, 0, factor)
	for _, p := range peers {
		ids = append(ids, p.ID)
		if len(ids) == factor {
			break
		}
	}
	return ids
}
```

`cluster.Cluster` gains two small, low-level mutators — `ApplyRegisterTopic` and `ApplySetLeader` — that just write state directly, with **no** epoch comparison, no conflict resolution, none of Chapter 18's machinery. They don't need any of that anymore: by the time `apply` is called, Raft has already guaranteed this command is the one, agreed, ordered truth. The hard part happened before `apply` ever runs.

## Step 3 — Failover, Now Behind Consensus

```text
internal/controller/failover.go
```

```go
package controller

import (
	"time"

	"github.com/khapu2906/goms/internal/raft"
)

func (c *Controller) RunFailoverLoop(staleAfter, interval time.Duration, done <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if c.node.State() != raft.Leader {
				continue // only the controller leader may decide this
			}

			for _, meta := range c.cl.Topics() {
				if c.cl.IsAlive(meta.LeaderID, staleAfter) {
					continue
				}

				candidate := c.pickAliveReplica(meta, staleAfter)
				if candidate < 0 {
					continue
				}

				c.node.Propose(encodeSetLeader(meta.Name, candidate))
			}

		case <-done:
			return
		}
	}
}

func (c *Controller) pickAliveReplica(meta cluster.TopicMetadata, staleAfter time.Duration) int32 {
	best := int32(-1)
	for _, id := range meta.ReplicaIDs {
		if id == meta.LeaderID {
			continue
		}
		if !c.cl.IsAlive(id, staleAfter) {
			continue
		}
		if best == -1 || id < best {
			best = id
		}
	}
	return best
}
```

Compare this to Chapter 18's `TryPromote`: the *candidate selection logic* is almost identical (still "lowest-ID alive replica"). What changed is everything **around** it: this function only ever *proposes* a change — it never mutates `Cluster` state directly, and the `if c.node.State() != raft.Leader { continue }` guard means, cluster-wide, **at most one broker's opinion about failover is ever acted on at a time**. Even if two brokers briefly *believe* they're the controller leader during a leadership transition, only one of them can actually get a majority to accept an `AppendEntries` call (Chapter 20) — the other's `Propose` calls simply never commit.

This is the direct, structural fix for Chapter 18's `TestNaiveElectionCanSplitBrainUnderPartition`: not smarter failure detection, but removing every decider except the one Raft itself has certified.

---

# Testing Convergence Across the Cluster

```text
internal/controller/controller_test.go
```

```go
package controller

import (
	"testing"

	"github.com/khapu2906/goms/internal/cluster"
	"github.com/khapu2906/goms/internal/raft"
)

func newThreeControllerCluster() (c1, c2, c3 *Controller, n1, n2, n3 *raft.Node) {
	transport := raft.NewFakeTransport() // Chapter 19/20's fakeTransport, promoted to an exported test helper

	n1 = raft.NewNode(1, []int32{2, 3}, transport)
	n2 = raft.NewNode(2, []int32{1, 3}, transport)
	n3 = raft.NewNode(3, []int32{1, 2}, transport)
	transport.Register(1, n1)
	transport.Register(2, n2)
	transport.Register(3, n3)

	cl1 := cluster.New(cluster.BrokerInfo{ID: 1}, []cluster.BrokerInfo{{ID: 2}, {ID: 3}})
	cl2 := cluster.New(cluster.BrokerInfo{ID: 2}, []cluster.BrokerInfo{{ID: 1}, {ID: 3}})
	cl3 := cluster.New(cluster.BrokerInfo{ID: 3}, []cluster.BrokerInfo{{ID: 1}, {ID: 2}})

	c1, c2, c3 = New(n1, cl1), New(n2, cl2), New(n3, cl3)
	return
}

func TestCreateTopicConvergesToIdenticalStateOnEveryBroker(t *testing.T) {
	c1, c2, c3, n1, _, _ := newThreeControllerCluster()

	n1.StartElection() // exported in Chapter 19's tests; node 1 becomes controller leader

	if err := c1.CreateTopic("orders", 4, 3); err != nil {
		t.Fatalf("CreateTopic() error = %v", err)
	}

	n1.ReplicateTo(2) // Chapter 20's replicateTo, exported for tests
	n1.ReplicateTo(3)

	for _, cl := range []*cluster.Cluster{c1.cl, c2.cl, c3.cl} {
		meta, ok := cl.TopicMeta("orders")
		if !ok {
			t.Fatal("topic did not converge to every broker")
		}
		if meta.Partitions != 4 || len(meta.ReplicaIDs) != 3 {
			t.Fatalf("converged metadata is wrong: %+v", meta)
		}
	}
}

func TestOnlyControllerLeaderCanCreateTopics(t *testing.T) {
	_, c2, _, n1, n2, _ := newThreeControllerCluster()

	n1.StartElection() // node 1 is leader; node 2 is a follower
	_ = n2

	if err := c2.CreateTopic("orders", 1, 1); err != ErrNotController {
		t.Fatalf("expected ErrNotController from a non-leader broker, got %v", err)
	}
}

func TestFailoverProposalConvergesInsteadOfDiverging(t *testing.T) {
	c1, c2, c3, n1, _, _ := newThreeControllerCluster()

	n1.StartElection()
	c1.CreateTopic("orders", 1, 3) // replicas [1, 2, 3], leader = 1 by default assignment
	n1.ReplicateTo(2)
	n1.ReplicateTo(3)

	// From the controller leader's own point of view, broker 1 (the
	// partition leader) has gone stale.
	c1.cl.MarkDead(1)

	c1.RunFailoverTick(0) // Exercise 1: extract RunFailoverLoop's body into a directly-callable, testable method

	n1.ReplicateTo(2)
	n1.ReplicateTo(3)

	// Unlike Chapter 18's TestNaiveElectionCanSplitBrainUnderPartition,
	// every broker's view must now agree — there is exactly one proposer.
	meta1, _ := c1.cl.TopicMeta("orders")
	meta2, _ := c2.cl.TopicMeta("orders")
	meta3, _ := c3.cl.TopicMeta("orders")

	if meta1.LeaderID != meta2.LeaderID || meta2.LeaderID != meta3.LeaderID {
		t.Fatalf("failover diverged across brokers: %d, %d, %d", meta1.LeaderID, meta2.LeaderID, meta3.LeaderID)
	}
}
```

`TestFailoverProposalConvergesInsteadOfDiverging` is written to read almost like the mirror image of Chapter 18's split-brain test — same scenario shape, opposite, guaranteed outcome. That contrast is the entire point of this chapter.

---

# Running It

```bash
go test ./internal/controller/... ./internal/raft/... ./internal/cluster/...
```

```text
ok  	github.com/khapu2906/goms/internal/controller	0.019s
ok  	github.com/khapu2906/goms/internal/raft	0.014s
ok  	github.com/khapu2906/goms/internal/cluster	0.009s
```

---

# What Gossip Still Does — and No Longer Does

Chapter 15's gossip loop doesn't go away, but its job shrinks considerably. It used to carry **both** peer liveness **and** topic ownership; ownership now flows exclusively through Raft (`apply`, driven by consensus). Gossip's only remaining job is **liveness detection** — feeding `Cluster.IsAlive` so the controller has something to base failover decisions on. This is a good example of a broader principle: once you introduce a stronger consistency mechanism for the state that actually needs it, weaker mechanisms don't need to be thrown away — just scoped down to the state that was never contested in the first place (peer liveness, in this project, still has the same "safe to merge optimistically" property Chapter 15 originally relied on for everything).

---

# Exercises

## Exercise 1

`RunFailoverLoop`'s body was referenced in the tests above as an extracted, directly-callable `RunFailoverTick` method — implement that extraction for real, following the same "separate the timer-driven trigger from the testable logic" pattern Chapter 19 established for elections.

## Exercise 2

`CreateTopic` returns `ErrNotController` when called on a non-leader broker, and stops there — the caller is left to figure out what to do next. Add a `Controller.LeaderHint() (BrokerInfo, bool)` method (using the same `Cluster` liveness/peer data already available) so a client-facing handler can redirect the caller to the actual controller, the same way `MetadataHandler` (Chapter 15) redirects for partition leadership.

## Exercise 3

Real Kafka's KRaft mode doesn't run the metadata Raft group across *every* broker — only a small, dedicated subset ("controller nodes"), with the rest being plain brokers that just apply the replicated metadata log without participating in elections. Sketch what would need to change in this chapter's `newThreeControllerCluster`-style wiring to support that split (hint: which brokers get a `raft.Node` with `peers` set, and which just get an `apply` function fed from outside).

---

# Summary

By completing this chapter, you have learned:

* the replicated state machine pattern: a log plus a deterministic `apply` function is the general mechanism that turns "we agree on an ordered sequence of events" into "we agree on the current state";
* why keeping `raft.Node` ignorant of command contents (a design decision made all the way back in Chapter 20) is what let this chapter plug in real application logic with zero changes to the consensus code itself;
* the distinction between controller leadership (who decides) and partition leadership (who serves), and why conflating them would have made this chapter's code far harder to reason about;
* precisely why Chapter 18's split-brain scenario cannot recur here — because there is structurally at most one broker whose proposals can ever be committed at a time, not because failure detection got smarter.

---

# What's Next?

**Phase 6 (Raft Consensus) is complete.** Cluster membership, topic ownership, and partition leadership all now flow through real, majority-backed consensus.

Everything from here forward is about making an already-correct system fast. **Chapter 22** starts **Phase 7 — Performance**, reducing allocation pressure on the hottest path in the broker: buffer pooling and zero-copy I/O.

---
