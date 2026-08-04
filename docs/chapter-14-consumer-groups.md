# Chapter 14 — Consumer Groups & Rebalancing

> *"Two consumers reading the same partition aren't sharing work. They're duplicating it."*

---

# Goal

Right now, nothing stops two independent `Consumer` instances (Chapter 12) from both being pointed at partition 0 of `"orders"` — they'd both process every message, in full, independently. That's not parallelism, it's redundant work with no coordination.

This chapter closes **Phase 4 — Consumer** by building **consumer groups**: a way for multiple consumer instances sharing a `group` name to divide a topic's partitions among themselves, so each partition is owned by exactly one member at a time — and to **rebalance** that ownership automatically when a member joins or disappears.

```text
Topic "orders" — 4 partitions
Group "billing" — 2 members

Before member B joins:        After member B joins:
  A: [0, 1, 2, 3]                A: [0, 1]
                                  B: [2, 3]

Member A crashes (heartbeat times out):
  B: [0, 1, 2, 3]   ← automatic rebalance picks up A's partitions
```

---

# Learning Objectives

By the end of this chapter, you will understand:

* Why partition ownership within a group must be exclusive, and why that requires broker-side coordination, not a client-side convention
* A simplified version of Kafka's real group membership protocol: join, heartbeat, rebalance
* How to detect a dead group member without an explicit "goodbye" message, using heartbeat timeouts
* Managing a dynamic set of goroutines — starting and stopping per-partition workers as assignments change — using `context.CancelFunc` tracked in a map

---

# Why This Needs the Broker's Help

A client-side convention ("consumer instances agree among themselves who reads what") doesn't survive contact with reality: instances start and stop independently, don't share memory, and can't reliably detect each other crashing. Something that outlives any individual consumer — the broker — has to own the assignment decision and notice when a member has gone quiet.

This is the job of a **group coordinator**: broker-side state tracking, for each group, who its current members are and which partitions each one owns.

---

# Part 2 — Implementation

## Step 1 — Partition Assignment

The assignment algorithm itself is the simplest part: sort member IDs, sort partitions, hand them out round-robin. Deterministic, and — critically — every member computing it independently from the same inputs would reach the same answer (not that we need that property yet, since only the broker computes it, but it's the same property real Kafka's assignors rely on when assignment is computed client-side).

```text
internal/broker/assignment.go
```

```go
package broker

import "sort"

// assignPartitions splits numPartitions round-robin across memberIDs,
// sorted for determinism.
func assignPartitions(memberIDs []string, numPartitions int) map[string][]int32 {
	assignment := make(map[string][]int32)

	if len(memberIDs) == 0 {
		return assignment
	}

	ids := make([]string, len(memberIDs))
	copy(ids, memberIDs)
	sort.Strings(ids)

	for i := 0; i < numPartitions; i++ {
		member := ids[i%len(ids)]
		assignment[member] = append(assignment[member], int32(i))
	}

	return assignment
}
```

## Step 2 — The Group and Coordinator

```text
internal/broker/group.go
```

```go
package broker

import (
	"sync"
	"time"
)

type member struct {
	id            string
	lastHeartbeat time.Time
}

type Group struct {
	mu sync.RWMutex

	id         string
	topic      string
	partitions int

	members    map[string]*member
	assignment map[string][]int32
	generation int
}

func (g *Group) rebalanceLocked() {
	ids := make([]string, 0, len(g.members))
	for id := range g.members {
		ids = append(ids, id)
	}

	g.assignment = assignPartitions(ids, g.partitions)
	g.generation++
}

type GroupCoordinator struct {
	mu     sync.RWMutex
	groups map[string]*Group
}

func NewGroupCoordinator() *GroupCoordinator {
	return &GroupCoordinator{groups: make(map[string]*Group)}
}

func (c *GroupCoordinator) getOrCreateGroup(groupID, topic string, numPartitions int) *Group {
	c.mu.Lock()
	defer c.mu.Unlock()

	g, ok := c.groups[groupID]
	if !ok {
		g = &Group{
			id:         groupID,
			topic:      topic,
			partitions: numPartitions,
			members:    make(map[string]*member),
		}
		c.groups[groupID] = g
	}

	return g
}

// Join adds memberID to the group (or refreshes it, if already present),
// triggers a rebalance, and returns this member's new assignment and the
// group's current generation.
func (c *GroupCoordinator) Join(groupID, topic string, numPartitions int, memberID string) (assignment []int32, generation int) {
	g := c.getOrCreateGroup(groupID, topic, numPartitions)

	g.mu.Lock()
	defer g.mu.Unlock()

	g.members[memberID] = &member{id: memberID, lastHeartbeat: time.Now()}
	g.rebalanceLocked()

	return g.assignment[memberID], g.generation
}

// Heartbeat refreshes memberID's liveness and returns its current
// assignment — which may have changed since the last heartbeat, if a
// rebalance happened in between.
func (c *GroupCoordinator) Heartbeat(groupID, memberID string) (assignment []int32, generation int, ok bool) {
	c.mu.RLock()
	g, exists := c.groups[groupID]
	c.mu.RUnlock()

	if !exists {
		return nil, 0, false
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	m, exists := g.members[memberID]
	if !exists {
		return nil, 0, false
	}

	m.lastHeartbeat = time.Now()

	return g.assignment[memberID], g.generation, true
}
```

## Step 3 — Detecting Dead Members

A member that stops heartbeating (crashed, network partition, `kill -9`) never sends a "goodbye." The coordinator has to notice via **absence** — a background sweep, on the same `time.Ticker` pattern Chapter 7 used for retention:

```go
func (c *GroupCoordinator) RunExpirySweep(interval, timeout time.Duration, done <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			c.expireStaleMembers(timeout)
		case <-done:
			return
		}
	}
}

func (c *GroupCoordinator) expireStaleMembers(timeout time.Duration) {
	c.mu.RLock()
	groups := make([]*Group, 0, len(c.groups))
	for _, g := range c.groups {
		groups = append(groups, g)
	}
	c.mu.RUnlock()

	for _, g := range groups {
		g.mu.Lock()
		changed := false

		for id, m := range g.members {
			if time.Since(m.lastHeartbeat) > timeout {
				delete(g.members, id)
				changed = true
			}
		}

		if changed {
			g.rebalanceLocked()
		}

		g.mu.Unlock()
	}
}
```

Every removal triggers `rebalanceLocked()` immediately — the remaining members won't find out until their *next* heartbeat response, which is an inherent, bounded delay in any heartbeat-based failure detector: you can never detect a failure faster than your heartbeat/timeout interval allows.

## Step 4 — Wire It Into the Dispatcher

```go
// internal/protocol/apikeys.go — additions
APIKeyJoinGroup int16 = 11
APIKeyHeartbeat int16 = 12
```

```text
internal/broker/group_handlers.go
```

```go
package broker

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/khapu2906/goms/internal/protocol"
)

func JoinGroupHandler(coord *GroupCoordinator, topics *TopicManager) Handler {
	return func(body []byte) ([]byte, error) {
		r := bytes.NewReader(body)

		groupID, err := protocol.ReadString(r)
		if err != nil {
			return nil, fmt.Errorf("broker: join group: read group id: %w", err)
		}
		topicName, err := protocol.ReadString(r)
		if err != nil {
			return nil, fmt.Errorf("broker: join group: read topic: %w", err)
		}
		memberID, err := protocol.ReadString(r)
		if err != nil {
			return nil, fmt.Errorf("broker: join group: read member id: %w", err)
		}

		topic, ok := topics.GetTopic(topicName)
		if !ok {
			return nil, fmt.Errorf("broker: join group: unknown topic %q", topicName)
		}

		assignment, generation := coord.Join(groupID, topicName, len(topic.Partitions), memberID)

		return encodeAssignment(assignment, generation), nil
	}
}

func HeartbeatHandler(coord *GroupCoordinator) Handler {
	return func(body []byte) ([]byte, error) {
		r := bytes.NewReader(body)

		groupID, err := protocol.ReadString(r)
		if err != nil {
			return nil, fmt.Errorf("broker: heartbeat: read group id: %w", err)
		}
		memberID, err := protocol.ReadString(r)
		if err != nil {
			return nil, fmt.Errorf("broker: heartbeat: read member id: %w", err)
		}

		assignment, generation, ok := coord.Heartbeat(groupID, memberID)
		if !ok {
			return nil, fmt.Errorf("broker: heartbeat: unknown member %q in group %q", memberID, groupID)
		}

		return encodeAssignment(assignment, generation), nil
	}
}

func encodeAssignment(partitions []int32, generation int) []byte {
	var buf bytes.Buffer
	binary.Write(&buf, binary.BigEndian, int32(generation))
	binary.Write(&buf, binary.BigEndian, int32(len(partitions)))
	for _, p := range partitions {
		binary.Write(&buf, binary.BigEndian, p)
	}
	return buf.Bytes()
}
```

A member whose heartbeat comes back with `unknown member` (because the expiry sweep already dropped it) knows it needs to re-`Join` from scratch — the same recovery path a brand-new member takes.

## Step 5 — A Group-Aware Consumer

This is where per-partition `Consumer`s from Chapters 12–13 get composed into something that reacts to assignment changes by starting and stopping goroutines dynamically.

```text
internal/consumer/group.go
```

```go
package consumer

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	"github.com/khapu2906/goms/internal/protocol"
)

type GroupConsumer struct {
	addr     string
	group    string
	topic    string
	memberID string
	handle   func(protocol.Record)

	conn net.Conn

	mu     sync.Mutex
	active map[int32]context.CancelFunc
}

func JoinGroup(addr, group, topic string, handle func(protocol.Record)) (*GroupConsumer, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}

	gc := &GroupConsumer{
		addr:     addr,
		group:    group,
		topic:    topic,
		memberID: fmt.Sprintf("member-%d", time.Now().UnixNano()),
		handle:   handle,
		conn:     conn,
		active:   make(map[int32]context.CancelFunc),
	}

	assignment, _, err := gc.sendJoinOrHeartbeat(protocol.APIKeyJoinGroup)
	if err != nil {
		conn.Close()
		return nil, err
	}

	gc.applyAssignment(assignment)
	return gc, nil
}

// applyAssignment reconciles the currently-running per-partition workers
// with a new assignment: stop whatever we no longer own, start whatever's
// new. Partitions we already own and still own are left running untouched.
func (gc *GroupConsumer) applyAssignment(partitions []int32) {
	gc.mu.Lock()
	defer gc.mu.Unlock()

	want := make(map[int32]bool, len(partitions))
	for _, p := range partitions {
		want[p] = true
	}

	for p, cancel := range gc.active {
		if !want[p] {
			cancel()
			delete(gc.active, p)
		}
	}

	for p := range want {
		if _, running := gc.active[p]; running {
			continue
		}

		ctx, cancel := context.WithCancel(context.Background())
		gc.active[p] = cancel

		go gc.runPartitionWorker(ctx, p)
	}
}

func (gc *GroupConsumer) runPartitionWorker(ctx context.Context, partitionID int32) {
	c, err := DialWithGroup(gc.addr, gc.group, gc.topic, partitionID)
	if err != nil {
		log.Printf("group consumer %s: partition %d: %v", gc.memberID, partitionID, err)
		return
	}
	defer c.Close()

	if err := c.Run(ctx, gc.handle); err != nil && ctx.Err() == nil {
		log.Printf("group consumer %s: partition %d: %v", gc.memberID, partitionID, err)
	}
}

// RunHeartbeatLoop must be running for as long as this member should stay
// in the group. Stopping it (via ctx) also stops every active partition
// worker.
func (gc *GroupConsumer) RunHeartbeatLoop(ctx context.Context, interval time.Duration) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			assignment, _, err := gc.sendJoinOrHeartbeat(protocol.APIKeyHeartbeat)
			if err != nil {
				return err
			}
			gc.applyAssignment(assignment)

		case <-ctx.Done():
			gc.mu.Lock()
			for _, cancel := range gc.active {
				cancel()
			}
			gc.mu.Unlock()
			return ctx.Err()
		}
	}
}
```

`gc.active` is a `map[int32]context.CancelFunc` — one cancellation handle per currently-running partition worker goroutine. `applyAssignment` is the reconciliation step: compute the set we *want*, diff it against the set we *have*, cancel what shouldn't exist anymore, and start what's missing. This "reconcile desired state against actual state" shape shows up constantly in real distributed systems (it's exactly how Kubernetes controllers work, for instance) — this is a small, self-contained example of the same pattern.

`sendJoinOrHeartbeat` is a short helper (send the request with the given API key and either `[groupID, topic, memberID]` or `[groupID, memberID]` body depending on which, parse the `encodeAssignment` response) — mechanical enough to leave as an implementation exercise following the request-building pattern already established in Chapters 12–13.

---

# Testing Rebalance Behavior

Rebalancing is exactly the kind of logic that's much easier to test at the `GroupCoordinator` level directly than through the network — no sockets, no goroutine timing, just direct calls:

```text
internal/broker/group_test.go
```

```go
package broker

import (
	"testing"
	"time"
)

func TestAssignPartitionsDistributesRoundRobin(t *testing.T) {
	assignment := assignPartitions([]string{"a", "b"}, 4)

	if len(assignment["a"]) != 2 || len(assignment["b"]) != 2 {
		t.Fatalf("uneven assignment: %v", assignment)
	}
}

func TestJoinTriggersRebalanceAcrossMembers(t *testing.T) {
	coord := NewGroupCoordinator()

	assignA, genA := coord.Join("billing", "orders", 4, "member-a")
	if len(assignA) != 4 {
		t.Fatalf("solo member got %v, want all 4 partitions", assignA)
	}

	assignA2, genB := coord.Join("billing", "orders", 4, "member-b")
	_ = assignA2

	if genB <= genA {
		t.Fatalf("generation did not advance after second member joined: %d -> %d", genA, genB)
	}

	assignB, _, ok := coord.Heartbeat("billing", "member-b")
	if !ok {
		t.Fatal("expected member-b to be known after joining")
	}

	assignAAfter, _, _ := coord.Heartbeat("billing", "member-a")

	if len(assignAAfter)+len(assignB) != 4 {
		t.Fatalf("partitions not fully covered: a=%v b=%v", assignAAfter, assignB)
	}
	if len(assignAAfter) == 4 || len(assignB) == 4 {
		t.Fatalf("expected partitions split between members, got a=%v b=%v", assignAAfter, assignB)
	}
}

func TestExpireStaleMemberTriggersRebalance(t *testing.T) {
	coord := NewGroupCoordinator()

	coord.Join("billing", "orders", 4, "member-a")
	coord.Join("billing", "orders", 4, "member-b")

	// Simulate member-b going silent by rewinding its heartbeat clock.
	g := coord.groups["billing"]
	g.mu.Lock()
	g.members["member-b"].lastHeartbeat = time.Now().Add(-1 * time.Hour)
	g.mu.Unlock()

	coord.expireStaleMembers(30 * time.Second)

	assignA, _, ok := coord.Heartbeat("billing", "member-a")
	if !ok {
		t.Fatal("member-a should still be a known member")
	}
	if len(assignA) != 4 {
		t.Fatalf("member-a should have absorbed member-b's partitions, got %v", assignA)
	}

	if _, _, ok := coord.Heartbeat("billing", "member-b"); ok {
		t.Fatal("member-b should have been expired")
	}
}
```

`TestExpireStaleMemberTriggersRebalance` is the one that matters most: it proves ownership actually moves to the surviving member once the other one goes quiet, without either member needing to say goodbye.

---

# Running It

```bash
go test ./internal/broker/...
```

```text
ok  	github.com/khapu2906/goms/internal/broker	0.058s
```

---

# Current Limitations

* Assignment is always full round-robin recomputed from scratch on every rebalance — a member that already owned partitions 0–1 can be reassigned to 2–3 on the next rebalance for no reason other than sort order shifting. Real Kafka's "sticky" assignor minimizes this churn; ours doesn't try to.
* One coordinator, in one broker process's memory. Chapter 15 onward, once multiple brokers exist, this state needs to live somewhere every broker can see and agree on — which is exactly what that chapter's metadata layer is for.

---

# Exercises

## Exercise 1

Implement `sendJoinOrHeartbeat` in full (it was left as an exercise in Step 5), following the request/response building pattern from `Consumer.Poll` (Chapter 12) and `Consumer.CommitOffset` (Chapter 13).

## Exercise 2

Write an integration test using the in-process broker technique from Chapter 12's consumer test: start two `GroupConsumer`s in the same group against a real 4-partition topic, produce 8 messages, and confirm every message is delivered to exactly one of the two consumers' `handle` callbacks — no duplicates, no misses.

## Exercise 3

`expireStaleMembers` walks every group on every tick, even ones with no expired members. For a broker with thousands of groups, sketch a cheaper approach — for example, a min-heap keyed by `lastHeartbeat`, so the sweep only has to look at members that are actually candidates for expiry.

---

# Summary

By completing this chapter, you have learned:

* why partition ownership within a group has to be coordinated broker-side, not assumed client-side;
* how to implement join/heartbeat/rebalance as broker state, guarded by per-group locks so groups don't contend with each other;
* how to detect member failure via heartbeat timeout, and the inherent detection-latency tradeoff that comes with any interval-based failure detector;
* how to dynamically reconcile a set of running goroutines against a changing desired state, using a map of `context.CancelFunc`s — the same "diff desired vs. actual" shape that shows up throughout distributed systems tooling.

---

# What's Next?

**Phase 4 (Consumer) is complete.** We can produce, fetch, commit progress durably, and coordinate multiple consumers sharing a topic's partitions — all within a single broker process.

Every chapter so far has assumed exactly one broker. **Chapter 15** starts **Phase 5 — Cluster**, where that assumption finally breaks: multiple brokers, aware of each other, sharing metadata about who's responsible for what.

---
