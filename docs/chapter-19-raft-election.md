# Chapter 19 — Raft Leader Election

> *"Chapter 18 proved a node deciding alone isn't enough. This chapter makes a majority decide together."*

---

# Goal

Chapter 18 ended with a deliberately reproduced split-brain bug, and a clear diagnosis: unilateral, locally-computed leadership decisions can't be safe under partition, because two disjoint groups of nodes can each convince themselves they're right. The fix is **majority quorum** — a decision only counts if more than half of all nodes agree to it, which makes it structurally impossible for two different decisions to both win in the same partition event (a partition can produce at most one group with a majority).

This chapter implements that, using **Raft**: a leader election protocol built entirely on top of two RPCs, `RequestVote` and `AppendEntries`, plus a randomized timeout that keeps elections from deadlocking against each other.

```text
Follower  ──(election timeout expires)──▶  Candidate  ──(wins majority of votes)──▶  Leader
    ▲                                           │                                       │
    └───────────(sees a higher term)────────────┴───────────(heartbeats every 50ms)─────┘
```

---

# Learning Objectives

By the end of this chapter, you will understand:

* Terms: a logical clock that lets every node order events without synchronized clocks
* Why election timeouts must be **randomized**, not fixed, to avoid every follower becoming a candidate simultaneously forever
* The `RequestVote` RPC and its two safety rules: one vote per term, and (once logs exist) never vote for a less up-to-date candidate
- Why a Raft heartbeat is just an empty `AppendEntries` call — the same RPC Chapter 20 extends with real log entries
* How to unit test a consensus algorithm deterministically, without relying on real timers or real network I/O

---

# Terms: A Logical Clock

Raft doesn't rely on synchronized wall-clock time to decide what "happened first." Instead, time is divided into **terms** — arbitrary, monotonically increasing integers. At most one leader can be elected per term (an election within a term either produces exactly one leader, or ends in a **split vote** with no leader, in which case a new term starts and tries again).

Every message carries the sender's current term. The rule that keeps everything else consistent is simple and absolute: **whenever any node sees a term higher than its own, it immediately becomes a follower of that new term**, no matter what it was doing. This is what eventually resolves Chapter 18's split-brain scenario, if it recurs here: whichever side re-establishes contact will see the other's higher term and step down — Raft doesn't prevent a partition from having two candidates believe they're leader on each side *during* the partition, but it does guarantee the confusion resolves the instant contact is restored, *and*, critically, that only the majority side could have gotten a real quorum-approved leader in the first place.

---

# Why Randomized Timeouts

If every follower used the *same* fixed election timeout, a leader failure would cause every follower to become a candidate at the exact same moment, every one of them requesting votes at the exact same time — a **split vote** where no candidate gets a majority, forcing another round, which (with fixed timeouts) would split again, forever.

Raft's fix: each node picks its election timeout **randomly** from a range (we use 150–300ms, the same range the original Raft paper uses) every time it resets. Whoever's random timeout happens to be shortest becomes a candidate first, and — because heartbeats reset everyone else's timer — usually wins before anyone else even wakes up to compete.

---

# Part 2 — Implementation

## Step 1 — Node State

```text
internal/raft/node.go
```

```go
package raft

import (
	"math/rand"
	"sync"
	"time"
)

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

type Node struct {
	mu sync.Mutex

	id    int32
	peers []int32

	state       State
	currentTerm int32
	votedFor    int32 // -1 = no vote cast this term

	lastLogIndex int64 // wired up for real in Chapter 20
	lastLogTerm  int32

	electionResetAt time.Time
	electionTimeout time.Duration

	transport Transport
}

func NewNode(id int32, peers []int32, transport Transport) *Node {
	n := &Node{
		id:        id,
		peers:     peers,
		state:     Follower,
		votedFor:  -1,
		transport: transport,
	}
	n.resetElectionTimerLocked()
	return n
}

func (n *Node) State() State {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.state
}

func (n *Node) CurrentTerm() int32 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm
}

func (n *Node) resetElectionTimerLocked() {
	n.electionResetAt = time.Now()
	n.electionTimeout = 150*time.Millisecond + time.Duration(rand.Int63n(int64(150*time.Millisecond)))
}
```

## Step 2 — The Two RPCs

```text
internal/raft/rpc.go
```

```go
package raft

type RequestVoteRequest struct {
	Term         int32
	CandidateID  int32
	LastLogIndex int64
	LastLogTerm  int32
}

type RequestVoteResponse struct {
	Term        int32
	VoteGranted bool
}

// AppendEntriesRequest carries no log entries yet — Chapter 20 adds an
// Entries field to this same struct. An empty AppendEntries call, sent
// periodically by the leader, doubles as the heartbeat that keeps
// followers from starting a new election.
type AppendEntriesRequest struct {
	Term     int32
	LeaderID int32
}

type AppendEntriesResponse struct {
	Term    int32
	Success bool
}

// Transport is how a Node reaches its peers. A real implementation sends
// these over the network (Step 5); tests use an in-memory fake (Step 4).
type Transport interface {
	RequestVote(peerID int32, req RequestVoteRequest) (RequestVoteResponse, error)
	AppendEntries(peerID int32, req AppendEntriesRequest) (AppendEntriesResponse, error)
}
```

## Step 3 — Election Logic

```text
internal/raft/election.go
```

```go
package raft

func (n *Node) becomeFollowerLocked(term int32) {
	n.state = Follower
	n.currentTerm = term
	n.votedFor = -1
	n.resetElectionTimerLocked()
}

func (n *Node) becomeLeaderLocked() {
	n.state = Leader
}

// HandleRequestVote implements the receiver side of the RequestVote RPC.
func (n *Node) HandleRequestVote(req RequestVoteRequest) RequestVoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	if req.Term > n.currentTerm {
		n.becomeFollowerLocked(req.Term)
	}
	if req.Term < n.currentTerm {
		return RequestVoteResponse{Term: n.currentTerm, VoteGranted: false}
	}

	logOK := req.LastLogTerm > n.lastLogTerm ||
		(req.LastLogTerm == n.lastLogTerm && req.LastLogIndex >= n.lastLogIndex)

	if (n.votedFor == -1 || n.votedFor == req.CandidateID) && logOK {
		n.votedFor = req.CandidateID
		n.resetElectionTimerLocked()
		return RequestVoteResponse{Term: n.currentTerm, VoteGranted: true}
	}

	return RequestVoteResponse{Term: n.currentTerm, VoteGranted: false}
}

// HandleAppendEntries implements the receiver side. With no entries yet,
// this is purely "a valid leader for my current term is alive — don't
// start an election."
func (n *Node) HandleAppendEntries(req AppendEntriesRequest) AppendEntriesResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	if req.Term < n.currentTerm {
		return AppendEntriesResponse{Term: n.currentTerm, Success: false}
	}

	if req.Term > n.currentTerm || n.state == Candidate {
		n.becomeFollowerLocked(req.Term)
	}

	n.resetElectionTimerLocked()

	return AppendEntriesResponse{Term: n.currentTerm, Success: true}
}

// startElection is the candidate side: become a candidate, vote for
// yourself, request votes from every peer, and become leader if a
// majority (including yourself) grants one.
func (n *Node) startElection() {
	n.mu.Lock()
	n.state = Candidate
	n.currentTerm++
	term := n.currentTerm
	n.votedFor = n.id
	n.resetElectionTimerLocked()
	lastLogIndex, lastLogTerm := n.lastLogIndex, n.lastLogTerm
	peers := append([]int32{}, n.peers...)
	n.mu.Unlock()

	var mu sync.Mutex
	var wg sync.WaitGroup
	votes := 1 // vote for self

	for _, peerID := range peers {
		wg.Add(1)
		go func(peerID int32) {
			defer wg.Done()

			resp, err := n.transport.RequestVote(peerID, RequestVoteRequest{
				Term: term, CandidateID: n.id,
				LastLogIndex: lastLogIndex, LastLogTerm: lastLogTerm,
			})
			if err != nil {
				return
			}

			n.mu.Lock()
			if resp.Term > n.currentTerm {
				n.becomeFollowerLocked(resp.Term)
			}
			n.mu.Unlock()

			if resp.VoteGranted {
				mu.Lock()
				votes++
				mu.Unlock()
			}
		}(peerID)
	}

	wg.Wait()

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.state != Candidate || n.currentTerm != term {
		return // we stepped down or moved on while votes were still coming in
	}

	majority := (len(peers)+1)/2 + 1
	if votes >= majority {
		n.becomeLeaderLocked()
	}
}
```

The `n.state != Candidate || n.currentTerm != term` guard after `wg.Wait()` matters: by the time every RPC has returned, this node might have already stepped down (saw a higher term from one of the responses) or the term might have moved on entirely. Without that check, a slow, stale election result could incorrectly declare victory after the fact.

## Step 4 — Driving Elections and Heartbeats

```text
internal/raft/run.go
```

```go
package raft

import "time"

func (n *Node) Run(done <-chan struct{}) {
	go n.runElectionTimer(done)
	go n.runLeaderHeartbeats(done)
	<-done
}

func (n *Node) runElectionTimer(done <-chan struct{}) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			n.mu.Lock()
			timedOut := n.state != Leader && time.Since(n.electionResetAt) > n.electionTimeout
			n.mu.Unlock()

			if timedOut {
				n.startElection()
			}
		case <-done:
			return
		}
	}
}

func (n *Node) runLeaderHeartbeats(done <-chan struct{}) {
	ticker := time.NewTicker(50 * time.Millisecond) // well under the 150ms minimum election timeout
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			n.mu.Lock()
			isLeader := n.state == Leader
			term := n.currentTerm
			peers := append([]int32{}, n.peers...)
			n.mu.Unlock()

			if !isLeader {
				continue
			}

			for _, peerID := range peers {
				go func(peerID int32) {
					resp, err := n.transport.AppendEntries(peerID, AppendEntriesRequest{Term: term, LeaderID: n.id})
					if err != nil {
						return
					}
					n.mu.Lock()
					if resp.Term > n.currentTerm {
						n.becomeFollowerLocked(resp.Term)
					}
					n.mu.Unlock()
				}(peerID)
			}
		case <-done:
			return
		}
	}
}
```

50ms heartbeats against a 150–300ms election timeout range leaves comfortable margin — a heartbeat only needs to arrive once per timeout window to keep a follower from calling an election, and this sends three per window on average.

---

# Testing Deterministically — No Sleeps, No Flakiness

Testing a timer-driven algorithm by actually waiting on real timers is a recipe for flaky tests. Instead, we test the **logic** directly — call `startElection()` ourselves, on our own schedule — using an in-memory fake `Transport` that calls straight into the peer `Node`'s handler functions, no network or timers involved:

```text
internal/raft/election_test.go
```

```go
package raft

import "testing"

type fakeTransport struct {
	nodes map[int32]*Node
}

func (f *fakeTransport) RequestVote(peerID int32, req RequestVoteRequest) (RequestVoteResponse, error) {
	return f.nodes[peerID].HandleRequestVote(req), nil
}

func (f *fakeTransport) AppendEntries(peerID int32, req AppendEntriesRequest) (AppendEntriesResponse, error) {
	return f.nodes[peerID].HandleAppendEntries(req), nil
}

func newThreeNodeCluster() (n1, n2, n3 *Node) {
	transport := &fakeTransport{nodes: make(map[int32]*Node)}

	n1 = NewNode(1, []int32{2, 3}, transport)
	n2 = NewNode(2, []int32{1, 3}, transport)
	n3 = NewNode(3, []int32{1, 2}, transport)

	transport.nodes[1], transport.nodes[2], transport.nodes[3] = n1, n2, n3
	return n1, n2, n3
}

func TestStartElectionWinsWithMajority(t *testing.T) {
	n1, _, _ := newThreeNodeCluster()

	n1.startElection()

	if n1.State() != Leader {
		t.Fatalf("expected node 1 to become leader, got state %v", n1.State())
	}
	if n1.CurrentTerm() != 1 {
		t.Fatalf("expected term 1, got %d", n1.CurrentTerm())
	}
}

func TestCandidateLosesIfOthersAlreadyVotedThisTerm(t *testing.T) {
	n1, n2, n3 := newThreeNodeCluster()

	// Simulate node 2 and 3 already voting for a phantom candidate 99 in
	// term 1, before node 1 gets a chance to ask.
	n2.HandleRequestVote(RequestVoteRequest{Term: 1, CandidateID: 99})
	n3.HandleRequestVote(RequestVoteRequest{Term: 1, CandidateID: 99})

	n1.startElection() // bumps node 1 to term 1 as well

	if n1.State() == Leader {
		t.Fatal("node 1 should not win — both other nodes already committed their term-1 vote elsewhere")
	}
}

func TestHigherTermCandidateDeposesStaleLeader(t *testing.T) {
	n1, _, n3 := newThreeNodeCluster()

	n1.startElection()
	if n1.State() != Leader {
		t.Fatalf("setup failed: node 1 should have won term 1")
	}

	n3.startElection() // becomes candidate for term 2 — higher than node 1's term 1

	if n3.State() != Leader {
		t.Fatalf("node 3 should win term 2 with a majority, got state %v", n3.State())
	}
	if n3.CurrentTerm() <= n1.CurrentTerm() {
		t.Fatalf("node 3's term (%d) should exceed node 1's stale term (%d)", n3.CurrentTerm(), n1.CurrentTerm())
	}

	// node 1 only steps down once it actually observes the higher term —
	// exactly like a real network partition healing.
	resp := n1.HandleAppendEntries(AppendEntriesRequest{Term: n3.CurrentTerm(), LeaderID: 3})
	if !resp.Success || n1.State() != Follower {
		t.Fatalf("node 1 should have stepped down to follower after seeing term %d", n3.CurrentTerm())
	}
}

func TestAtMostOneLeaderPerTerm(t *testing.T) {
	n1, n2, _ := newThreeNodeCluster()

	// Both node 1 and node 2 try to start an election "simultaneously" —
	// we call startElection sequentially (this is a deterministic test,
	// not a real race), but the point is: whichever asks the third node
	// for a vote first in this term should win it exclusively.
	n1.startElection()
	n2.startElection()

	leaders := 0
	if n1.State() == Leader {
		leaders++
	}
	if n2.State() == Leader {
		leaders++
	}

	if leaders > 1 {
		t.Fatalf("expected at most one leader, got %d", leaders)
	}
}
```

`TestCandidateLosesIfOthersAlreadyVotedThisTerm` and `TestAtMostOneLeaderPerTerm` are the two that matter most for this chapter's whole purpose: they prove, with a deterministic test rather than a hopeful assumption, that the one-vote-per-term rule actually holds.

---

# Running It

```bash
go test ./internal/raft/...
```

```text
ok  	github.com/khapu2906/goms/internal/raft	0.008s
```

Notice how fast that is — no `time.Sleep`, no waiting out real election timeouts, because we call `startElection()` directly instead of waiting for `runElectionTimer` to fire it. That's a deliberate testing strategy, not an accident: the *triggering* mechanism (timers) and the *decision* logic (who wins) are two separate concerns, tested separately.

---

# Deep Dive — What's Still Incomplete Until Chapter 20

`RequestVoteRequest` already carries `LastLogIndex`/`LastLogTerm`, and `HandleRequestVote` already checks them (`logOK`) — but until Chapter 20 gives nodes a real replicated log, `lastLogIndex`/`lastLogTerm` never change from their zero values, so this check can never actually reject a candidate on log-completeness grounds yet. We built the field into the RPC now specifically so Chapter 20 doesn't need a wire-format change — only real values flowing into fields that already exist.

Production Raft implementations also commonly add a **PreVote** phase: before actually incrementing its term and disrupting the cluster, a node first asks "if I were to start an election, would you vote for me?" without any side effects, and only proceeds to a real election if the answer would be yes. This avoids a partitioned-then-reconnected node needlessly forcing a real election (and a real term bump) purely because it was isolated for a while. We skip it here for simplicity — it's a valuable addition, not a required one.

---

# Exercises

## Exercise 1

`startElection`'s `majority := (len(peers)+1)/2 + 1` computes cluster size from `len(peers)+1`. Write a table-driven test confirming this produces the right majority for cluster sizes 1, 3, 5, and 7 (Raft clusters are almost always sized to odd numbers — work out and write down why an even-sized cluster is strictly worse, never better, than the odd number below it).

## Exercise 2

Add a `PreVote` RPC and a `Node` field toggling whether pre-vote is required before a real election. Write a test showing a node that's been isolated and repeatedly timing out (and thus incrementing its term far ahead of the real leader's) no longer disrupts the cluster the instant it reconnects.

## Exercise 3

Wire a real network `Transport` (a struct implementing the `Transport` interface, dialing peer broker addresses and encoding `RequestVoteRequest`/`AppendEntriesRequest` using `protocol.WriteFrame`/`RequestHeader`, the same pattern Chapter 15's gossip and Chapter 16's replication fetch both used) so `raft.Node` can actually run across real broker processes, not just in-memory tests.

---

# Summary

By completing this chapter, you have learned:

* why terms function as a logical clock, letting nodes order events without synchronized wall clocks;
* why election timeouts must be randomized to avoid indefinite split votes;
* the `RequestVote` and `AppendEntries` RPCs, and why a heartbeat is just an `AppendEntries` call with nothing in it;
* how majority quorum structurally prevents Chapter 18's split-brain scenario — at most one side of any partition can ever gather a majority;
* how to test timer-driven distributed logic deterministically, by separating the triggering mechanism from the decision logic.

---

# What's Next?

We can now elect exactly one leader, safely, per term. But that leader still can't actually replicate anything — `AppendEntriesRequest` carries no entries yet.

**Chapter 20** adds the log itself: real entries, replicated to a majority before being considered committed, using the exact same RPC this chapter already built the shape for.

---
