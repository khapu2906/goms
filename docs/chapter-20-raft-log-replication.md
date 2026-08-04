# Chapter 20 — Raft Log Replication

> *"Electing a leader was the easy 20%. Making sure it can never lose a committed entry is the other 80%."*

---

# Goal

Chapter 19 gave us a `Node` that can win an election safely. Its `AppendEntriesRequest` has carried no actual entries so far — every heartbeat has been empty. This chapter fills that in: leaders can `Propose` real commands, replicate them to followers, and mark them **committed** only once a majority durably has them — using the same RPC, extended, not a new one.

```text
Leader.Propose(cmd) → appended to leader's log at index N
         │
         ▼
AppendEntries{PrevLogIndex, PrevLogTerm, Entries: [cmd], LeaderCommit}
         │
   sent to every follower
         │
majority (incl. leader) has index N  →  commitIndex advances to N  →  applyFunc(cmd)
```

---

# Learning Objectives

By the end of this chapter, you will understand:

* The **log matching property**: how `PrevLogIndex`/`PrevLogTerm` let a follower detect and reject an inconsistent append, before it corrupts its own log
* `nextIndex` and `matchIndex`: how a leader tracks and repairs each follower's replication progress independently
* Why a leader may only ever *directly* commit an entry from its **own current term** — and why that one rule is the single most commonly-missed correctness detail in from-scratch Raft implementations
* How committed entries get **applied**, in order, exactly once, via a leader-driven `applyFunc`

---

# The Log Matching Property

Every `AppendEntries` call includes `PrevLogIndex` and `PrevLogTerm` — "here's the index and term of the entry that should come immediately before what I'm sending you." A follower checks this before accepting anything:

```text
Leader's log:    [1:termA] [2:termA] [3:termB] [4:termB]  ← sending entry 4, PrevLogIndex=3, PrevLogTerm=termB
Follower's log:  [1:termA] [2:termA] [3:termB]

Follower checks: "do I have an entry at index 3 with term termB?" → yes → accept entry 4.
```

If the follower's log **diverges** — say it has a different, stale entry at index 3 — this check fails, the follower rejects the append, and the leader responds by trying an *earlier* index (`nextIndex[follower]--`) and retrying. This is how Raft repairs a follower whose log has fallen out of sync, without any special-case "resync" logic: it's the exact same `AppendEntries` path, just walking backward until it finds a point both logs agree on, then overwriting everything after that point on the follower's side.

---

# Part 2 — Implementation

## Step 1 — A Real Log and Leader-Side Tracking State

```go
// internal/raft/node.go — additions

type LogEntry struct {
	Term    int32
	Command []byte
}

type Node struct {
	// ... fields from Chapter 19 ...

	log         []LogEntry // 1-based: log[i] is index i+1
	commitIndex int64
	lastApplied int64

	nextIndex  map[int32]int64 // leader-only, reset every time this node becomes leader
	matchIndex map[int32]int64

	applyFunc func(command []byte)
}

func (n *Node) lastLogIndexLocked() int64 { return int64(len(n.log)) }

func (n *Node) termAtLocked(index int64) int32 {
	if index <= 0 || index > int64(len(n.log)) {
		return 0
	}
	return n.log[index-1].Term
}
```

`becomeLeaderLocked` (Chapter 19) now initializes replication tracking for every peer:

```go
func (n *Node) becomeLeaderLocked() {
	n.state = Leader
	n.nextIndex = make(map[int32]int64)
	n.matchIndex = make(map[int32]int64)

	last := n.lastLogIndexLocked()
	for _, p := range n.peers {
		n.nextIndex[p] = last + 1
		n.matchIndex[p] = 0
	}
}
```

## Step 2 — Propose

```go
var ErrNotLeader = errors.New("raft: not the leader")

func (n *Node) Propose(command []byte) (index int64, term int32, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.state != Leader {
		return 0, 0, ErrNotLeader
	}

	n.log = append(n.log, LogEntry{Term: n.currentTerm, Command: command})
	n.lastLogIndex = n.lastLogIndexLocked()
	n.lastLogTerm = n.currentTerm

	return n.lastLogIndex, n.currentTerm, nil
}
```

Note `n.lastLogIndex`/`n.lastLogTerm` — the two fields Chapter 19 introduced for `RequestVote` but which never changed, since no log existed yet. They're finally load-bearing.

## Step 3 — Extend AppendEntries With Real Entries

```go
// internal/raft/rpc.go — revised

type AppendEntriesRequest struct {
	Term         int32
	LeaderID     int32
	PrevLogIndex int64
	PrevLogTerm  int32
	Entries      []LogEntry
	LeaderCommit int64
}
```

## Step 4 — Follower Side: Consistency Check, Append, Commit

```go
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

	if req.PrevLogIndex > 0 {
		if req.PrevLogIndex > n.lastLogIndexLocked() || n.termAtLocked(req.PrevLogIndex) != req.PrevLogTerm {
			return AppendEntriesResponse{Term: n.currentTerm, Success: false}
		}
	}

	for i, entry := range req.Entries {
		index := req.PrevLogIndex + int64(i) + 1

		if index <= n.lastLogIndexLocked() {
			if n.termAtLocked(index) != entry.Term {
				n.log = n.log[:index-1] // conflict: discard this entry and everything after it
				n.log = append(n.log, entry)
			}
			continue // identical entry already present — nothing to do
		}

		n.log = append(n.log, entry)
	}

	n.lastLogIndex = n.lastLogIndexLocked()
	if len(n.log) > 0 {
		n.lastLogTerm = n.log[len(n.log)-1].Term
	}

	if req.LeaderCommit > n.commitIndex {
		newCommit := req.LeaderCommit
		if last := n.lastLogIndexLocked(); newCommit > last {
			newCommit = last
		}
		n.commitIndex = newCommit
		n.applyCommittedLocked()
	}

	return AppendEntriesResponse{Term: n.currentTerm, Success: true}
}

func (n *Node) applyCommittedLocked() {
	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		entry := n.log[n.lastApplied-1]
		if n.applyFunc != nil {
			n.applyFunc(entry.Command)
		}
	}
}
```

`applyFunc` is called **synchronously**, in strictly increasing index order — this matters. Chapter 21 wires this to real metadata changes ("broker 2 is now the leader of `orders`"), and those have to be applied in exactly the order they were committed, never out of order and never more than once per entry.

## Step 5 — Leader Side: Replicate and Advance Commit

```go
func (n *Node) replicateTo(peerID int32) {
	n.mu.Lock()
	if n.state != Leader {
		n.mu.Unlock()
		return
	}

	term := n.currentTerm
	next := n.nextIndex[peerID]
	prevLogIndex := next - 1
	prevLogTerm := n.termAtLocked(prevLogIndex)
	entries := append([]LogEntry{}, n.log[prevLogIndex:]...)
	leaderCommit := n.commitIndex
	n.mu.Unlock()

	resp, err := n.transport.AppendEntries(peerID, AppendEntriesRequest{
		Term: term, LeaderID: n.id,
		PrevLogIndex: prevLogIndex, PrevLogTerm: prevLogTerm,
		Entries: entries, LeaderCommit: leaderCommit,
	})
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if resp.Term > n.currentTerm {
		n.becomeFollowerLocked(resp.Term)
		return
	}
	if n.state != Leader || n.currentTerm != term {
		return
	}

	if resp.Success {
		n.matchIndex[peerID] = prevLogIndex + int64(len(entries))
		n.nextIndex[peerID] = n.matchIndex[peerID] + 1
		n.advanceCommitIndexLocked()
		return
	}

	if n.nextIndex[peerID] > 1 {
		n.nextIndex[peerID]-- // back off one entry and retry on the next heartbeat tick
	}
}
```

`runLeaderHeartbeats` (Chapter 19) calls `n.replicateTo(peerID)` for every peer on every tick, instead of always sending an empty heartbeat — a follower that's fully caught up just gets `Entries: nil`, which is exactly what a heartbeat already was.

## Step 6 — The Rule Everyone Gets Wrong: Commit Only Your Own Term's Entries

```go
func (n *Node) advanceCommitIndexLocked() {
	for N := n.lastLogIndexLocked(); N > n.commitIndex; N-- {
		if n.termAtLocked(N) != n.currentTerm {
			continue // never directly commit an entry from an earlier term
		}

		count := 1 // the leader itself
		for _, peerID := range n.peers {
			if n.matchIndex[peerID] >= N {
				count++
			}
		}

		majority := (len(n.peers)+1)/2 + 1
		if count >= majority {
			n.commitIndex = N
			n.applyCommittedLocked()
			return
		}
	}
}
```

The `n.termAtLocked(N) != n.currentTerm { continue }` line looks like it should be unnecessary — "if a majority has replicated index N, why does the *term* of that specific entry matter?" This is the single most notorious subtlety in the entire Raft paper (it's Figure 8, if you go looking): an entry from a **previous** term can end up replicated to a majority, and then get **silently overwritten and lost** by a *different*, later-elected leader, even after appearing "safely committed" — unless a leader only ever commits based on a majority replicating an entry **from its own current term**. Once that happens, every earlier entry commits too, transitively, as a side effect — but the direct commit decision is never made on an old-term entry's count alone.

We're not going to reproduce the exact multi-leader failure sequence here (Exercise 3 asks you to); the honest, useful version of this section is: **this one `if` statement is load-bearing for correctness in a way that's easy to convince yourself is unnecessary, and isn't.**

---

# Testing Replication and Commitment

```text
internal/raft/replication_test.go
```

```go
package raft

import "testing"

func TestProposeReplicatesAndCommitsWithMajority(t *testing.T) {
	n1, n2, n3 := newThreeNodeCluster()

	n1.startElection()
	if n1.State() != Leader {
		t.Fatalf("setup: node 1 should have won the election")
	}

	var applied [][]byte
	n1.applyFunc = func(cmd []byte) { applied = append(applied, cmd) }

	index, term, err := n1.Propose([]byte("set-leader:orders:2"))
	if err != nil {
		t.Fatalf("Propose() error = %v", err)
	}
	if index != 1 {
		t.Fatalf("got index %d, want 1", index)
	}

	// Drive replication manually — same "call the logic directly, don't
	// wait for timers" testing style as Chapter 19.
	n1.replicateTo(2)
	n1.replicateTo(3)

	if n1.commitIndex != index {
		t.Fatalf("commitIndex = %d, want %d (should have committed with 3/3 replicas)", n1.commitIndex, index)
	}
	if len(applied) != 1 || string(applied[0]) != "set-leader:orders:2" {
		t.Fatalf("applyFunc was not called with the committed command: %v", applied)
	}

	if n2.termAtLocked(index) != term || n3.termAtLocked(index) != term {
		t.Fatal("followers did not replicate the entry at the expected term")
	}
}

func TestFollowerRejectsAppendEntriesOnLogMismatch(t *testing.T) {
	n1, n2, _ := newThreeNodeCluster()

	// Give node 2 a conflicting entry at index 1 that the leader doesn't
	// know about — simulating a follower that fell behind and diverged.
	n2.log = []LogEntry{{Term: 1, Command: []byte("stale")}}

	n1.startElection() // node 1 becomes leader of term 2 (n2's stale entry is from term 1)
	n1.Propose([]byte("real-command"))

	resp := n2.HandleAppendEntries(AppendEntriesRequest{
		Term: n1.CurrentTerm(), LeaderID: 1,
		PrevLogIndex: 1, PrevLogTerm: n1.CurrentTerm(), // leader believes index 1 is from its own term — it isn't, on node 2
		Entries:      []LogEntry{{Term: n1.CurrentTerm(), Command: []byte("real-command")}},
		LeaderCommit: 0,
	})

	if resp.Success {
		t.Fatal("expected the mismatched PrevLogTerm to be rejected")
	}
}
```

`TestProposeReplicatesAndCommitsWithMajority` exercises the whole path end to end: propose, replicate, commit, apply — using the deterministic "drive it manually" style established in Chapter 19, so the test has zero dependency on real timers.

---

# Running It

```bash
go test ./internal/raft/...
```

```text
ok  	github.com/khapu2906/goms/internal/raft	0.011s
```

---

# Exercises

## Exercise 1

`replicateTo`'s failure path decrements `nextIndex` by exactly one per failed attempt — for a follower that's badly behind, that's one round-trip per missing entry to catch up. Implement the Raft paper's optimization: have `AppendEntriesResponse` (on failure) include the conflicting term and the first index of that term in the follower's log, so the leader can skip back a whole term's worth of entries in one round-trip instead of one at a time.

## Exercise 2

`n.log` grows forever, in memory, for the lifetime of the process. Real Raft implementations periodically **snapshot** applied state and discard log entries before the snapshot point. Sketch (comments are fine) what a `Node.Snapshot()`/`Node.InstallSnapshot` pair would need to do, and why a leader might need to send a whole snapshot instead of `AppendEntries` to a follower that's fallen *extremely* far behind.

## Exercise 3

Construct the actual "Figure 8" scenario from the Raft paper as a test: a 5-node cluster where an old-term entry gets replicated to a majority under one leader, that leader fails before committing it, a different leader is elected and appends its own entry at the same index (overwriting the old one), and confirm — with `advanceCommitIndexLocked`'s term check *removed* — that the old, uncommitted-by-the-rules entry would incorrectly appear "committed" and then get silently lost. Then restore the check and confirm the test fails to reproduce the bug.

---

# Summary

By completing this chapter, you have learned:

* how `PrevLogIndex`/`PrevLogTerm` implement the log matching property, letting a follower detect divergence before accepting bad data;
* how `nextIndex` and `matchIndex` let a leader track and repair each follower's replication state independently, using the same RPC for both steady-state replication and catch-up;
* why a leader may only ever directly commit an entry from its own current term, and why skipping that check is a real, well-documented correctness bug, not a theoretical one;
* how committed entries are applied exactly once, in strict order, via a leader-driven callback.

---

# What's Next?

We now have a complete, general-purpose replicated log — but it isn't connected to anything in our broker yet. Chapter 18's naive, split-brain-prone failover logic is still what actually runs.

**Chapter 21** replaces it: wiring `raft.Node` into the cluster metadata layer, so leader elections and topic ownership changes flow through real consensus instead of `TryPromote`.

---
