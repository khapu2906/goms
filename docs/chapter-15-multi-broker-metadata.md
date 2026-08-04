# Chapter 15 — Multi-Broker Metadata

> *"A cluster isn't several brokers. It's several brokers that agree on the same story."*

---

# Goal

Every chapter so far has assumed exactly one broker process. This chapter breaks that assumption and starts **Phase 5 — Cluster**: running several broker processes that know about each other, and giving a client a way to discover **which broker actually owns a given topic**, since data now might not live on the broker the client happens to connect to first.

```text
Broker 1 (id=1)  ◀── gossip ──▶  Broker 2 (id=2)  ◀── gossip ──▶  Broker 3 (id=3)
      │                                                                  │
   owns "orders"                                                  owns "payments"

Client connects to Broker 3, asks for "orders":
  Broker 3: "I don't have that — ask Broker 1 at host:port"
```

We are **not** implementing replication yet (Chapter 16) or real leader election (Chapter 19). This chapter's entire job is: brokers discovering each other, and a client being able to find the right broker for a topic. Everything here uses a deliberately simple **gossip** protocol, which we'll be explicit about replacing later.

---

# Learning Objectives

By the end of this chapter, you will understand:

* Why a multi-broker system needs a shared notion of "who owns what," and why that can't just live in one broker's memory
* Anti-entropy gossip: propagating state between nodes by periodically exchanging and merging what each one knows
* Why our gossip approach is a simplification, and how it differs from what real Kafka actually does (spoiler: real Kafka doesn't gossip)
* Reusing the exact same request/dispatch machinery (Chapters 3, 10, 11) for broker-to-broker traffic, not just client traffic

---

# Why Metadata Has to Be Shared

Once there's more than one broker, "where is topic X?" stops being a question any single broker can always answer from local state — a client might connect to a broker that's never even heard of that topic. Every broker needs *some* view of cluster-wide topic ownership, kept reasonably in sync with the others.

We track two things, cluster-wide:

* **Which brokers exist, and are they currently reachable?** (membership)
* **Which broker is responsible for each topic?** (ownership)

---

# Gossip: Propagating State Without a Single Source of Truth (Yet)

A **gossip** protocol works by having every node periodically pick another node, exchange what each one currently believes, and merge the two views. Over several rounds, information originating anywhere in the cluster eventually reaches everywhere — even without every node talking to every other node directly.

```text
Round 1: Broker 1 gossips with Broker 2
           Broker 1 learns nothing new. Broker 2 learns about Broker 1's topics.

Round 2: Broker 2 gossips with Broker 3
           Broker 3 now learns about Broker 1's topics too — transitively,
           without ever talking to Broker 1 directly.
```

This is deliberately the *simple*, eventually-consistent end of the distributed-coordination spectrum — no leader, no voting, no strict ordering guarantees. It's a reasonable choice **only** because, for now, ownership facts never conflict (a topic is created exactly once, on exactly one broker, and never moves) — merging two views of "who owns what" is always just a safe union, never a conflict to resolve. That assumption breaks the moment ownership can *change* (a leader failing over to a different broker, Chapter 18) — which is exactly why Chapter 19 replaces this mechanism with Raft, where conflicting claims need to be resolved by consensus, not merged optimistically.

---

# Part 2 — Implementation

## Step 1 — Cluster Membership and Topic Ownership

```text
internal/cluster/cluster.go
```

```go
package cluster

import (
	"sync"
	"time"
)

type BrokerInfo struct {
	ID   int32
	Addr string
}

type peerState struct {
	info     BrokerInfo
	lastSeen time.Time
}

type Cluster struct {
	selfID int32

	mu           sync.RWMutex
	peers        map[int32]*peerState
	topicLeaders map[string]int32
}

func New(self BrokerInfo, seeds []BrokerInfo) *Cluster {
	c := &Cluster{
		selfID:       self.ID,
		peers:        make(map[int32]*peerState),
		topicLeaders: make(map[string]int32),
	}

	c.peers[self.ID] = &peerState{info: self, lastSeen: time.Now()}

	for _, seed := range seeds {
		if seed.ID == self.ID {
			continue
		}
		c.peers[seed.ID] = &peerState{info: seed} // not yet confirmed alive
	}

	return c
}

func (c *Cluster) RegisterTopic(topic string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.topicLeaders[topic] = c.selfID
}

func (c *Cluster) LeaderFor(topic string) (BrokerInfo, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	id, ok := c.topicLeaders[topic]
	if !ok {
		return BrokerInfo{}, false
	}

	peer, ok := c.peers[id]
	if !ok {
		return BrokerInfo{}, false
	}

	return peer.info, true
}

func (c *Cluster) Peers() []BrokerInfo {
	c.mu.RLock()
	defer c.mu.RUnlock()

	infos := make([]BrokerInfo, 0, len(c.peers))
	for _, p := range c.peers {
		infos = append(infos, p.info)
	}
	return infos
}

func (c *Cluster) TopicLeaders() map[string]int32 {
	c.mu.RLock()
	defer c.mu.RUnlock()

	out := make(map[string]int32, len(c.topicLeaders))
	for k, v := range c.topicLeaders {
		out[k] = v
	}
	return out
}

// Merge folds in another broker's view: any peer or topic ownership we
// don't already know about gets added. We never overwrite an existing
// entry — safe only because, in this chapter, ownership never changes.
func (c *Cluster) Merge(peers []BrokerInfo, topicLeaders map[string]int32) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, p := range peers {
		if _, exists := c.peers[p.ID]; !exists {
			c.peers[p.ID] = &peerState{info: p}
		}
	}

	for topic, leader := range topicLeaders {
		if _, exists := c.topicLeaders[topic]; !exists {
			c.topicLeaders[topic] = leader
		}
	}
}

func (c *Cluster) MarkAlive(id int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if p, ok := c.peers[id]; ok {
		p.lastSeen = time.Now()
	}
}
```

## Step 2 — Gossip Over the Wire

Broker-to-broker traffic reuses **the exact same framing and dispatcher machinery** client traffic uses (Chapters 1, 3) — a broker's listener doesn't distinguish "client connection" from "peer connection" at the transport level, only by which API key comes in.

```go
// internal/protocol/apikeys.go — additions
// APIKeyHello has no real-Kafka equivalent — Kafka's actual inter-broker
// metadata propagation goes through a controller, not gossip (see this
// chapter's deep dive). This key is ours alone.
APIKeyHello   int16 = 200
APIKeyMetadata int16 = 3 // matches real Kafka
```

```text
internal/broker/gossip.go
```

```go
package broker

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"net"
	"time"

	"github.com/khapu2906/goms/internal/cluster"
	"github.com/khapu2906/goms/internal/protocol"
)

func HelloHandler(cl *cluster.Cluster) Handler {
	return func(body []byte) ([]byte, error) {
		peers, topicLeaders, err := decodeGossip(body)
		if err != nil {
			return nil, fmt.Errorf("broker: hello: %w", err)
		}

		cl.Merge(peers, topicLeaders)

		return encodeGossip(cl.Peers(), cl.TopicLeaders()), nil
	}
}

func RunGossipLoop(cl *cluster.Cluster, interval time.Duration, done <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			gossipOnce(cl)
		case <-done:
			return
		}
	}
}

func gossipOnce(cl *cluster.Cluster) {
	for _, peer := range cl.Peers() {
		go func(peer cluster.BrokerInfo) {
			conn, err := net.DialTimeout("tcp", peer.Addr, 2*time.Second)
			if err != nil {
				return // unreachable this round — not fatal, retried next tick
			}
			defer conn.Close()

			req := protocol.RequestHeader{APIKey: protocol.APIKeyHello, CorrelationID: 1}
			var buf bytes.Buffer
			protocol.WriteRequestHeader(&buf, req)
			buf.Write(encodeGossip(cl.Peers(), cl.TopicLeaders()))

			if err := protocol.WriteFrame(conn, buf.Bytes()); err != nil {
				return
			}

			frame, err := protocol.ReadFrame(conn)
			if err != nil {
				return
			}

			r := bytes.NewReader(frame)
			protocol.ReadResponseHeader(r)

			respBody := make([]byte, r.Len())
			r.Read(respBody)

			peers, topicLeaders, err := decodeGossip(respBody)
			if err != nil {
				return
			}

			cl.Merge(peers, topicLeaders)
			cl.MarkAlive(peer.ID)
		}(peer)
	}
}

func encodeGossip(peers []cluster.BrokerInfo, topicLeaders map[string]int32) []byte {
	var buf bytes.Buffer

	binary.Write(&buf, binary.BigEndian, int32(len(peers)))
	for _, p := range peers {
		binary.Write(&buf, binary.BigEndian, p.ID)
		protocol.WriteString(&buf, p.Addr)
	}

	binary.Write(&buf, binary.BigEndian, int32(len(topicLeaders)))
	for topic, leaderID := range topicLeaders {
		protocol.WriteString(&buf, topic)
		binary.Write(&buf, binary.BigEndian, leaderID)
	}

	return buf.Bytes()
}

func decodeGossip(data []byte) ([]cluster.BrokerInfo, map[string]int32, error) {
	r := bytes.NewReader(data)

	var numPeers int32
	if err := binary.Read(r, binary.BigEndian, &numPeers); err != nil {
		return nil, nil, err
	}

	peers := make([]cluster.BrokerInfo, 0, numPeers)
	for i := int32(0); i < numPeers; i++ {
		var id int32
		binary.Read(r, binary.BigEndian, &id)
		addr, err := protocol.ReadString(r)
		if err != nil {
			return nil, nil, err
		}
		peers = append(peers, cluster.BrokerInfo{ID: id, Addr: addr})
	}

	var numTopics int32
	if err := binary.Read(r, binary.BigEndian, &numTopics); err != nil {
		return nil, nil, err
	}

	topicLeaders := make(map[string]int32, numTopics)
	for i := int32(0); i < numTopics; i++ {
		topic, err := protocol.ReadString(r)
		if err != nil {
			return nil, nil, err
		}
		var leaderID int32
		binary.Read(r, binary.BigEndian, &leaderID)
		topicLeaders[topic] = leaderID
	}

	return peers, topicLeaders, nil
}
```

## Step 3 — The Client-Facing Metadata API

```text
internal/broker/metadata.go
```

```go
package broker

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/khapu2906/goms/internal/cluster"
	"github.com/khapu2906/goms/internal/protocol"
)

func MetadataHandler(topics *TopicManager, cl *cluster.Cluster) Handler {
	return func(body []byte) ([]byte, error) {
		r := bytes.NewReader(body)

		topicName, err := protocol.ReadString(r)
		if err != nil {
			return nil, fmt.Errorf("broker: metadata: read topic: %w", err)
		}

		leader, ok := cl.LeaderFor(topicName)
		if !ok {
			return nil, fmt.Errorf("broker: metadata: unknown topic %q", topicName)
		}

		var numPartitions int32
		if topic, ok := topics.GetTopic(topicName); ok {
			numPartitions = int32(len(topic.Partitions))
		}

		var resp bytes.Buffer
		binary.Write(&resp, binary.BigEndian, leader.ID)
		protocol.WriteString(&resp, leader.Addr)
		binary.Write(&resp, binary.BigEndian, numPartitions)

		return resp.Bytes(), nil
	}
}
```

If `numPartitions` comes back `0`, the client knows this broker isn't the actual owner — it should connect to `leader.Addr` and either ask again there (to get the real partition count) or just proceed directly, since it now has the right address.

## Step 4 — Wire Up a Multi-Instance Broker

```text
cmd/broker/main.go — revised for multi-broker startup
```

```go
package main

import (
	"flag"
	"log"
	"strings"

	"github.com/khapu2906/goms/internal/broker"
	"github.com/khapu2906/goms/internal/cluster"
	"github.com/khapu2906/goms/internal/network"
	"github.com/khapu2906/goms/internal/protocol"
)

func main() {
	id := flag.Int("id", 1, "broker id")
	addr := flag.String("addr", ":9092", "this broker's listen address")
	peers := flag.String("peers", "", "comma-separated id=addr pairs of other brokers, e.g. 2=localhost:9093,3=localhost:9094")
	flag.Parse()

	self := cluster.BrokerInfo{ID: int32(*id), Addr: *addr}
	seeds := parsePeers(*peers)

	cl := cluster.New(self, seeds)

	topics := broker.NewTopicManager("./data")
	if _, err := topics.CreateTopic("orders", 4); err != nil {
		log.Fatal(err)
	}
	cl.RegisterTopic("orders")

	offsetStore, err := broker.NewOffsetStore(topics)
	if err != nil {
		log.Fatal(err)
	}

	dispatcher := broker.NewDispatcher()
	dispatcher.Register(protocol.APIKeyPing, broker.PingHandler)
	dispatcher.Register(protocol.APIKeyAPIVersions, broker.APIVersionsHandler)
	dispatcher.Register(protocol.APIKeyProduce, broker.ProduceHandler(topics))
	dispatcher.Register(protocol.APIKeyFetch, broker.FetchHandler(topics))
	dispatcher.Register(protocol.APIKeyOffsetCommit, broker.OffsetCommitHandler(offsetStore))
	dispatcher.Register(protocol.APIKeyOffsetFetch, broker.OffsetFetchHandler(offsetStore))
	dispatcher.Register(protocol.APIKeyHello, broker.HelloHandler(cl))
	dispatcher.Register(protocol.APIKeyMetadata, broker.MetadataHandler(topics, cl))

	done := make(chan struct{})
	go broker.RunGossipLoop(cl, 2*time.Second, done)

	log.Printf("Broker %d starting on %s", self.ID, self.Addr)
	if err := network.Listen(self.Addr, dispatcher.Dispatch); err != nil {
		log.Fatal(err)
	}
}

func parsePeers(s string) []cluster.BrokerInfo {
	if s == "" {
		return nil
	}

	var peers []cluster.BrokerInfo
	for _, pair := range strings.Split(s, ",") {
		var id int32
		var addr string
		fmt.Sscanf(pair, "%d=%s", &id, &addr)
		peers = append(peers, cluster.BrokerInfo{ID: id, Addr: addr})
	}
	return peers
}
```

---

# Testing Gossip Convergence

```text
internal/cluster/cluster_test.go
```

```go
package cluster

import "testing"

func TestMergeAddsUnknownPeersAndTopics(t *testing.T) {
	c := New(BrokerInfo{ID: 1, Addr: "localhost:9091"}, nil)

	c.Merge(
		[]BrokerInfo{{ID: 2, Addr: "localhost:9092"}},
		map[string]int32{"orders": 2},
	)

	if len(c.Peers()) != 2 {
		t.Fatalf("got %d peers, want 2", len(c.Peers()))
	}

	leader, ok := c.LeaderFor("orders")
	if !ok || leader.ID != 2 {
		t.Fatalf("LeaderFor(orders) = (%v, %v), want (broker 2, true)", leader, ok)
	}
}

func TestMergeIsTransitive(t *testing.T) {
	// Simulates the 3-broker gossip scenario from this chapter's intro:
	// broker 1 knows about "orders", broker 2 doesn't yet, broker 3 learns
	// about it purely by gossiping with broker 2 after broker 2 gossiped
	// with broker 1.
	b1 := New(BrokerInfo{ID: 1, Addr: "b1"}, nil)
	b1.RegisterTopic("orders")

	b2 := New(BrokerInfo{ID: 2, Addr: "b2"}, nil)
	b2.Merge(b1.Peers(), b1.TopicLeaders()) // round 1: b2 gossips with b1

	b3 := New(BrokerInfo{ID: 3, Addr: "b3"}, nil)
	b3.Merge(b2.Peers(), b2.TopicLeaders()) // round 2: b3 gossips with b2, not b1

	leader, ok := b3.LeaderFor("orders")
	if !ok || leader.ID != 1 {
		t.Fatalf("b3 should know broker 1 owns orders transitively, got (%v, %v)", leader, ok)
	}
}
```

`TestMergeIsTransitive` is the test that actually demonstrates gossip doing its job: broker 3 never talks to broker 1 directly, yet ends up with correct information about it.

---

# Running It

```bash
go test ./internal/cluster/...
```

```text
ok  	github.com/khapu2906/goms/internal/cluster	0.009s
```

```bash
go run ./cmd/broker -id=1 -addr=:9092 -peers=2=localhost:9093
go run ./cmd/broker -id=2 -addr=:9093 -peers=1=localhost:9092
```

Within a couple of gossip intervals, both brokers converge on the same view of the cluster.

---

# Deep Dive — This Isn't What Real Kafka Does

Being upfront about this: **real Kafka does not use gossip.** Historically, metadata lived in ZooKeeper, with a single elected **controller** broker responsible for writing changes and pushing them out to every other broker. Modern Kafka (KRaft mode) replaces ZooKeeper with a Raft-replicated metadata log, but the *shape* is the same: one authoritative log of cluster state, agreed on by consensus, not merged optimistically between peers.

We used gossip in this chapter because it's dramatically simpler to implement correctly *before* we have Raft (Chapter 19) — and because, for facts that are only ever added and never contested (a topic's original owner), gossip's "merge is always safe" property happens to be enough. It stops being enough the moment ownership needs to *change* — a leader failing over (Chapter 18) is exactly a contested fact: two brokers could each believe *they're* the new leader. **Chapter 21 replaces this entire gossip mechanism with a Raft-backed controller**, once we have real consensus to resolve exactly that kind of conflict.

---

# Exercises

## Exercise 1

`gossipOnce` fires a goroutine per peer every tick with no bound — for a cluster with hundreds of brokers, that's hundreds of concurrent outbound connections every interval. Add a worker-pool limit (a buffered channel used as a semaphore) capping concurrent gossip attempts.

## Exercise 2

Right now a peer that's been unreachable forever is still gossiped about forever (it's just marked not-recently-alive, never removed). Design (comments are fine, no need to implement) a suspicion/removal protocol — how many missed rounds before a peer should be dropped from `Peers()` entirely, and what happens if it comes back after being dropped?

## Exercise 3

`MetadataHandler` returns an error for a completely unknown topic. Real clients expect a **redirect**, not an error, even for topics that exist but aren't owned locally — confirm this chapter's implementation already does that correctly (it does — trace through why), then write a test proving a client asking the "wrong" broker gets back the "right" broker's address rather than a failure.

---

# Summary

By completing this chapter, you have learned:

* why multi-broker metadata can't live in any single broker's local memory;
* how anti-entropy gossip propagates state transitively, and why "merge is always safe" is a property of *this specific* data, not gossip in general;
* how to reuse existing request/dispatch machinery for inter-broker traffic, not just client-facing APIs;
* why real Kafka uses a controller instead of gossip, and specifically which future chapter (21) replaces this one's mechanism and why (Chapter 19's Raft, once contested facts like leadership need to be resolved).

---

# What's Next?

Brokers now know about each other and can direct clients to the right owner for a topic — but a topic still only exists on **one** broker. If that broker goes down, its data is unavailable until it comes back.

**Chapter 16** starts fixing that: replicating a partition's data from its leader to follower brokers.

---
