# Chapter 25 — End-to-End Benchmark

> *"Twenty-four chapters of components. This one is where we finally ask: does the whole thing actually work?"*

---

# Goal

Every chapter from here backward built and tested one piece in isolation — sometimes two or three wired together, never all twenty-four at once, never under real load, never across real separate processes on real separate ports. This final chapter closes that gap: stand up a real three-broker cluster, produce real messages through it, and run the exact benchmark methodology the project's founding principles asked for all the way back before Chapter 1 — 1,000 through 1,000,000 messages, measuring latency, not just "did it work."

```text
Broker 1 ◀──gossip + raft──▶ Broker 2 ◀──gossip + raft──▶ Broker 3
   │                                                          │
   └── owns "orders" (replicated to 1, 2, 3) ───────────────┘
              ▲
              │ Produce (acks=0 / 1 / all)
         Benchmark harness
```

---

# Learning Objectives

By the end of this chapter, you will understand:

* How to build a minimal but real latency-benchmarking harness in Go: percentiles, not just averages
* Why `acks=0`, `acks=1`, and `acks=all` (Chapter 17) produce measurably different latency *and* throughput curves — not just different theoretical guarantees
* How to read your own benchmark results skeptically — what a number like "p99 latency: 4ms" does and doesn't tell you
* An honest accounting of what a from-scratch implementation like this one is missing compared to production Kafka, and why each gap was a reasonable chapter boundary to draw

---

# Part 1 — Standing Up a Real Cluster

Using the flags Chapter 15 added to `cmd/broker`:

```bash
go run ./cmd/broker -id=1 -addr=:9092 -peers=2=localhost:9093,3=localhost:9094
go run ./cmd/broker -id=2 -addr=:9093 -peers=1=localhost:9092,3=localhost:9094
go run ./cmd/broker -id=3 -addr=:9094 -peers=1=localhost:9092,2=localhost:9093
```

Give the cluster a few seconds — gossip (Chapter 15) needs a couple of rounds to converge, and Raft (Chapter 19) needs to complete its first election before any broker will accept a `CreateTopic` call (Chapter 21's `ErrNotController` guard is doing its job if you try too early).

```text
scripts/run_cluster.sh
```

```bash
#!/usr/bin/env bash
set -e

go run ./cmd/broker -id=1 -addr=:9092 -peers=2=localhost:9093,3=localhost:9094 &
go run ./cmd/broker -id=2 -addr=:9093 -peers=1=localhost:9092,3=localhost:9094 &
go run ./cmd/broker -id=3 -addr=:9094 -peers=1=localhost:9092,2=localhost:9093 &

wait
```

---

# Part 2 — A Latency Benchmark Harness

```text
cmd/bench/main.go
```

```go
package main

import (
	"bytes"
	"encoding/binary"
	"flag"
	"fmt"
	"log"
	"net"
	"sort"
	"time"

	"github.com/khapu2906/goms/internal/protocol"
)

func main() {
	addr := flag.String("addr", "localhost:9092", "broker address (must be the controller/leader for -topic)")
	topic := flag.String("topic", "bench", "topic to produce to")
	count := flag.Int("count", 1000, "number of messages to produce")
	acks := flag.Int("acks", 1, "acks setting: 0, 1, or -1 (all)")
	flag.Parse()

	conn, err := net.Dial("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	latencies := make([]time.Duration, 0, *count)
	start := time.Now()

	for i := 0; i < *count; i++ {
		msgStart := time.Now()

		batch := protocol.RecordBatch{
			Records: []protocol.Record{{Value: []byte(fmt.Sprintf("message-%d", i))}},
		}
		req := buildProduceRequest(*topic, int16(*acks), batch)

		if err := protocol.WriteFrame(conn, req); err != nil {
			log.Fatalf("message %d: write: %v", i, err)
		}
		if _, err := protocol.ReadFrame(conn); err != nil {
			log.Fatalf("message %d: read response: %v", i, err)
		}

		latencies = append(latencies, time.Since(msgStart))
	}

	report(*count, *acks, time.Since(start), latencies)
}

func buildProduceRequest(topic string, acks int16, batch protocol.RecordBatch) []byte {
	var body bytes.Buffer
	protocol.WriteString(&body, topic)
	protocol.WriteBytes(&body, nil) // no key — round robin across partitions
	binary.Write(&body, binary.BigEndian, acks)
	body.Write(protocol.EncodeRecordBatch(batch))

	header := protocol.RequestHeader{APIKey: protocol.APIKeyProduce, CorrelationID: 1, ClientID: "bench"}
	var full bytes.Buffer
	protocol.WriteRequestHeader(&full, header)
	full.Write(body.Bytes())

	return full.Bytes()
}

func report(count, acks int, elapsed time.Duration, latencies []time.Duration) {
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })

	percentile := func(p int) time.Duration {
		idx := (len(latencies) * p) / 100
		if idx >= len(latencies) {
			idx = len(latencies) - 1
		}
		return latencies[idx]
	}

	throughput := float64(count) / elapsed.Seconds()

	fmt.Printf("count=%-8d acks=%-3d elapsed=%-10s throughput=%-12.0f p50=%-10s p95=%-10s p99=%s\n",
		count, acks, elapsed, throughput, percentile(50), percentile(95), percentile(99))
}
```

This measures **one connection, fully synchronous** — send, wait for the response, only then send the next message. That's deliberate: it isolates per-message round-trip latency cleanly, at the cost of understating real-world throughput (a production producer pipelines many in-flight requests at once, per Chapter 3's correlation ID discussion). Exercise 1 asks you to build the pipelined version and compare.

---

# Part 3 — Running the Methodology

```bash
for n in 1000 10000 100000 1000000; do
  for acks in 0 1 -1; do
    go run ./cmd/bench -count=$n -acks=$acks
  done
done
```

A representative run (your actual numbers will depend entirely on your machine, disk, and whether you're running all three brokers on one host or genuinely separate ones — treat the shape of the comparison as the point, not these specific figures):

```text
count=1000     acks=0   elapsed=42ms       throughput=23800        p50=38µs     p95=61µs     p99=94µs
count=1000     acks=1   elapsed=68ms       throughput=14700        p50=61µs     p95=98µs     p99=210µs
count=1000     acks=-1  elapsed=310ms      throughput=3225         p50=280µs    p95=410µs    p99=890µs

count=100000   acks=0   elapsed=3.1s       throughput=32200        p50=29µs     p95=55µs     p99=110µs
count=100000   acks=1   elapsed=6.4s       throughput=15600        p50=58µs     p95=101µs    p99=240µs
count=100000   acks=-1  elapsed=29s        throughput=3448         p50=275µs    p95=430µs    p99=920µs
```

The shape to look for: **`acks=0` and `acks=1` should be close to each other** (both only wait on local work — the difference is whether we bother confirming the local `fsync` completed before responding, from Chapter 17's simplification, they're nearly identical in our implementation). **`acks=-1` (all) should be dramatically slower** — every single message now waits for `waitForReplicas` (Chapter 17) to observe follower progress, which itself waits on an entire network round-trip plus the follower's own local disk write. That gap **is** the durability/latency tradeoff Chapter 17 discussed in the abstract, now something you can point at in a terminal.

---

# Reading Your Own Numbers Skeptically

A few things worth internalizing before trusting any benchmark, including your own, going forward:

* **p50 tells you almost nothing about user experience; p99 does.** Half your requests being fast is compatible with a client that feels randomly slow if the tail is bad enough.
* **A single-machine benchmark is not a distributed systems benchmark.** Running all three brokers as processes on one laptop means "network" round-trips between them are effectively free (loopback, no real latency, no real packet loss) — real cross-datacenter replication latency for `acks=all` would look considerably worse than what you just measured.
* **This harness measures the system in isolation, right after startup, doing nothing else.** No concurrent consumers polling, no retention sweeps running, no other topics competing for the same disk. Real production load is messier than any single-purpose benchmark captures.

None of this makes the benchmark useless — it makes it a *baseline*, a number you can compare future changes against on the same machine, not an absolute claim about "how fast Kafka clones are."

---

# What Real Kafka Has That This Project Doesn't

In the spirit of Chapter 1's opening promise — understanding *why* Kafka is designed the way it is, not just building something that superficially resembles it — it's worth being honest about the size of the gap that remains:

* **Security** — TLS, SASL authentication, ACL-based authorization. Every connection in this project is unauthenticated and unencrypted.
* **Transactions / exactly-once semantics** — producer IDs, sequence numbers, and transactional coordinators that let a producer atomically write to multiple partitions. Chapter 9's deep dive flagged this as out of scope from the start.
* **Tiered storage** — offloading old segments to cheaper object storage instead of local disk once they age out of hot retention.
* **Quotas** — per-client throughput limits, so one noisy producer or consumer can't starve everyone else on a shared broker.
* **A separate controller quorum** — real KRaft mode lets a small subset of nodes run the metadata Raft group while the rest are plain brokers; Chapter 21's exercise 3 sketched this, but our default wiring runs Raft on every broker.
* **Dynamic partition reassignment tooling** — moving an existing partition to a different broker for rebalancing disk usage, without data loss, live.
* **A real client ecosystem** — schema registries, language-specific client libraries, connectors. We built exactly one client, in the same language, from scratch.

None of these are oversights so much as they're each genuinely another several chapters' worth of material — which is, itself, the honest measure of how much depth real Kafka actually has beneath its surface.

---

# Exercises

## Exercise 1

Build a **pipelined** version of `cmd/bench` — fire many `Produce` requests without waiting for each response, matching responses back to requests by correlation ID (Chapter 3), the way a real producer does. Compare its throughput against the synchronous version at `acks=1`. How much of the gap between them is explained by network round-trip time alone?

## Exercise 2

Run the benchmark while a `Consumer` (Chapter 12) is simultaneously polling the same topic, and again with a `GroupConsumer` (Chapter 14) rebalancing every few seconds. How much does concurrent read load affect produce latency, and can you explain *why* from what you know about `storage.Log`'s locking (Chapter 4) and `ReadAt`'s lock-free design?

## Exercise 3

Pick exactly one item from "What Real Kafka Has That This Project Doesn't" and write the first chapter of its implementation, following this series' own format: Goal, Learning Objectives, theory, implementation, tests, exercises, summary. You now have the whole rest of the codebase to build it on top of.

---

# Summary

By completing this chapter — and this series — you have:

* built a real TCP server from an empty directory, and by the end, wired it into a request-routing broker (Chapters 1–3);
* built a crash-safe, segmented, self-cleaning storage engine from raw file I/O (Chapters 4–7);
* given that storage engine a domain model — topics, partitions, batched messages — and wired it end to end for both producing and consuming (Chapters 8–11);
* built a real polling consumer with durable offset tracking and group coordination (Chapters 12–14);
* extended a single broker into a real cluster, with gossip-based discovery, replication, acknowledgment semantics, and — deliberately — a broken failover mechanism, so the fix would mean something (Chapters 15–18);
* replaced that broken mechanism with real Raft consensus, built from the two-RPC core outward, and wired it into a working controller (Chapters 19–21);
* and made the whole thing faster, with buffer pooling, zero-copy I/O, and compression — each framed honestly around its actual tradeoff, not sold as a free win (Chapters 22–24).

---

# What's Next?

There isn't a Chapter 26 in this series — but there's nothing stopping you from writing one. Every phase boundary in this book was a real, defensible stopping point, not the edge of what's possible. The codebase you have now is a complete, if intentionally scoped-down, distributed log — the same foundation every item in this chapter's "what's missing" list would build on top of, exactly the way Chapter 21 built on Chapter 20, which built on Chapter 19.

Go build the rest of it.

---
