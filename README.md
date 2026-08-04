## GoMS

> Kafka inspired distributed log built from scratch in Go

*(Vietnamese version: [README.md](README.md))*

**GoMS** is a handbook plus codebase for learning how Kafka is designed, by rebuilding it from scratch in Go — standard library only, no existing Kafka client. Each chapter in [`docs/`](docs/) explains **one real Kafka mechanism**, then builds it right inside [`goms/`](goms/), **build-along** style: a short bit of theory leads straight into code, so every chapter ends with something runnable.

The goal isn't "a mini Kafka that runs" — it's **understanding why Kafka is designed the way it is**.

**Progress:** 3 / 25 chapters (Phase 1 — Networking done, see the [Roadmap](#roadmap)).

---

# How to read this repo

1. Read `docs/chapter-XX-*.md` **in order** — each chapter builds on the previous one, you can't skip ahead.
2. The matching code lives in `goms/` (see [Project structure](#project-structure)). Once you've read a chapter's theory, open the code, run it, then do the *Exercises* at the end of that chapter.
3. The [Roadmap](#roadmap) table below is the single source of truth for which chapters are actually implemented vs. still just a design on paper.

# Quick start

Requires Go 1.24+.

```bash
cd goms

# run the broker (terminal 1)
go run ./cmd/broker

# run the test client (terminal 2)
go run ./cmd/client

# run the full test suite
go test ./...
```

---

# Philosophy

Five principles.

## 1. No frameworks

Standard library only.

```
net
os
io
bufio
sync
context
encoding/binary
hash/crc32
```

No gRPC.

No protobuf.

No networking libraries.

---

## 2. Everything is hand-written

For example

❌ don't use

```
kafka-go
sarama
segmentio
```

Write it ourselves instead

```
Producer

Consumer

Broker

Protocol

Storage

Replication
```

---

## 3. One step at a time

Every chapter must run at the end of it.

For example

Chapter 1

```
Producer
    │
 TCP
    │
Broker
```

runs.

---

## 4. Test-first

For example

```
append message

↓

restart broker

↓

message is still there
```

---

## 5. Benchmark

After every chapter.

For example

```
1,000 msgs

10,000 msgs

100,000 msgs

1,000,000 msgs
```

measure latency.

---

# Roadmap

The original roadmap proposed 35 chapters, split too finely and self-contradictory between two different breakdowns (see the history in `docs/`). We've condensed it down to **25 chapters**, merging related steps into a single chapter — matching how Chapter 1 was actually written in practice (TCP Server + TCP Client + Binary Framing in one chapter).

Every chapter pairs **one Kafka topic** with **one Go lesson**, and this is the **single source-of-truth roadmap** (no second, overlapping table).

---

## PHASE 1 — Networking (3 chapters)

| # | Chapter | Kafka Topic | Go Topic | Status |
| - | ------- | ------------ | --------- | ---------- |
| 1 | Birth of a Broker | TCP Server + TCP Client + Binary Framing | `net.Listener`, `net.Conn`, goroutines, `encoding/binary` | ✅ Done |
| 2 | Under the Hood | Kernel socket buffers, blocking I/O, tests & benchmarks for the protocol | Go scheduler (M:N), `testing.B`, `bufio` | ✅ Done |
| 3 | Request Dispatcher | Structured request header (API key, version, correlation ID) | `encoding/binary` structs, `switch` dispatch | ✅ Done |

After this phase:

```
Producer
   │
Broker (routes by API key)
   │
Response
```

runs.

---

## PHASE 2 — Storage (4 chapters)

| # | Chapter | Kafka Topic | Go Topic | Status |
| - | ------- | ------------ | --------- | ---------- |
| 4 | Append-Only Log | Append-only log writes | `os.File`, `Write`, `Sync` | ⬜ |
| 5 | Segments & Sparse Index | Splitting the log into segments, offset lookup index | `bufio.Writer`, binary search, slices | ⬜ |
| 6 | Crash Recovery | Recovering the log after the broker crashes mid-write | `hash/crc32`, WAL-style replay | ⬜ |
| 7 | Retention & Compaction | Deleting/merging old data by age or size | `time.Ticker`, background goroutine | ⬜ |

This is the most important phase — it's where principle #4 (`append → restart broker → message is still there`) actually becomes testable, since there's nothing to persist before Phase 2.

---

## PHASE 3 — Broker Domain (4 chapters)

| # | Chapter | Kafka Topic | Go Topic | Status |
| - | ------- | ------------ | --------- | ---------- |
| 8 | Topics & Partitions | Routing a message into a partition | `map`, hashing | ⬜ |
| 9 | Message Format & Batches | Encoding a record batch (many messages / 1 write) | `encoding/binary`, varint | ⬜ |
| 10 | Produce Pipeline | Wiring Dispatcher → Storage, returning an `ack` | wiring, error handling | ⬜ |
| 11 | Fetch Pipeline | Wiring Storage → Network, returning messages to a consumer | `io.Reader` chaining | ⬜ |

---

## PHASE 4 — Consumer (3 chapters)

| # | Chapter | Kafka Topic | Go Topic | Status |
| - | ------- | ------------ | --------- | ---------- |
| 12 | Offsets & Polling Loop | Consumer reading sequentially by offset | `context.Context` | ⬜ |
| 13 | Offset Commit | Persisting read position, resuming after a restart | persistence pattern | ⬜ |
| 14 | Consumer Groups & Rebalancing | Multiple consumers splitting up partitions | `sync.RWMutex` | ⬜ |

---

## PHASE 5 — Cluster (4 chapters)

| # | Chapter | Kafka Topic | Go Topic | Status |
| - | ------- | ------------ | --------- | ---------- |
| 15 | Multi-Broker Metadata | Brokers learning about each other, propagating metadata | heartbeat design | ⬜ |
| 16 | Replication (Leader/Follower) | Follower fetches from leader | channel pipeline | ⬜ |
| 17 | ISR & Acks | Quorum acknowledgment | `sync.RWMutex` | ⬜ |
| 18 | Leader Failover (naive) | Electing a new leader when the old one dies (no Raft yet) | `time.Ticker`, `select` | ⬜ |

---

## PHASE 6 — Raft Consensus (3 chapters)

| # | Chapter | Kafka Topic | Go Topic | Status |
| - | ------- | ------------ | --------- | ---------- |
| 19 | Raft Leader Election | Electing a leader via Raft instead of the naive election from Ch.18 | randomized timeouts, `select` | ⬜ |
| 20 | Raft Log Replication | Syncing the log via AppendEntries RPC | log matching | ⬜ |
| 21 | Wiring Raft into the Controller | Raft replaces the naive failover mechanism, integrated into the metadata layer | integration | ⬜ |

---

## PHASE 7 — Performance (3 chapters)

| # | Chapter | Kafka Topic | Go Topic | Status |
| - | ------- | ------------ | --------- | ---------- |
| 22 | Buffer Pooling & Zero-Copy | Reducing allocations on the hot path | `sync.Pool` | ⬜ |
| 23 | mmap & Vectored I/O | Reading/writing segments more efficiently | memory-mapped files, batched syscalls | ⬜ |
| 24 | Compression | Compressing record batches (gzip/snappy) | pluggable codec interface | ⬜ |

---

## Wrap-up (1 chapter)

| # | Chapter | Content | Status |
| - | ------- | -------- | ---------- |
| 25 | End-to-End Benchmark | Run a real 3-node cluster, benchmark per principle #5 (1k → 1M msgs, measure latency), wrap up the whole series | ⬜ |

---

**Total: 3 + 4 + 4 + 3 + 4 + 3 + 3 + 1 = 25 chapters.**

By the end, you won't just understand Kafka — you'll have a solid grip on the important Go techniques too. Every chapter leaves behind a concrete Go lesson, not just "Kafka ported to Go."

---

# Project structure

```
goms/

cmd/

    broker/     # start a broker (Ch.1)
    client/     # produce/ping test client (Ch.1)
    consumer/   # poll loop (Ch.12)
    bench/      # end-to-end load generator (Ch.25)

internal/

    network/    # TCP listener, connection, framing (Ch.1-2)
    protocol/   # wire format: header, record batch, codec (Ch.1-3, 9)
    broker/     # dispatcher, topics/partitions, produce/fetch,
                # consumer groups, offsets, replication, metadata,
                # buffer pooling — everything broker-domain (Ch.3-18, 22)
    storage/    # append log, segments, index, retention (Ch.4-7)
    consumer/   # client-side poll/commit logic (Ch.12-13)
    cluster/    # multi-broker gossip/membership (Ch.15, 18)
    raft/       # leader election, log replication (Ch.19-20)
    controller/ # raft wired into cluster metadata (Ch.21)
    bufpool/    # sync.Pool helpers (Ch.22)

docs/

go.mod
```

There's no separate tests/benchmarks directory — each package has its own `*_test.go` next to the source (standard Go convention), which is exactly what principles #4 and #5 rely on.

---

# Each package owns one clear responsibility

For example

```
network
```

only handles

```
TCP

Frame

Connection
```

it has no idea what a topic is.

---

```
storage
```

only knows

```
append

read

segment
```

it has no idea what a consumer is.

---

```
broker
```

orchestrates everything.

---

# Docs

This project is meant to feel more like Redis's docs than Kafka's — one doc file per chapter, numbered with two digits matching the roadmap order above.

```
docs/

chapter-01-tcp-broker.md
chapter-02-under-the-hood.md
chapter-03-request-dispatcher.md
chapter-04-append-log.md
chapter-05-segments-index.md
...
chapter-25-end-to-end-benchmark.md
```

Chapter length isn't forced into a fixed 5–10 pages — foundational topics (like networking) need more diagrams/examples so they'll run longer. The format is **build-along**: a short bit of theory leads straight into code, not split into separate "read" and "code" phases.

---

# Coding Style

Not overly OOP.

For example

```go
type Broker struct {
    Topics *TopicManager
    Storage *StorageEngine
}
```

No creating hundreds of interfaces just to "abstract things." Only use an interface when there are genuinely multiple implementations, or when a test needs one.
