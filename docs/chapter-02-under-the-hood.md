# Chapter 2 — Under the Hood

> *"Code that works and code you understand are not always the same thing."*

---

# Goal

In Chapter 1, we built a working broker. It accepts TCP connections, reads a length-prefixed frame, prints the payload, and writes back an `ACK`.

It works — but so far we've treated several things as black boxes:

* Why does Kafka model messages as a *log* instead of a *queue* in the first place?
* When `conn.Write()` returns, has the data actually reached the other machine?
* Why does spawning a goroutine per connection scale to thousands of clients?
* How do we know `ReadFrame()` and `WriteFrame()` are actually correct?
* How do we inspect what's really happening on the wire, without adding a single `log.Println`?

This chapter doesn't add a single feature to the broker. Instead, it opens those black boxes.

By the end, you won't just have a broker that works — you'll be able to explain *why* it works, down to the kernel.

---

# Learning Objectives

By the end of this chapter, you will understand:

* Why message brokers exist, and why Kafka specifically models data as a log
* How bytes actually move through kernel socket buffers
* Why `Read()` blocks, and what "blocking I/O" really means
* Why goroutines scale to thousands of connections without thousands of OS threads
* How to write tests and benchmarks for a binary protocol
* How to inspect raw TCP traffic using `nc`, `xxd`, and `tcpdump`

---

# Why Does a "Broker" Exist At All?

Before going any deeper into internals, it's worth answering a more basic question than "TCP vs HTTP."

> **What is a message broker, and why do systems need one?**

Without a broker, two services that need to exchange data would have to talk directly:

```
Service A ──────────────▶ Service B
```

This works until:

* Service B is temporarily down
* Service A produces data faster than Service B can consume it
* A third service, Service C, also needs the same data

A **broker** sits in the middle and decouples producers from consumers:

```
Service A ───▶ Broker ───▶ Service B
                   │
                   └──────▶ Service C
```

Producers no longer need to know who is listening, how many consumers exist, or whether they are online right now. They simply hand the data to the broker.

This is the same underlying problem solved by RabbitMQ, ActiveMQ, Redis Streams, and Kafka — they only differ in **how** they solve it.

## A Bit of History

Kafka was created in 2010 at LinkedIn, not to replace a message queue, but to solve a very specific problem: LinkedIn needed to move huge volumes of activity data — page views, clicks, log lines — from hundreds of services into systems like Hadoop and monitoring dashboards, in near real time.

Traditional message queues (like RabbitMQ) were built around **individual message delivery**: a message is consumed, acknowledged, and removed. That model struggles at LinkedIn's scale, where the same event might need to be read by five different downstream systems, and where losing a day of data is not acceptable.

Kafka's answer was to treat messages not as items popped off a queue, but as an **append-only, replayable log**:

```
Log:  [msg0][msg1][msg2][msg3][msg4] ...

Consumer A reads from offset 0
Consumer B reads from offset 3
```

Every consumer tracks its own position (an **offset**) in the log. Nothing is deleted when it's read. This single idea — *log instead of queue* — is what the rest of this book is building toward.

For now, remember this: **we are not building "a queue." We are building a log, wrapped in a network protocol.** Everything we built in Chapter 1 exists to get bytes onto that log reliably.

---

# Where Do These Bytes Actually Live?

Chapter 1 established that "TCP is a continuous stream of bytes" — that's why we needed a framing protocol at all. It's worth seeing one layer deeper than that.

When `conn.Write()` is called, the data doesn't fly directly to the other machine. It is copied into a **kernel socket buffer**, and the kernel decides when to actually put it on the wire:

```text
Your Go program
      │
      │ conn.Write(data)
      ▼
Kernel send buffer ──▶ NIC ──▶ Network ──▶ NIC ──▶ Kernel receive buffer
                                                            │
                                                            │ conn.Read(buf)
                                                            ▼
                                                    Their Go program
```

This explains two things that confuse beginners:

**Why `Write()` can return before the other side has received anything.** It only guarantees the data reached the kernel's send buffer — not the network, and not the peer.

**Why `Read()` blocks.** If the kernel's receive buffer is empty, there is nothing to hand back yet. The calling goroutine simply pauses — it is **blocked** — until the kernel has at least one byte to deliver. Go's runtime doesn't burn a CPU core waiting; it parks the goroutine and lets the OS wake it up (via `epoll` on Linux, `kqueue` on macOS/BSD) once data arrives.

This is also why a broker is, at its core, nothing more exotic than **a process holding a file descriptor that the kernel feeds bytes into.** Everything else — topics, partitions, replication — is application logic layered on top of that one fact.

---

# Goroutines Are Not OS Threads

In Chapter 1 we spawned one goroutine per connection:

```go
go NewConnection(conn).Handle()
```

A natural worry: if we do this for every client, won't 10,000 clients mean 10,000 operating system threads?

No. A goroutine is a lightweight construct managed entirely by the Go runtime — it starts with only a few KB of stack (which grows as needed), compared to roughly 1–8 MB for an OS thread.

The Go runtime multiplexes many goroutines onto a much smaller number of OS threads, using what's called an **M:N scheduler**:

```text
10,000 goroutines   (M)
        │
        │ scheduled onto
        ▼
  GOMAXPROCS OS threads   (N)
        │
        ▼
     CPU cores
```

When a goroutine calls `conn.Read()` and blocks waiting on the kernel, the Go runtime detects this and **parks** that goroutine, freeing its OS thread to run a different goroutine. This is why `go NewConnection(conn).Handle()` scales to tens of thousands of concurrent connections without tens of thousands of threads — the blocking-I/O model you'd fear in other languages is handled for you underneath `net.Conn`.

This concurrency model is one of the reasons Go is particularly well suited for networking software.

---

# Testing the Frame Protocol

So far we've only verified the broker by eyeballing terminal output. That doesn't scale past chapter 1.

Create:

```text
internal/protocol/frame_test.go
```

```go
package protocol

import (
	"bytes"
	"strings"
	"testing"
)

func TestWriteThenReadFrame(t *testing.T) {
	var buf bytes.Buffer

	if err := WriteFrame(&buf, []byte("Hello GoMS!")); err != nil {
		t.Fatalf("WriteFrame() error = %v", err)
	}

	got, err := ReadFrame(&buf)
	if err != nil {
		t.Fatalf("ReadFrame() error = %v", err)
	}

	if string(got) != "Hello GoMS!" {
		t.Fatalf("got %q, want %q", got, "Hello GoMS!")
	}
}

func TestReadFrameEmptyPayload(t *testing.T) {
	var buf bytes.Buffer

	if err := WriteFrame(&buf, []byte{}); err != nil {
		t.Fatalf("WriteFrame() error = %v", err)
	}

	got, err := ReadFrame(&buf)
	if err != nil {
		t.Fatalf("ReadFrame() error = %v", err)
	}

	if len(got) != 0 {
		t.Fatalf("got %d bytes, want 0", len(got))
	}
}

func TestReadFramePartialLength(t *testing.T) {
	buf := bytes.NewBuffer([]byte{0x00, 0x00})

	if _, err := ReadFrame(buf); err == nil {
		t.Fatal("expected error for truncated length prefix, got nil")
	}
}

func TestReadFrameTruncatedPayload(t *testing.T) {
	var buf bytes.Buffer

	if err := WriteFrame(&buf, []byte("Hello")); err != nil {
		t.Fatalf("WriteFrame() error = %v", err)
	}

	truncated := bytes.NewReader(buf.Bytes()[:buf.Len()-2])

	if _, err := ReadFrame(truncated); err == nil {
		t.Fatal("expected error for truncated payload, got nil")
	}
}

func TestReadFrameLargePayload(t *testing.T) {
	var buf bytes.Buffer

	payload := []byte(strings.Repeat("x", 1<<20)) // 1 MB

	if err := WriteFrame(&buf, payload); err != nil {
		t.Fatalf("WriteFrame() error = %v", err)
	}

	got, err := ReadFrame(&buf)
	if err != nil {
		t.Fatalf("ReadFrame() error = %v", err)
	}

	if len(got) != len(payload) {
		t.Fatalf("got %d bytes, want %d", len(got), len(payload))
	}
}
```

Run them:

```bash
go test ./internal/protocol/...
```

Notice `TestReadFramePartialLength` and `TestReadFrameTruncatedPayload` — these exist because of the exact bug `io.ReadFull()` protects us from (see Chapter 1, "Why `io.ReadFull()`?"). A test suite for a framing protocol is only useful if it tries to break framing, not just confirm the happy path.

## A Quick Benchmark

Since framing runs on every single message, it's worth knowing its cost from day one. Add this to the same file:

```go
func BenchmarkWriteFrame(b *testing.B) {
	payload := []byte("Hello GoMS!")
	var buf bytes.Buffer

	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		buf.Reset()
		_ = WriteFrame(&buf, payload)
	}
}

func BenchmarkReadFrame(b *testing.B) {
	payload := []byte("Hello GoMS!")
	var buf bytes.Buffer
	_ = WriteFrame(&buf, payload)
	framed := buf.Bytes()

	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_, _ = ReadFrame(bytes.NewReader(framed))
	}
}
```

```bash
go test -bench=. -benchmem ./internal/protocol/...
```

Keep an eye on the `allocs/op` column. Every call to `ReadFrame()` allocates a new `[]byte` for the payload — that's unavoidable for now, but it's the kind of number worth remembering once we start caring about throughput in later chapters.

---

# Debugging With Command-Line Tools

It's worth learning to inspect raw bytes on the wire — a skill you'll use throughout the rest of this book, and throughout any career touching network programming.

## Watching Raw Bytes With `nc`

You can talk to the broker without writing any Go code at all, using `nc` (netcat) together with `xxd` to see the actual hex:

```bash
printf '\x00\x00\x00\x05Hello' | nc localhost 9092 | xxd
```

Breaking down what you just sent:

```text
00 00 00 05      ← uint32 length = 5 (our frame header)
48 65 6c 6c 6f    ← "Hello" (the payload)
```

If the broker is working correctly, `xxd` prints the framed `ACK` response it wrote back.

## Watching Packets With `tcpdump`

To see the frame at the network level, capture traffic on the loopback interface while the client runs:

```bash
sudo tcpdump -i lo0 -X port 9092
```

You'll see the TCP handshake (`SYN`, `SYN-ACK`, `ACK`), followed by a `PSH, ACK` packet carrying our 9-byte frame (4 bytes length + 5 bytes payload), and eventually the `FIN` packets closing the connection.

This is the same technique used to debug a real Kafka cluster — Kafka's wire protocol is just a more elaborate version of the length-prefixed frame you already built.

---

# Exercises

## Exercise 1

Extend `BenchmarkReadFrame` to compare a 10-byte payload against a 1 MB payload.

```bash
go test -bench=. -benchmem ./internal/protocol/...
```

Does the allocation cost scale linearly with payload size? Where do you think that allocation happens, and what would you have to change in `ReadFrame()` to avoid it?

---

## Exercise 2

Use `nc` and `xxd` to manually send a frame with a **wrong** length prefix — for example, claim the payload is 100 bytes but only send 5. Watch what happens to the broker.

Does it hang, error out, or crash? Where in `ReadFrame()` is that behavior coming from?

---

# Summary

By completing this chapter, you have learned:

* why Kafka models data as a log instead of a queue, and where that idea came from;
* how bytes actually travel through kernel socket buffers between `Write()` and `Read()`;
* why `Read()` blocks, and how Go's runtime handles that without wasting OS threads;
* how the M:N goroutine scheduler lets one broker handle thousands of connections;
* how to write tests and benchmarks for a binary protocol;
* how to inspect raw TCP traffic with `nc`, `xxd`, and `tcpdump`.

The broker's behavior hasn't changed since Chapter 1 — but your ability to reason about *why* it behaves that way has.

---

# What's Next?

Right now, every incoming frame is treated as raw, anonymous bytes.

The broker has no idea what those bytes represent.

In **Chapter 3**, we introduce our **first real protocol**. Instead of sending arbitrary payloads, every request will contain a structured header describing:

* which API is being called,
* which protocol version is being used,
* and how the broker should interpret the request.

By the end of Chapter 3, our broker will no longer receive anonymous byte streams. It will understand its **first network protocol**, laying the groundwork for implementing `Produce`, `Fetch`, and eventually a Kafka-compatible request pipeline.

---
