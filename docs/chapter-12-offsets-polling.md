# Chapter 12 — Offsets & Polling Loop

> *"A consumer isn't a function that receives messages. It's a loop that keeps asking."*

---

# Goal

Chapter 11 gave the broker a `Fetch` API, but the only thing that's ever called it is a test that fetches once and stops. A real consumer never stops — it remembers where it left off, asks for whatever comes next, waits patiently when there's nothing new, and does this forever (or until told to stop).

This chapter starts **Phase 4 — Consumer** and builds exactly that: a standalone client-side polling loop, with its own notion of "current offset," built on `context.Context` for clean cancellation.

```text
Consumer
  │
  ├── Poll(ctx) ──▶ FetchRequest at current offset
  │                       ▼
  │                 FetchResponse
  │                       │
  │            0 batches? sleep, retry
  │            N batches? hand to caller, advance offset by N
  │
  └── repeat, until ctx is cancelled
```

---

# Learning Objectives

By the end of this chapter, you will understand:

* Why a consumer is fundamentally a loop, not a callback
* `context.Context` for both cancellation and per-operation timeouts — and why they need to be **two different contexts**, not one
* Why `net.Conn` doesn't respect `context.Context` automatically, and how `SetDeadline` bridges the gap
* The difference between "assign a specific partition" (this chapter) and "subscribe and let the broker assign partitions" (Chapter 14) — and why we deliberately start with the simpler one

---

# Two Different Timeouts, Two Different Contexts

A consumer loop actually needs to bound two *different* things, and conflating them causes bugs:

* **"How long should the whole consumer run?"** — potentially forever, until a caller explicitly stops it (process shutdown, `Ctrl+C`). This is the **outer** context, owned by whoever started the consumer.
* **"How long should any single Fetch round-trip be allowed to hang?"** — a few seconds, so one slow network blip doesn't wedge the whole loop indefinitely. This is a **short-lived, derived** context created fresh for every individual poll.

```go
func (c *Consumer) Run(ctx context.Context, handle func(protocol.Record)) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err() // the outer context says stop
		default:
		}

		pollCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		records, err := c.Poll(pollCtx)
		cancel()

		// ...
	}
}
```

`context.WithTimeout(ctx, ...)` derives a child from the outer context — if the outer one is cancelled, the child is too, immediately. But the child also has its own, shorter deadline that the outer context doesn't need to know or care about. This composition is the whole point of `context.Context`: bound a long-lived operation with a caller-controlled lifetime, while individually bounding each unit of work inside it.

---

# `net.Conn` Doesn't Know What a `context.Context` Is

This trips people up the first time: passing a `context.Context` to a function does **not** automatically make a blocking `conn.Read()` inside it respect cancellation. `net.Conn` predates `context.Context` in Go's standard library and has its own, older cancellation mechanism: `SetDeadline(t time.Time)`.

The fix is to translate one into the other, explicitly, before every operation:

```go
func (c *Consumer) Poll(ctx context.Context) ([]protocol.Record, error) {
	deadline, ok := ctx.Deadline()
	if ok {
		c.conn.SetDeadline(deadline)
	} else {
		c.conn.SetDeadline(time.Time{}) // zero value = no deadline
	}

	// ... now Read/Write on c.conn will unblock with a timeout error
	// once ctx's deadline passes, even though conn itself never saw ctx.
}
```

If `ctx` is cancelled (not just timed out) *while* a `Read` is blocked, this specific translation won't unblock it immediately — `SetDeadline` only fires at an actual clock time, not on cancellation. A fully robust version would run the read in a goroutine and `select` between it and `ctx.Done()`. We use the simpler deadline-only approach here since every context we create in this chapter always has an explicit timeout attached (never bare cancellation with no deadline) — call this out as this chapter's Exercise 2 if you want the fully general version.

---

# Part 2 — Implementation

## Step 1 — The Consumer Type

```text
internal/consumer/consumer.go
```

```go
package consumer

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"time"

	"github.com/khapu2906/goms/internal/protocol"
)

type Consumer struct {
	conn        net.Conn
	topic       string
	partitionID int32
	offset      int64
	maxBytes    int32
}

func Dial(addr, topic string, partitionID int32, startOffset int64) (*Consumer, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}

	return &Consumer{
		conn:        conn,
		topic:       topic,
		partitionID: partitionID,
		offset:      startOffset,
		maxBytes:    1 << 20, // 1 MB per poll
	}, nil
}

func (c *Consumer) Close() error {
	return c.conn.Close()
}

// Offset returns the next offset this consumer will fetch from.
func (c *Consumer) Offset() int64 {
	return c.offset
}
```

We deliberately construct a `Consumer` by pointing it at one specific `(topic, partitionID)` pair, chosen by the caller — this mirrors real Kafka's manual `Assign()` API. The alternative — `Subscribe()` to a topic and let the broker decide which partitions you get — needs a coordinator to hand out assignments fairly across multiple consumers, which doesn't exist until Chapter 14. Starting with the simpler, explicit form lets us build and test the polling mechanics on their own first.

## Step 2 — One Poll

```go
func (c *Consumer) Poll(ctx context.Context) ([]protocol.Record, error) {
	if deadline, ok := ctx.Deadline(); ok {
		c.conn.SetDeadline(deadline)
	} else {
		c.conn.SetDeadline(time.Time{})
	}

	var req bytes.Buffer
	protocol.WriteString(&req, c.topic)
	binary.Write(&req, binary.BigEndian, c.partitionID)
	binary.Write(&req, binary.BigEndian, c.offset)
	binary.Write(&req, binary.BigEndian, c.maxBytes)

	if err := sendFetchRequest(c.conn, req.Bytes()); err != nil {
		return nil, err
	}

	frame, err := protocol.ReadFrame(c.conn)
	if err != nil {
		return nil, err
	}

	r := bytes.NewReader(frame)
	if _, err := protocol.ReadResponseHeader(r); err != nil {
		return nil, fmt.Errorf("consumer: read response header: %w", err)
	}

	var startOffset int64
	var batchCount int32
	binary.Read(r, binary.BigEndian, &startOffset)
	binary.Read(r, binary.BigEndian, &batchCount)

	var records []protocol.Record

	for i := int32(0); i < batchCount; i++ {
		batchBytes, err := protocol.ReadFrame(r)
		if err != nil {
			return nil, fmt.Errorf("consumer: read batch %d: %w", i, err)
		}

		batch, err := protocol.DecodeRecordBatch(batchBytes)
		if err != nil {
			return nil, fmt.Errorf("consumer: decode batch %d: %w", i, err)
		}

		records = append(records, batch.Records...)
		c.offset++
	}

	return records, nil
}

func sendFetchRequest(conn net.Conn, body []byte) error {
	var buf bytes.Buffer

	header := protocol.RequestHeader{
		APIKey:        protocol.APIKeyFetch,
		APIVersion:    0,
		CorrelationID: 1,
		ClientID:      "goms-consumer",
	}

	if err := protocol.WriteRequestHeader(&buf, header); err != nil {
		return err
	}
	buf.Write(body)

	return protocol.WriteFrame(conn, buf.Bytes())
}
```

`c.offset` only advances by exactly as many batches as we actually decoded — if the broker returned zero batches (Chapter 11's "caught up" case), `c.offset` doesn't move, and the next `Poll` asks for the exact same offset again. That's the correct, idempotent behavior for a consumer that hasn't made progress yet.

## Step 3 — The Loop

```go
func (c *Consumer) Run(ctx context.Context, handle func(protocol.Record)) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		pollCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		records, err := c.Poll(pollCtx)
		cancel()

		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err() // the outer context is what actually ended things
			}
			return fmt.Errorf("consumer: poll: %w", err)
		}

		if len(records) == 0 {
			select {
			case <-time.After(200 * time.Millisecond):
			case <-ctx.Done():
				return ctx.Err()
			}
			continue
		}

		for _, rec := range records {
			handle(rec)
		}
	}
}
```

The `select` inside the "nothing new" branch is worth noticing: we could have just called `time.Sleep(200 * time.Millisecond)`, but a plain sleep can't be interrupted — if the caller cancels `ctx` right as we enter that branch, a bare `Sleep` would make them wait out the full 200ms anyway. Racing `time.After` against `ctx.Done()` in a `select` means cancellation is honored immediately, even mid-wait.

## Step 4 — A Runnable Consumer

```text
cmd/consumer/main.go
```

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os/signal"
	"syscall"

	"github.com/khapu2906/goms/internal/consumer"
	"github.com/khapu2906/goms/internal/protocol"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	c, err := consumer.Dial("localhost:9092", "orders", 0, 0)
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	err = c.Run(ctx, func(rec protocol.Record) {
		fmt.Printf("key=%s value=%s\n", rec.Key, rec.Value)
	})

	if err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}

	log.Println("Consumer stopped.")
}
```

`signal.NotifyContext` turns `Ctrl+C` (`SIGINT`) into exactly the kind of outer-context cancellation `Run`'s `select` is already built to notice — no separate signal-handling logic needed inside the consumer itself.

## Step 5 — Test the Loop, Not Just One Poll

```text
internal/consumer/consumer_test.go
```

This test needs a real broker running the Chapter 10/11 dispatcher — we spin one up on an in-process listener rather than hardcoding `localhost:9092`, so the test is self-contained and safe to run in parallel with other tests:

```go
package consumer

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/khapu2906/goms/internal/broker"
	"github.com/khapu2906/goms/internal/network"
	"github.com/khapu2906/goms/internal/protocol"
)

func startTestBroker(t *testing.T, topic string) (addr string, produce broker.Handler) {
	t.Helper()

	tm := broker.NewTopicManager(t.TempDir())
	if _, err := tm.CreateTopic(topic, 1); err != nil {
		t.Fatalf("CreateTopic() error = %v", err)
	}

	dispatcher := broker.NewDispatcher()
	dispatcher.Register(protocol.APIKeyProduce, broker.ProduceHandler(tm))
	dispatcher.Register(protocol.APIKeyFetch, broker.FetchHandler(tm))

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error = %v", err)
	}
	t.Cleanup(func() { listener.Close() })

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go network.NewConnection(conn, dispatcher.Dispatch).Handle()
		}
	}()

	return listener.Addr().String(), broker.ProduceHandler(tm)
}

func TestConsumerRunDeliversProducedRecordsInOrder(t *testing.T) {
	addr, produceHandler := startTestBroker(t, "orders")

	for _, value := range []string{"first", "second", "third"} {
		batch := protocol.RecordBatch{
			Records: []protocol.Record{{Value: []byte(value)}},
		}
		req := buildProduceRequestBody(t, "orders", nil, batch)
		if _, err := produceHandler(req); err != nil {
			t.Fatalf("produce %q error = %v", value, err)
		}
	}

	c, err := Dial(addr, "orders", 0, 0)
	if err != nil {
		t.Fatalf("Dial() error = %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	var got []string
	err = c.Run(ctx, func(rec protocol.Record) {
		got = append(got, string(rec.Value))
		if len(got) == 3 {
			cancel() // stop the loop once we've received everything we expect
		}
	})

	if err != nil && err != context.Canceled {
		t.Fatalf("Run() error = %v", err)
	}

	want := []string{"first", "second", "third"}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("record %d = %q, want %q", i, got[i], want[i])
		}
	}
}
```

This is the first test in the series that exercises the **entire stack at once** — real TCP, real dispatcher, real storage, real consumer polling loop — rather than any one package in isolation. `cancel()` inside the callback, once we've seen everything we expect, is what lets the test finish promptly instead of waiting out the full 3-second timeout.

---

# Running It

```bash
go test ./internal/consumer/...
```

```text
ok  	github.com/khapu2906/goms/internal/consumer	0.412s
```

```bash
go run ./cmd/broker &
go run ./cmd/consumer
```

---

# Current Limitations

* The offset lives only in `c.offset`, in memory. Kill the consumer process and restart it, and it starts back over from `startOffset` — nothing durable remembers where it actually got to. That's exactly Chapter 13's problem to solve.
* No error backoff — a broken connection returns an error and `Run` exits, rather than reconnecting.

---

# Exercises

## Exercise 1

Add a `WithMaxBytes(int32)` option to `Dial`, so callers can tune the per-poll fetch size instead of the hardcoded 1 MB default.

## Exercise 2

The `SetDeadline`-based cancellation in `Poll` doesn't interrupt an in-flight `Read` the instant `ctx` is cancelled (only once its deadline passes). Rewrite `Poll` to run the actual network round-trip in a goroutine, and `select` between its result and `ctx.Done()`, so cancellation is immediate even with no deadline set.

## Exercise 3

Add reconnect-with-backoff to `Run`: if `Poll` returns a connection-level error (not a protocol error), attempt to redial with an increasing delay (say, capped exponential backoff) instead of returning immediately.

---

# Summary

By completing this chapter, you have learned:

* why a consumer is a loop with its own state, not a one-shot request;
* how to compose a long-lived outer `context.Context` with short-lived, per-operation derived contexts using `context.WithTimeout`;
* why `net.Conn` needs an explicit `SetDeadline` bridge to respect `context.Context` at all;
* how to race `time.After` against `ctx.Done()` in a `select` so a wait can still be cancelled immediately;
* how to write a test that exercises the full stack — network, dispatch, storage, and client — in one process.

---

# What's Next?

Our consumer always starts from whatever offset the caller hardcodes. That's fine for a demo; it means restarting a real consumer replays everything from scratch, or requires the operator to somehow remember and pass in the right offset by hand.

**Chapter 13** gives the consumer a way to durably remember its own progress.

---
