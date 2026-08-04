# Chapter 11 — Fetch Pipeline

> *"Produce writes to the end of a log. Fetch reads from wherever you left off — and 'nothing new yet' isn't an error."*

---

# Goal

We can produce. We still have no way for a client to read anything back — every read in this project so far has happened inside a Go test, calling `partition.Read` directly. This chapter closes the loop with Kafka's other first-class API: **Fetch**.

The interesting design problem here isn't encoding — it's answering, cleanly, a question every polling consumer will ask constantly in Chapter 12: *"is there anything after offset N yet?"* Sometimes the honest answer is "not yet," and that must never look like an error.

```text
Client
  │  FetchRequest(topic, partition, startOffset, maxBytes)
  ▼
FetchHandler
  │  loop: partition.Read(offset), offset++, until maxBytes or "not written yet"
  ▼
storage.SegmentManager.Read
  ▼
FetchResponse(startOffset, batchCount, [framed batch bytes]×N)
```

---

# Learning Objectives

By the end of this chapter, you will understand:

* Why "no more data yet" must be a distinct, expected outcome — not an error — in a polling protocol
* Sentinel errors in Go (`errors.New` + `errors.Is`) for exactly this kind of "expected, not exceptional" signal
* Reusing Chapter 1's length-prefixed frame format a third time, to pack multiple batches into one response
* `io.Reader` chaining: how a response body is assembled from pieces produced by three different packages without any of them copying more than necessary

---

# "Not Found Yet" Is Not an Error

Chapter 5 and 8's `SegmentManager.Read` currently has one failure mode: `"storage: offset %d not found"`. That's fine for an offset that will *never* exist (asking for offset -1, or an absurdly large number). It's wrong for the overwhelmingly common Fetch case: a consumer caught up to the tail of the log, asking "what's after the last thing I read?" — which, most of the time, is nothing *yet*, not nothing *ever*.

If `FetchHandler` treats that the same as a real error, `Dispatcher.Dispatch` (Chapter 3) turns it into a dropped connection — meaning a consumer that's simply caught up would get disconnected every time it polls. That's clearly wrong.

Go's idiom for "this specific, anticipated outcome" is a **sentinel error**: a package-level `error` value that callers check for by identity, using `errors.Is`, instead of parsing an error string.

---

# Part 2 — Implementation

## Step 1 — Teach Storage the Difference

```text
internal/storage/errors.go
```

```go
package storage

import "errors"

// ErrOffsetNotFound means the requested offset is at or beyond the end of
// what's been written so far — "not produced yet," not corruption, and not
// a permanently invalid offset.
var ErrOffsetNotFound = errors.New("storage: offset not found")
```

We revise `SegmentManager.Read` (Chapter 5) to check this case explicitly, before it ever has to hunt through segments:

```go
func (m *SegmentManager) Read(offset int64) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if offset < 0 || offset >= m.active().nextOffset {
		return nil, ErrOffsetNotFound
	}

	for i := len(m.segments) - 1; i >= 0; i-- {
		if m.segments[i].baseOffset <= offset {
			return m.segments[i].Read(offset)
		}
	}

	return nil, ErrOffsetNotFound
}
```

Anything that slips past that bounds check and still fails — a checksum mismatch from Chapter 6, say — is left to fail as a real, unwrapped error. That distinction matters: corruption should be loud; "you're caught up" should be quiet and routine.

*(A note for later: real Kafka's actual boundary here is the partition's* **high watermark** *— the highest offset that's been safely replicated to enough followers, not just written locally. We don't have replicas yet, so "next offset written" is the right stand-in for now; Chapter 17 revisits this once acknowledgment semantics exist.)*

## Step 2 — The Fetch Request/Response Shape

```text
Request body:
+--------------------------------+
| Topic Name      (string)       |
+--------------------------------+
| Partition ID    (int32)        |
+--------------------------------+
| Start Offset    (int64)        |
+--------------------------------+
| Max Bytes       (int32)        |
+--------------------------------+

Response body:
+--------------------------------+
| Start Offset    (int64)        |  echoed back, for the client's bookkeeping
+--------------------------------+
| Batch Count     (int32)        |
+--------------------------------+
| [ frame ] × Batch Count         |  each frame = Chapter 1's uint32-length-prefixed format
+--------------------------------+
```

Each returned batch is wrapped using `protocol.WriteFrame` — the exact same length-prefixed framing from Chapter 1, now doing its job for a *third* distinct purpose in this project: first for network messages, then (adapted, with a checksum) for on-disk records in Chapter 4/6, and now for packing multiple already-encoded batches inside one Fetch response body. We reach for `WriteFrame` here instead of the `int16`-length `WriteBytes` helper from Chapter 10 deliberately — a batch can legitimately exceed 32 KB, which would silently overflow an `int16` length field.

## Step 3 — The Handler

```text
internal/broker/fetch.go
```

```go
package broker

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/khapu2906/goms/internal/protocol"
	"github.com/khapu2906/goms/internal/storage"
)

func FetchHandler(topics *TopicManager) Handler {
	return func(body []byte) ([]byte, error) {
		r := bytes.NewReader(body)

		topicName, err := protocol.ReadString(r)
		if err != nil {
			return nil, fmt.Errorf("broker: fetch: read topic name: %w", err)
		}

		var partitionID int32
		if err := binary.Read(r, binary.BigEndian, &partitionID); err != nil {
			return nil, fmt.Errorf("broker: fetch: read partition id: %w", err)
		}

		var startOffset int64
		if err := binary.Read(r, binary.BigEndian, &startOffset); err != nil {
			return nil, fmt.Errorf("broker: fetch: read start offset: %w", err)
		}

		var maxBytes int32
		if err := binary.Read(r, binary.BigEndian, &maxBytes); err != nil {
			return nil, fmt.Errorf("broker: fetch: read max bytes: %w", err)
		}

		topic, ok := topics.GetTopic(topicName)
		if !ok {
			return nil, fmt.Errorf("broker: fetch: unknown topic %q", topicName)
		}
		if partitionID < 0 || int(partitionID) >= len(topic.Partitions) {
			return nil, fmt.Errorf("broker: fetch: invalid partition %d", partitionID)
		}
		partition := topic.Partitions[partitionID]

		var batches bytes.Buffer
		var batchCount int32
		var collected int32
		offset := startOffset

		for collected < maxBytes {
			record, err := partition.Read(offset)
			if errors.Is(err, storage.ErrOffsetNotFound) {
				break // caught up — not an error, just nothing more yet
			}
			if err != nil {
				return nil, fmt.Errorf("broker: fetch: %w", err)
			}

			if err := protocol.WriteFrame(&batches, record); err != nil {
				return nil, err
			}

			collected += int32(len(record))
			batchCount++
			offset++
		}

		var resp bytes.Buffer
		if err := binary.Write(&resp, binary.BigEndian, startOffset); err != nil {
			return nil, err
		}
		if err := binary.Write(&resp, binary.BigEndian, batchCount); err != nil {
			return nil, err
		}
		resp.Write(batches.Bytes())

		return resp.Bytes(), nil
	}
}
```

The loop condition `collected < maxBytes` means we may slightly overshoot `maxBytes` (we check *before* adding a batch, not after) — the same tradeoff real Kafka's Fetch API makes: it guarantees *at least* one batch will be returned when data exists, even if that one batch alone exceeds the requested limit, rather than returning nothing.

## Step 4 — Wire It In

```go
// cmd/broker/main.go — add one line
dispatcher.Register(protocol.APIKeyFetch, broker.FetchHandler(topics))
```

## Step 5 — Test Both the Happy Path and the Empty Path

```text
internal/broker/fetch_test.go
```

```go
package broker

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/khapu2906/goms/internal/protocol"
)

func produce(t *testing.T, handler Handler, topic string, key []byte, value string) {
	t.Helper()

	batch := protocol.RecordBatch{
		BaseTimestamp: 1_700_000_000_000,
		Records:       []protocol.Record{{Key: key, Value: []byte(value), Timestamp: 1_700_000_000_000}},
	}

	req := buildProduceRequestBody(t, topic, key, batch)
	if _, err := handler(req); err != nil {
		t.Fatalf("produce %q error = %v", value, err)
	}
}

func buildFetchRequestBody(t *testing.T, topic string, partitionID int32, startOffset int64, maxBytes int32) []byte {
	t.Helper()

	var buf bytes.Buffer
	protocol.WriteString(&buf, topic)
	binary.Write(&buf, binary.BigEndian, partitionID)
	binary.Write(&buf, binary.BigEndian, startOffset)
	binary.Write(&buf, binary.BigEndian, maxBytes)

	return buf.Bytes()
}

func TestFetchHandlerReturnsProducedBatchesInOrder(t *testing.T) {
	tm := NewTopicManager(t.TempDir())
	tm.CreateTopic("orders", 1)

	produceHandler := ProduceHandler(tm)
	produce(t, produceHandler, "orders", []byte("u1"), "first")
	produce(t, produceHandler, "orders", []byte("u1"), "second")
	produce(t, produceHandler, "orders", []byte("u1"), "third")

	fetchHandler := FetchHandler(tm)
	resp, err := fetchHandler(buildFetchRequestBody(t, "orders", 0, 0, 1<<20))
	if err != nil {
		t.Fatalf("fetch error = %v", err)
	}

	r := bytes.NewReader(resp)
	var startOffset int64
	var batchCount int32
	binary.Read(r, binary.BigEndian, &startOffset)
	binary.Read(r, binary.BigEndian, &batchCount)

	if batchCount != 3 {
		t.Fatalf("got %d batches, want 3", batchCount)
	}

	want := []string{"first", "second", "third"}
	for i := 0; i < int(batchCount); i++ {
		frame, err := protocol.ReadFrame(r)
		if err != nil {
			t.Fatalf("ReadFrame(%d) error = %v", i, err)
		}
		decoded, err := protocol.DecodeRecordBatch(frame)
		if err != nil {
			t.Fatalf("DecodeRecordBatch(%d) error = %v", i, err)
		}
		if string(decoded.Records[0].Value) != want[i] {
			t.Fatalf("batch %d = %q, want %q", i, decoded.Records[0].Value, want[i])
		}
	}
}

func TestFetchHandlerReturnsEmptyWhenCaughtUp(t *testing.T) {
	tm := NewTopicManager(t.TempDir())
	tm.CreateTopic("orders", 1)

	produceHandler := ProduceHandler(tm)
	produce(t, produceHandler, "orders", []byte("u1"), "only message")

	fetchHandler := FetchHandler(tm)

	// Ask for everything starting right after the one message we sent.
	resp, err := fetchHandler(buildFetchRequestBody(t, "orders", 0, 1, 1<<20))
	if err != nil {
		t.Fatalf("fetch of caught-up offset must not error, got %v", err)
	}

	r := bytes.NewReader(resp)
	var startOffset int64
	var batchCount int32
	binary.Read(r, binary.BigEndian, &startOffset)
	binary.Read(r, binary.BigEndian, &batchCount)

	if batchCount != 0 {
		t.Fatalf("got %d batches, want 0 (nothing produced past offset 1 yet)", batchCount)
	}
}

func TestFetchHandlerRespectsMaxBytes(t *testing.T) {
	tm := NewTopicManager(t.TempDir())
	tm.CreateTopic("orders", 1)

	produceHandler := ProduceHandler(tm)
	for i := 0; i < 10; i++ {
		produce(t, produceHandler, "orders", []byte("u1"), "message")
	}

	fetchHandler := FetchHandler(tm)

	// A tiny maxBytes should still return at least one batch, but not all ten.
	resp, err := fetchHandler(buildFetchRequestBody(t, "orders", 0, 0, 1))
	if err != nil {
		t.Fatalf("fetch error = %v", err)
	}

	r := bytes.NewReader(resp)
	var startOffset int64
	var batchCount int32
	binary.Read(r, binary.BigEndian, &startOffset)
	binary.Read(r, binary.BigEndian, &batchCount)

	if batchCount == 0 {
		t.Fatal("expected at least one batch even with a tiny maxBytes")
	}
	if batchCount >= 10 {
		t.Fatalf("got %d batches, expected maxBytes to have limited this well below 10", batchCount)
	}
}
```

`TestFetchHandlerReturnsEmptyWhenCaughtUp` is this chapter's most important test — it's the one that would fail loudly (as a dropped connection) if `ErrOffsetNotFound` weren't handled as a distinct, expected case.

---

# Running It

```bash
go test ./internal/broker/... ./internal/storage/...
```

```text
ok  	github.com/khapu2906/goms/internal/broker	0.041s
ok  	github.com/khapu2906/goms/internal/storage	0.052s
```

---

# Exercises

## Exercise 1

`FetchHandler` allocates a fresh `[]byte` for every record read, every single call — no reuse across requests. Sketch (comments are fine) how a `sync.Pool` of reusable buffers could reduce that; we implement this for real in Chapter 22.

## Exercise 2

Add a **long-poll** option: if `batchCount` would be `0`, instead of responding immediately, wait up to a configurable timeout (`time.After` + `select`) in case a produce happens in the meantime, before finally responding empty. This is what makes a Fetch loop (Chapter 12) efficient instead of a tight busy-loop.

## Exercise 3

Right now a `FetchRequest` for a partition that doesn't exist returns a hard error, closing the connection — the same rough edge Chapter 10's Exercise 2 flagged for Produce. Give Fetch a proper error-code response body too, so both APIs are consistent.

---

# Summary

By completing this chapter, you have learned:

* why "nothing new yet" must be modeled as an expected, distinct outcome in a polling protocol, not an error;
* how to implement and check a sentinel error with `errors.New` and `errors.Is`;
* how the same length-prefixed frame format from Chapter 1 keeps proving useful in completely different contexts;
* how a response body gets assembled from independently-tested pieces (`storage.Read`, `protocol.WriteFrame`, `protocol.EncodeRecordBatch`) without any single piece needing to understand the whole picture.

---

# What's Next?

**Phase 3 (Broker Domain) is complete.** A client can produce and fetch real, durable, correctly-partitioned messages over the wire.

But right now, *we* wrote the Fetch loop by hand, once, inside a test. A real consumer needs to track its own position, poll continuously, and survive being restarted without re-reading everything from the beginning.

**Chapter 12** starts **Phase 4 — Consumer**, building exactly that.

---
