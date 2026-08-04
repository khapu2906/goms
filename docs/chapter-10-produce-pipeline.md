# Chapter 10 — Produce Pipeline

> *"Every previous chapter built a piece. This one is where they finally meet."*

---

# Goal

We have a dispatcher (Chapter 3), a topic/partition router (Chapter 8), and a batch codec (Chapter 9) — all fully tested, all completely disconnected from each other. This chapter wires them together and implements Kafka's real, first-class API: **Produce**.

```text
Client
  │  ProduceRequest(topic, key, RecordBatch bytes)
  ▼
Dispatcher.Dispatch
  │  routes by APIKeyProduce
  ▼
ProduceHandler
  │  DecodeRecordBatch (validate)
  │  topics.GetTopic(name)
  │  topic.Select(key) → Partition
  │  partition.Append(batchBytes)
  ▼
storage.SegmentManager.Append
  │  (Chapters 4–7: durable, crash-safe, segmented)
  ▼
ProduceResponse(partitionID, baseOffset)
```

---

# Learning Objectives

By the end of this chapter, you will understand:

* How to bind a stateful handler (one that needs access to a `*TopicManager`) into the `Dispatcher`'s stateless `Handler` function type, using a closure
* Why we validate a batch *before* writing it to storage, not after
* Reclaiming Kafka's real API key numbering now that we have a genuine `Produce` request to assign it to
* End-to-end error handling across four packages that were each tested in isolation

---

# Reclaiming the Real API Key Numbers

Chapter 3 assigned `Ping` to API key `0`, since at the time it was our only request and the number didn't matter yet. But `0` is Kafka's real `Produce` key — and now we have a real `Produce` to give it to.

We revise `internal/protocol/apikeys.go`:

```go
package protocol

const (
	APIKeyProduce     int16 = 0  // matches real Kafka
	APIKeyFetch       int16 = 1  // matches real Kafka (Chapter 11)
	APIKeyPing        int16 = 99 // ours only — not a real Kafka API
	APIKeyAPIVersions int16 = 18 // matches real Kafka
)
```

This is the same kind of revision Chapter 5 made to Chapter 4's notion of "offset," and Chapter 6 made to Chapter 4's record header — earlier chapters get to be simple scaffolding; later chapters get to correct them once the real requirement is known. `Ping` keeps working exactly as before; only its number changes, and `supportedAPIs` in `internal/broker/handlers.go` (Chapter 3) needs the matching update plus a new entry for `Produce`.

---

# Why Validate Before Writing

`ProduceHandler` calls `protocol.DecodeRecordBatch` on the incoming bytes **before** ever calling `partition.Append`. This might look redundant — won't storage just store whatever bytes it's given either way?

It would. That's exactly the problem. `storage.Log` (Chapter 4) has no idea what a `RecordBatch` is; it will happily durably persist and checksum-protect complete garbage if we hand it garbage. Once bytes are committed to a segment, undoing that means the log-compaction-shaped surgery we explicitly avoided in Chapter 7. It's far cheaper to reject an invalid batch at the door, before it ever touches disk, than to discover it's unreadable only when a consumer tries to fetch it later.

---

# Part 2 — Implementation

## Step 1 — Promote String/Bytes Helpers

Chapter 3's `readString`/`writeString` in `internal/protocol/header.go` were unexported, used only for the `ClientID` field. The `Produce` request body needs the same length-prefixed convention for a topic name and a partition key — so we promote them to exported, general-purpose helpers, and add a `[]byte` variant:

```go
// internal/protocol/header.go — revised

func ReadBytes(r io.Reader) ([]byte, error) {
	var length int16
	if err := binary.Read(r, binary.BigEndian, &length); err != nil {
		return nil, err
	}
	if length < 0 {
		return nil, fmt.Errorf("protocol: negative bytes length %d", length)
	}
	buf := make([]byte, length)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func WriteBytes(w io.Writer, data []byte) error {
	if err := binary.Write(w, binary.BigEndian, int16(len(data))); err != nil {
		return err
	}
	_, err := w.Write(data)
	return err
}

func ReadString(r io.Reader) (string, error) {
	b, err := ReadBytes(r)
	return string(b), err
}

func WriteString(w io.Writer, s string) error {
	return WriteBytes(w, []byte(s))
}
```

`RequestHeader`'s client ID field now calls `ReadString`/`WriteString` instead of the old unexported versions — same behavior, reusable name.

Notice we're deliberately **not** using `RecordBatch`'s varint-length convention here. Inside a batch, dozens of small fields make varint's byte savings compound; for one-off fields like a topic name in a request, the added decode complexity isn't worth it. Same idea, different chapter, different tradeoff — worth naming explicitly rather than applying one convention everywhere out of habit.

## Step 2 — The Produce Request/Response Shape

```text
Request body:
+--------------------------------+
| Topic Name     (string)        |
+--------------------------------+
| Partition Key  (bytes)         |
+--------------------------------+
| RecordBatch    (rest of body)  |
+--------------------------------+

Response body:
+--------------------------------+
| Partition ID   (int32)         |
+--------------------------------+
| Base Offset    (int64)         |
+--------------------------------+
```

## Step 3 — The Handler

```text
internal/broker/produce.go
```

```go
package broker

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"

	"github.com/khapu2906/goms/internal/protocol"
)

// ProduceHandler returns a Handler bound to a specific TopicManager. This
// is how a stateful piece of broker logic fits into Dispatcher's stateless
// `func([]byte) ([]byte, error)` Handler type: a closure.
func ProduceHandler(topics *TopicManager) Handler {
	return func(body []byte) ([]byte, error) {
		r := bytes.NewReader(body)

		topicName, err := protocol.ReadString(r)
		if err != nil {
			return nil, fmt.Errorf("broker: produce: read topic name: %w", err)
		}

		key, err := protocol.ReadBytes(r)
		if err != nil {
			return nil, fmt.Errorf("broker: produce: read key: %w", err)
		}

		batchBytes := make([]byte, r.Len())
		if _, err := io.ReadFull(r, batchBytes); err != nil {
			return nil, fmt.Errorf("broker: produce: read batch: %w", err)
		}

		if _, err := protocol.DecodeRecordBatch(batchBytes); err != nil {
			return nil, fmt.Errorf("broker: produce: invalid record batch: %w", err)
		}

		topic, ok := topics.GetTopic(topicName)
		if !ok {
			return nil, fmt.Errorf("broker: produce: unknown topic %q", topicName)
		}

		partition := topic.Select(key)

		offset, err := partition.Append(batchBytes)
		if err != nil {
			return nil, fmt.Errorf("broker: produce: append: %w", err)
		}

		var resp bytes.Buffer
		if err := binary.Write(&resp, binary.BigEndian, int32(partition.ID)); err != nil {
			return nil, err
		}
		if err := binary.Write(&resp, binary.BigEndian, offset); err != nil {
			return nil, err
		}

		return resp.Bytes(), nil
	}
}
```

Every dependency this function needs — `TopicManager`, `protocol.DecodeRecordBatch`, `partition.Append` — was built and independently tested in an earlier chapter. `ProduceHandler` itself contains no new storage logic, no new encoding logic — it's purely coordination.

## Step 4 — Wire It Into the Broker

```go
// cmd/broker/main.go
package main

import (
	"log"

	"github.com/khapu2906/goms/internal/broker"
	"github.com/khapu2906/goms/internal/network"
	"github.com/khapu2906/goms/internal/protocol"
)

func main() {
	log.Println("Starting GoMS Broker...")

	topics := broker.NewTopicManager("./data")

	// Chapter 8's Exercise 1 (a real CreateTopic API) is still open —
	// for now we bootstrap one topic by hand at startup.
	if _, err := topics.CreateTopic("orders", 4); err != nil {
		log.Fatal(err)
	}

	dispatcher := broker.NewDispatcher()
	dispatcher.Register(protocol.APIKeyPing, broker.PingHandler)
	dispatcher.Register(protocol.APIKeyAPIVersions, broker.APIVersionsHandler)
	dispatcher.Register(protocol.APIKeyProduce, broker.ProduceHandler(topics))

	if err := network.Listen(":9092", dispatcher.Dispatch); err != nil {
		log.Fatal(err)
	}
}
```

## Step 5 — Test the Whole Pipeline

```text
internal/broker/produce_test.go
```

```go
package broker

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/khapu2906/goms/internal/protocol"
)

func buildProduceRequestBody(t *testing.T, topicName string, key []byte, batch protocol.RecordBatch) []byte {
	t.Helper()

	var buf bytes.Buffer
	protocol.WriteString(&buf, topicName)
	protocol.WriteBytes(&buf, key)
	buf.Write(protocol.EncodeRecordBatch(batch))

	return buf.Bytes()
}

func TestProduceHandlerAppendsAndRoutesConsistently(t *testing.T) {
	tm := NewTopicManager(t.TempDir())
	if _, err := tm.CreateTopic("orders", 4); err != nil {
		t.Fatalf("CreateTopic() error = %v", err)
	}

	handler := ProduceHandler(tm)

	batch := protocol.RecordBatch{
		BaseTimestamp: 1_700_000_000_000,
		Records: []protocol.Record{
			{Key: []byte("u42"), Value: []byte("hello"), Timestamp: 1_700_000_000_000},
		},
	}

	req := buildProduceRequestBody(t, "orders", []byte("u42"), batch)

	resp1, err := handler(req)
	if err != nil {
		t.Fatalf("handler() error = %v", err)
	}
	partitionID1, offset1 := decodeProduceResponse(t, resp1)

	resp2, err := handler(req)
	if err != nil {
		t.Fatalf("handler() error = %v", err)
	}
	partitionID2, offset2 := decodeProduceResponse(t, resp2)

	if partitionID1 != partitionID2 {
		t.Fatalf("same key routed to different partitions: %d vs %d", partitionID1, partitionID2)
	}
	if offset2 <= offset1 {
		t.Fatalf("second offset %d did not advance past first %d", offset2, offset1)
	}

	topic, _ := tm.GetTopic("orders")
	raw, err := topic.Partitions[partitionID1].Read(offset1)
	if err != nil {
		t.Fatalf("Read() error = %v", err)
	}

	decoded, err := protocol.DecodeRecordBatch(raw)
	if err != nil {
		t.Fatalf("DecodeRecordBatch() error = %v", err)
	}
	if string(decoded.Records[0].Value) != "hello" {
		t.Fatalf("got value %q, want %q", decoded.Records[0].Value, "hello")
	}
}

func TestProduceHandlerRejectsUnknownTopic(t *testing.T) {
	tm := NewTopicManager(t.TempDir())
	handler := ProduceHandler(tm)

	req := buildProduceRequestBody(t, "does-not-exist", nil, protocol.RecordBatch{})

	if _, err := handler(req); err == nil {
		t.Fatal("expected error for unknown topic, got nil")
	}
}

func TestProduceHandlerRejectsUndecodableBatch(t *testing.T) {
	tm := NewTopicManager(t.TempDir())
	if _, err := tm.CreateTopic("orders", 1); err != nil {
		t.Fatalf("CreateTopic() error = %v", err)
	}

	handler := ProduceHandler(tm)

	var buf bytes.Buffer
	protocol.WriteString(&buf, "orders")
	protocol.WriteBytes(&buf, nil)
	buf.Write([]byte{0x01}) // one garbage byte, nowhere near a valid batch

	if _, err := handler(buf.Bytes()); err == nil {
		t.Fatal("expected error for malformed batch, got nil")
	}
}

func decodeProduceResponse(t *testing.T, resp []byte) (partitionID int32, offset int64) {
	t.Helper()

	r := bytes.NewReader(resp)
	if err := binary.Read(r, binary.BigEndian, &partitionID); err != nil {
		t.Fatalf("read partition id: %v", err)
	}
	if err := binary.Read(r, binary.BigEndian, &offset); err != nil {
		t.Fatalf("read offset: %v", err)
	}
	return partitionID, offset
}
```

`TestProduceHandlerRejectsUndecodableBatch` is the test that proves Step 3's "validate before writing" claim actually holds — feed it one garbage byte, and it must fail before anything reaches `storage`.

---

# Running It

```bash
go test ./internal/broker/...
```

```text
ok  	github.com/khapu2906/goms/internal/broker	0.038s
```

```bash
go run ./cmd/broker
```

A client can now produce a real, durable, correctly-partitioned message using nothing but the pieces built across Chapters 1–10 — framing, dispatching, hashing, batching, and crash-safe storage, all meeting in one request.

---

# Exercises

## Exercise 1

Real Kafka's `ProduceRequest` includes an `acks` field (`0`, `1`, or `-1`/`all`) controlling how durable the write must be before the broker responds — `acks=0` doesn't even wait for the write to complete. Add an `Acks int16` field to our request and, for now, just validate it's a value we support (we'll give it real teeth in Chapter 17, once replicas exist to acknowledge from).

## Exercise 2

`ProduceHandler` currently returns a generic Go `error` on failure, which `Dispatcher.Dispatch` (Chapter 3) turns into a dropped connection. Design a proper `ProduceResponse` error path instead — an error code field in the response body, so a bad request (unknown topic) doesn't kill the whole connection the way it does today.

## Exercise 3

Extend the test suite with a **concurrent** produce test: spin up 50 goroutines all calling the same `ProduceHandler` closure against the same topic simultaneously, and confirm every resulting offset is unique and every batch is independently readable afterward. This is testing that Chapter 4's per-log mutex and Chapter 8's atomic round-robin counter actually hold up under real concurrency, not just sequential calls.

---

# Summary

By completing this chapter, you have learned:

* how to bind a stateful handler into a stateless function-type interface using a closure;
* why validating untrusted input before it reaches a durability boundary matters more than validating after;
* how to revise an earlier design decision (API key numbering) cleanly once real requirements are known;
* how six previously-isolated, independently-tested packages compose into one working request, with no package needing to know more than its own job.

---

# What's Next?

We can write. We still can't read anything back over the wire — `partition.Read` only gets called from within our own tests.

**Chapter 11** implements the mirror image: Kafka's real `Fetch` request, wiring `storage` back out through `broker` and `network` to an actual consumer.

---
