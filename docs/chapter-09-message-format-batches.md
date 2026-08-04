# Chapter 9 — Message Format & Batches

> *"A message with no key and no timestamp isn't a message. It's a byte slice with delusions."*

---

# Goal

Every layer we've built so far treats a message as an anonymous `[]byte`. That was the right call while we were building plumbing (framing, dispatching, storage) — but a real message has structure: a **key** (for partition routing, Chapter 8, and eventually compaction), a **value** (the actual payload), and a **timestamp**.

This chapter gives messages that structure, and introduces **batching**: grouping several records into one write, the same way Kafka's real producers do, for a very concrete reason — fewer syscalls and fewer `fsync` calls per message, without weakening Chapter 6's durability guarantees at all.

```text
One Append() call to storage, containing a whole RecordBatch:

+------------------------------------------------+
| Base Timestamp                                  |
| Record Count                                     |
+------------------------------------------------+
| Record 0: key, value, Δtimestamp                 |
| Record 1: key, value, Δtimestamp                 |
| Record 2: key, value, Δtimestamp                 |
+------------------------------------------------+
```

---

# Learning Objectives

By the end of this chapter, you will understand:

* Why real producers batch messages instead of sending (and fsyncing) one at a time
* Varint encoding: what it is, and why it makes small numbers cheaper to store than fixed-width integers
* Delta encoding: storing "how far from a base value" instead of the full value — the same trick Chapter 5's sparse index used for offsets, now applied to timestamps
* `encoding/binary`'s `PutUvarint` / `PutVarint` / `ReadUvarint` / `ReadVarint`
* Why a `RecordBatch`, once encoded, is just another opaque `[]byte` as far as `storage.Log` is concerned

---

# Why Batch at All?

Chapter 4's `Log.Append` calls `Sync()` after every single write, for durability. That's correct, but it means: **one message, one `fsync`**. `fsync` is one of the more expensive things you can ask a disk to do — it's the throughput ceiling of everything we've built so far.

If a producer has 100 messages ready to send *right now*, encoding them as **one `RecordBatch`** and appending it as **one call** to `storage.Log.Append` means **one `fsync`** for all 100 messages, not 100. This is the single biggest lever real Kafka producers have for throughput, and it costs us nothing in durability: the whole batch is either fully durable after `Append` returns, or (per Chapter 6) fully discarded on recovery if it was torn mid-write. There's no partial-batch state to worry about.

---

# Varint Encoding

Every integer we've encoded so far (`uint32` lengths, `int32` correlation IDs) has used a **fixed width** — 4 bytes, whether the value is `1` or `4,000,000,000`. That's wasteful for small, common values like key/value lengths, which are usually tiny.

A **varint** uses a variable number of bytes: small values take 1 byte, larger values take more, up to a defined maximum. Each byte uses its top bit as a "continuation flag" — 1 means "more bytes follow," 0 means "this is the last byte":

```text
Value 3:            0000_0011                          → 1 byte
Value 300:          1010_1100 0000_0010                 → 2 bytes
                     ↑ continuation bit set    ↑ no more bytes
```

Go's standard library implements this directly — `encoding/binary.PutUvarint` / `Uvarint` for unsigned values, `PutVarint` / `Varint` for signed values (using zigzag encoding under the hood, so small negative numbers stay small too). We don't need to implement the bit-twiddling ourselves.

For a batch of small key/value pairs — the overwhelmingly common case — this can meaningfully shrink the on-disk size compared to fixed-width lengths.

---

# Delta Encoding (Again)

Chapter 5's sparse index didn't store absolute offsets for every entry — it stored offsets *relative to the segment's base offset*, because the deltas are almost always smaller numbers than the absolute values, and varint-style savings compound when values are small.

We apply the same trick here to timestamps. A `RecordBatch` stores one absolute `BaseTimestamp`, and every individual record stores only the **delta** from that base — usually a tiny number, since all the records in one batch were produced within milliseconds of each other:

```text
BaseTimestamp: 1735689600000

Record 0: Δ = 0     (produced at exactly the base time)
Record 1: Δ = 2      (2ms later)
Record 2: Δ = 5      (5ms after base)
```

Encoded as varints, these deltas cost 1 byte each instead of the 8 bytes a full `int64` timestamp would need.

---

# Part 2 — Implementation

## Step 1 — Define Record and RecordBatch

```text
internal/protocol/record.go
```

```go
package protocol

type Record struct {
	Key       []byte
	Value     []byte
	Timestamp int64 // Unix millis
}

type RecordBatch struct {
	BaseTimestamp int64
	Records       []Record
}
```

## Step 2 — Encode

```text
internal/protocol/record_batch.go
```

```go
package protocol

import (
	"bytes"
	"encoding/binary"
)

func EncodeRecordBatch(batch RecordBatch) []byte {
	var buf bytes.Buffer

	var tsBuf [8]byte
	binary.BigEndian.PutUint64(tsBuf[:], uint64(batch.BaseTimestamp))
	buf.Write(tsBuf[:])

	var countBuf [4]byte
	binary.BigEndian.PutUint32(countBuf[:], uint32(len(batch.Records)))
	buf.Write(countBuf[:])

	for _, rec := range batch.Records {
		encodeRecord(&buf, rec, batch.BaseTimestamp)
	}

	return buf.Bytes()
}

func encodeRecord(buf *bytes.Buffer, rec Record, baseTimestamp int64) {
	writeVarintBytes(buf, rec.Key)
	writeVarintBytes(buf, rec.Value)

	var tsBuf [binary.MaxVarintLen64]byte
	n := binary.PutVarint(tsBuf[:], rec.Timestamp-baseTimestamp)
	buf.Write(tsBuf[:n])
}

func writeVarintBytes(buf *bytes.Buffer, data []byte) {
	var lenBuf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(lenBuf[:], uint64(len(data)))
	buf.Write(lenBuf[:n])
	buf.Write(data)
}
```

We keep `BaseTimestamp` and the record count as fixed-width fields — they're structural, not per-record, so there's nothing to save by making them variable-width, and fixed offsets make the batch header trivial to read without any decoding logic.

## Step 3 — Decode

```go
package protocol

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
)

func DecodeRecordBatch(data []byte) (RecordBatch, error) {
	r := bytes.NewReader(data)

	var batch RecordBatch

	var tsBuf [8]byte
	if _, err := io.ReadFull(r, tsBuf[:]); err != nil {
		return batch, fmt.Errorf("protocol: read base timestamp: %w", err)
	}
	batch.BaseTimestamp = int64(binary.BigEndian.Uint64(tsBuf[:]))

	var countBuf [4]byte
	if _, err := io.ReadFull(r, countBuf[:]); err != nil {
		return batch, fmt.Errorf("protocol: read record count: %w", err)
	}
	count := binary.BigEndian.Uint32(countBuf[:])

	batch.Records = make([]Record, 0, count)

	for i := uint32(0); i < count; i++ {
		rec, err := decodeRecord(r, batch.BaseTimestamp)
		if err != nil {
			return batch, fmt.Errorf("protocol: decode record %d: %w", i, err)
		}
		batch.Records = append(batch.Records, rec)
	}

	return batch, nil
}

func decodeRecord(r *bytes.Reader, baseTimestamp int64) (Record, error) {
	key, err := readVarintBytes(r)
	if err != nil {
		return Record{}, fmt.Errorf("read key: %w", err)
	}

	value, err := readVarintBytes(r)
	if err != nil {
		return Record{}, fmt.Errorf("read value: %w", err)
	}

	delta, err := binary.ReadVarint(r)
	if err != nil {
		return Record{}, fmt.Errorf("read timestamp delta: %w", err)
	}

	return Record{Key: key, Value: value, Timestamp: baseTimestamp + delta}, nil
}

func readVarintBytes(r *bytes.Reader) ([]byte, error) {
	length, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, err
	}

	buf := make([]byte, length)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}

	return buf, nil
}
```

`binary.ReadUvarint` and `binary.ReadVarint` both need an `io.ByteReader` (something with a `ReadByte() (byte, error)` method), which is exactly why `decodeRecord` and `readVarintBytes` take a concrete `*bytes.Reader` instead of the more general `io.Reader` — `bytes.Reader` implements `ReadByte`; a plain `io.Reader` doesn't guarantee it.

## Step 4 — A Batch Is Just Bytes to Storage

This is the payoff for keeping `storage.Log` generic since Chapter 4: appending a whole batch needs **no changes** to the storage layer at all.

```go
batch := protocol.RecordBatch{
	BaseTimestamp: time.Now().UnixMilli(),
	Records: []protocol.Record{
		{Key: []byte("u42"), Value: []byte("order placed"), Timestamp: time.Now().UnixMilli()},
		{Key: []byte("u42"), Value: []byte("order shipped"), Timestamp: time.Now().UnixMilli() + 2},
	},
}

encoded := protocol.EncodeRecordBatch(batch)

partition := topic.Select([]byte("u42"))
offset, err := partition.Append(encoded) // one Append, one fsync, two messages
```

Reading it back is the mirror image: `partition.Read(offset)` returns the raw bytes, and `protocol.DecodeRecordBatch` turns them back into individual records.

## Step 5 — Round-Trip Tests

```text
internal/protocol/record_batch_test.go
```

```go
package protocol

import "testing"

func TestEncodeThenDecodeRecordBatch(t *testing.T) {
	want := RecordBatch{
		BaseTimestamp: 1_700_000_000_000,
		Records: []Record{
			{Key: []byte("u42"), Value: []byte("order placed"), Timestamp: 1_700_000_000_000},
			{Key: []byte("u42"), Value: []byte("order shipped"), Timestamp: 1_700_000_000_050},
			{Key: nil, Value: []byte("no key at all"), Timestamp: 1_700_000_000_099},
		},
	}

	encoded := EncodeRecordBatch(want)

	got, err := DecodeRecordBatch(encoded)
	if err != nil {
		t.Fatalf("DecodeRecordBatch() error = %v", err)
	}

	if got.BaseTimestamp != want.BaseTimestamp {
		t.Fatalf("base timestamp = %d, want %d", got.BaseTimestamp, want.BaseTimestamp)
	}

	if len(got.Records) != len(want.Records) {
		t.Fatalf("got %d records, want %d", len(got.Records), len(want.Records))
	}

	for i := range want.Records {
		if string(got.Records[i].Key) != string(want.Records[i].Key) {
			t.Errorf("record %d: key = %q, want %q", i, got.Records[i].Key, want.Records[i].Key)
		}
		if string(got.Records[i].Value) != string(want.Records[i].Value) {
			t.Errorf("record %d: value = %q, want %q", i, got.Records[i].Value, want.Records[i].Value)
		}
		if got.Records[i].Timestamp != want.Records[i].Timestamp {
			t.Errorf("record %d: timestamp = %d, want %d", i, got.Records[i].Timestamp, want.Records[i].Timestamp)
		}
	}
}

func TestEncodeEmptyBatch(t *testing.T) {
	got, err := DecodeRecordBatch(EncodeRecordBatch(RecordBatch{BaseTimestamp: 0}))
	if err != nil {
		t.Fatalf("DecodeRecordBatch() error = %v", err)
	}
	if len(got.Records) != 0 {
		t.Fatalf("got %d records, want 0", len(got.Records))
	}
}

func TestVarintShrinksSmallLengths(t *testing.T) {
	batch := RecordBatch{
		Records: []Record{
			{Key: []byte("k"), Value: []byte("v")}, // tiny key/value
		},
	}

	encoded := EncodeRecordBatch(batch)

	// 8 (base ts) + 4 (count) + 1 (key len varint) + 1 (key) + 1 (value len
	// varint) + 1 (value) + 1 (timestamp delta varint) = 17 bytes.
	// A fixed-width uint32-length encoding of the same record would need
	// 8 + 4 + 4 + 1 + 4 + 1 + 8 = 30 bytes.
	if len(encoded) != 17 {
		t.Fatalf("encoded length = %d, want 17 (varint should beat fixed-width here)", len(encoded))
	}
}
```

`TestVarintShrinksSmallLengths` is the test worth pausing on — it's not just checking round-trip correctness, it's asserting the *actual byte savings* varint encoding promised us, with the fixed-width comparison spelled out in the comment.

---

# Running It

```bash
go test ./internal/protocol/...
```

```text
ok  	github.com/khapu2906/goms/internal/protocol	0.018s
```

---

# Deep Dive — What Real Kafka's RecordBatch Adds

Our `RecordBatch` is deliberately minimal. Real Kafka's `RecordBatch` (the format introduced in Kafka 0.11, replacing the older per-message "message set" format) adds several fields we're intentionally deferring:

* **A CRC32 over the whole batch** — the same integrity idea from Chapter 6, applied at the batch level instead of (or in addition to) the storage layer's per-record checksum.
* **A compression codec bit** in an attributes field — gzip/snappy/lz4/zstd, applied to the whole batch at once (batching messages first, *then* compressing, is what makes compression worthwhile — Chapter 24).
| **A producer ID and sequence number** — the foundation of Kafka's idempotent/exactly-once producer guarantees, ensuring a retried produce request can't duplicate a batch. Out of scope for this book, but worth knowing exists.

We're not implementing any of these yet — each has a real prerequisite chapter (compression needs Chapter 24; idempotence needs a producer session concept we never build). Keeping our format minimal for now means Chapter 10 can focus entirely on wiring, not on cryptographic bookkeeping.

---

# Exercises

## Exercise 1

Add an optional `Headers map[string]string` field to `Record` (real Kafka supports arbitrary key-value headers per message, for tracing/metadata). Encode it as a varint count followed by varint-length-prefixed key/value string pairs.

## Exercise 2

Write a benchmark comparing appending 100 individual 50-byte messages as 100 separate `storage.Log.Append` calls versus appending them as one `RecordBatch`. Measure wall-clock time, not just allocations — the difference should be dominated by `fsync` count, not CPU.

## Exercise 3

Our checksum (Chapter 6) is per on-disk record — and since a whole encoded `RecordBatch` is stored as **one** record, that means one checksum protects the entire batch already. Confirm this by writing a test that corrupts a single byte inside a multi-record batch and checking that `storage.Log.ReadAt` rejects the *whole* batch, not just the affected record. Is losing an entire batch to one bad byte an acceptable tradeoff? What would you need to change to make corruption recovery more granular?

---

# Summary

By completing this chapter, you have learned:

* why batching amortizes the cost of durable writes (fewer `fsync` calls, not weaker durability);
* what varint encoding is and why it shrinks small, common values;
* delta encoding, applied to timestamps the same way Chapter 5 applied it to offsets;
* how to use `encoding/binary`'s varint functions correctly, including the `io.ByteReader` requirement;
* why a well-designed storage layer (Chapter 4) doesn't need to change at all when the *meaning* of the bytes it stores gets richer.

---

# What's Next?

We can encode a batch, and we can append raw bytes to a partition — but nothing on the wire actually does this yet. There's no `Produce` API.

**Chapter 10** wires `broker.Dispatcher` (Chapter 3) to `broker.Partition` (Chapter 8) to `protocol.RecordBatch` (this chapter), and implements Kafka's real `Produce` request end to end.

---
