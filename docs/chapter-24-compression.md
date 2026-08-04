# Chapter 24 — Compression

> *"Every byte compression removes is a byte that never has to be written, replicated, or fetched."*

---

# Goal

Chapters 22 and 23 reduced *how expensively* we move bytes (fewer allocations, fewer copies). This chapter reduces *how many bytes there are to move* in the first place: pluggable compression for record batches, trading CPU time for disk space, replication bandwidth, and network throughput.

The interesting design result of this chapter is almost more important than the codec itself: once it's wired in correctly, **nothing else in this codebase needs to know compression exists.** Storage, replication, the dispatcher, `Produce`, `Fetch` — every one of them already treats a `RecordBatch`'s encoded bytes as opaque. That's not luck; it's the payoff of every earlier chapter's layering discipline.

```text
Producer encodes + compresses  →  Broker stores/replicates opaque bytes  →  Consumer decodes + decompresses
       (only place compression happens)      (never touches compression)        (only other place)
```

---

# Learning Objectives

By the end of this chapter, you will understand:

* Why compression belongs at the **batch** level, not per-message — and why batching (Chapter 9) is what makes compression worthwhile at all
* A pluggable codec design using a small Go interface, so adding a new compression algorithm never requires touching encode/decode logic
* Why compression should be **adaptive** — compressing small or already-dense data can make it *larger*, not smaller
* Why this feature required zero changes to `storage`, `broker`'s replication path, or the dispatcher — and what that tells you about the layering built up over the last 23 chapters

---

# Why Batch-Level, Not Per-Message

Compression works by finding and eliminating redundancy. A single small message — say, `{"user":"u42","action":"click"}` — has almost no internal redundancy to exploit; compressing it alone can easily produce *more* bytes than the original (compression formats have fixed per-blob overhead: headers, tables, a trailer).

A **batch** of a hundred similar messages, on the other hand, is full of redundancy — repeated field names, similar structure, similar value ranges — and compressing the whole batch as one blob lets the compressor exploit all of it at once. This is exactly why Chapter 9 built batching before this chapter needed it: compression is essentially free value on top of a decision we'd already made for throughput reasons.

---

# Part 2 — Implementation

## Step 1 — A Pluggable Codec Interface

```text
internal/protocol/codec.go
```

```go
package protocol

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
)

type Codec byte

const (
	CodecNone Codec = 0
	CodecGzip Codec = 1
)

type Compressor interface {
	Code() Codec
	Compress(data []byte) ([]byte, error)
	Decompress(data []byte) ([]byte, error)
}

var codecs = map[Codec]Compressor{}

func RegisterCodec(c Compressor) {
	codecs[c.Code()] = c
}

func compressorFor(codec Codec) (Compressor, bool) {
	c, ok := codecs[codec]
	return c, ok
}

type gzipCompressor struct{}

func (gzipCompressor) Code() Codec { return CodecGzip }

func (gzipCompressor) Compress(data []byte) ([]byte, error) {
	var buf bytes.Buffer

	w := gzip.NewWriter(&buf)
	if _, err := w.Write(data); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

func (gzipCompressor) Decompress(data []byte) ([]byte, error) {
	r, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("protocol: gzip: %w", err)
	}
	defer r.Close()

	return io.ReadAll(r)
}

func init() {
	RegisterCodec(gzipCompressor{})
}
```

We use `compress/gzip` specifically because it's the general-purpose option available in Go's standard library — real Kafka defaults to faster, higher-ratio codecs like `zstd` and `lz4`, but those live outside the standard library, which our project's first principle (Chapter 1's README, principle #1) rules out. The `Compressor` interface is designed so that constraint could be relaxed later without touching a single line of `EncodeRecordBatchWithCodec`: adding `zstd` support would mean writing one new type and calling `RegisterCodec`, nothing more.

## Step 2 — Extend the Batch Format With a Codec Byte

```text
internal/protocol/record_batch.go — revised
```

```go
func EncodeRecordBatch(batch RecordBatch) []byte {
	encoded, _ := EncodeRecordBatchWithCodec(batch, CodecNone)
	return encoded
}

func EncodeRecordBatchWithCodec(batch RecordBatch, codec Codec) ([]byte, error) {
	var body bytes.Buffer
	for _, rec := range batch.Records {
		encodeRecord(&body, rec, batch.BaseTimestamp)
	}
	payload := body.Bytes()

	if codec != CodecNone {
		compressor, ok := compressorFor(codec)
		if !ok {
			return nil, fmt.Errorf("protocol: unknown codec %d", codec)
		}
		compressed, err := compressor.Compress(payload)
		if err != nil {
			return nil, fmt.Errorf("protocol: compress: %w", err)
		}
		payload = compressed
	}

	var buf bytes.Buffer

	var tsBuf [8]byte
	binary.BigEndian.PutUint64(tsBuf[:], uint64(batch.BaseTimestamp))
	buf.Write(tsBuf[:])

	buf.WriteByte(byte(codec))

	var countBuf [4]byte
	binary.BigEndian.PutUint32(countBuf[:], uint32(len(batch.Records)))
	buf.Write(countBuf[:])

	buf.Write(payload)

	return buf.Bytes(), nil
}
```

`EncodeRecordBatch` (Chapter 9's original signature) becomes a one-line convenience wrapper — every existing call site across `ProduceHandler`, `FetchHandler`, tests, and the consumer keeps compiling unchanged.

```go
func DecodeRecordBatch(data []byte) (RecordBatch, error) {
	r := bytes.NewReader(data)
	var batch RecordBatch

	var tsBuf [8]byte
	if _, err := io.ReadFull(r, tsBuf[:]); err != nil {
		return batch, fmt.Errorf("protocol: read base timestamp: %w", err)
	}
	batch.BaseTimestamp = int64(binary.BigEndian.Uint64(tsBuf[:]))

	codecByte, err := r.ReadByte()
	if err != nil {
		return batch, fmt.Errorf("protocol: read codec: %w", err)
	}
	codec := Codec(codecByte)

	var countBuf [4]byte
	if _, err := io.ReadFull(r, countBuf[:]); err != nil {
		return batch, fmt.Errorf("protocol: read record count: %w", err)
	}
	count := binary.BigEndian.Uint32(countBuf[:])

	payload := make([]byte, r.Len())
	if _, err := io.ReadFull(r, payload); err != nil {
		return batch, fmt.Errorf("protocol: read payload: %w", err)
	}

	if codec != CodecNone {
		compressor, ok := compressorFor(codec)
		if !ok {
			return batch, fmt.Errorf("protocol: unknown codec %d", codec)
		}
		payload, err = compressor.Decompress(payload)
		if err != nil {
			return batch, fmt.Errorf("protocol: decompress: %w", err)
		}
	}

	pr := bytes.NewReader(payload)
	batch.Records = make([]Record, 0, count)

	for i := uint32(0); i < count; i++ {
		rec, err := decodeRecord(pr, batch.BaseTimestamp)
		if err != nil {
			return batch, fmt.Errorf("protocol: decode record %d: %w", i, err)
		}
		batch.Records = append(batch.Records, rec)
	}

	return batch, nil
}
```

`DecodeRecordBatch` fully decompresses into a plain `[]byte` first, then decodes records from that with the exact same `decodeRecord` logic Chapter 9 already wrote — no changes needed there either. Decompressing eagerly, rather than streaming record-by-record through a `gzip.Reader`, is a deliberate simplicity choice: our batches are message-sized, not gigabyte-sized, so holding one fully decompressed copy in memory briefly is a fine tradeoff for a much simpler implementation.

## Step 3 — Compress Adaptively

Compressing a batch that's already small or has little redundancy can make it *larger* — gzip's own header and trailer have fixed overhead. The producer-side encoding logic should measure, not assume:

```go
// This lives on the producer side — the broker never encodes a batch, it
// only stores and forwards whatever bytes the producer already sent.

func EncodeRecordBatchAdaptive(batch RecordBatch) ([]byte, error) {
	uncompressed, err := EncodeRecordBatchWithCodec(batch, CodecNone)
	if err != nil {
		return nil, err
	}

	if len(batch.Records) == 0 {
		return uncompressed, nil
	}

	compressed, err := EncodeRecordBatchWithCodec(batch, CodecGzip)
	if err != nil {
		return uncompressed, nil // compression failing shouldn't block producing
	}

	if len(compressed) < len(uncompressed) {
		return compressed, nil
	}
	return uncompressed, nil
}
```

This is genuinely important, not a nicety: real Kafka producers make exactly this kind of size comparison (or a heuristic approximation of it) rather than unconditionally compressing everything — always-compress would occasionally make small, latency-sensitive messages both bigger *and* slower to produce, for no benefit at all.

---

# Why Nothing Else Changed

It's worth stating explicitly what did **not** need to change for this chapter:

* `storage.Log` (Chapter 4/6) — checksums and stores whatever bytes `Partition.Append` hands it; a compressed batch is just a different sequence of bytes to it, exactly as opaque as an uncompressed one.
* `ReplicationManager` (Chapter 16) — copies raw batch frames verbatim from leader to follower; it never calls `DecodeRecordBatch` at all, so compressed batches replicate identically to uncompressed ones, no special-casing required.
* `ProduceHandler`/`FetchHandler` (Chapters 10, 11, 17) — `ProduceHandler` calls `DecodeRecordBatch` purely to validate the batch decodes cleanly before persisting it; that validation now transparently exercises decompression too, with the exact same code path.

This is the reward for Chapter 3's original decision to keep `network` ignorant of `broker`, and `broker` ignorant of `protocol`'s internals: a change that touches "how bytes are encoded" stayed entirely inside `protocol`, and every layer above it kept working without modification.

---

# Testing

```text
internal/protocol/codec_test.go
```

```go
package protocol

import (
	"strings"
	"testing"
)

func TestEncodeDecodeWithGzipRoundTrips(t *testing.T) {
	batch := RecordBatch{
		BaseTimestamp: 1_700_000_000_000,
		Records: []Record{
			{Key: []byte("u1"), Value: []byte(strings.Repeat("hello world ", 50)), Timestamp: 1_700_000_000_000},
		},
	}

	encoded, err := EncodeRecordBatchWithCodec(batch, CodecGzip)
	if err != nil {
		t.Fatalf("EncodeRecordBatchWithCodec() error = %v", err)
	}

	decoded, err := DecodeRecordBatch(encoded)
	if err != nil {
		t.Fatalf("DecodeRecordBatch() error = %v", err)
	}

	if string(decoded.Records[0].Value) != string(batch.Records[0].Value) {
		t.Fatal("decoded value does not match original after gzip round trip")
	}
}

func TestAdaptiveCompressionShrinksRepetitiveBatches(t *testing.T) {
	records := make([]Record, 100)
	for i := range records {
		records[i] = Record{Value: []byte(strings.Repeat("repeated-payload-", 20))}
	}
	batch := RecordBatch{Records: records}

	uncompressed, _ := EncodeRecordBatchWithCodec(batch, CodecNone)
	adaptive, err := EncodeRecordBatchAdaptive(batch)
	if err != nil {
		t.Fatalf("EncodeRecordBatchAdaptive() error = %v", err)
	}

	if len(adaptive) >= len(uncompressed) {
		t.Fatalf("adaptive encoding (%d bytes) did not beat uncompressed (%d bytes) for highly repetitive data", len(adaptive), len(uncompressed))
	}

	decoded, err := DecodeRecordBatch(adaptive)
	if err != nil {
		t.Fatalf("DecodeRecordBatch() error = %v", err)
	}
	if len(decoded.Records) != len(records) {
		t.Fatalf("got %d records back, want %d", len(decoded.Records), len(records))
	}
}

func TestAdaptiveCompressionFallsBackForTinyBatches(t *testing.T) {
	batch := RecordBatch{Records: []Record{{Value: []byte("x")}}}

	uncompressed, _ := EncodeRecordBatchWithCodec(batch, CodecNone)
	adaptive, err := EncodeRecordBatchAdaptive(batch)
	if err != nil {
		t.Fatalf("EncodeRecordBatchAdaptive() error = %v", err)
	}

	if len(adaptive) != len(uncompressed) {
		t.Fatalf("expected adaptive encoding to fall back to uncompressed for a tiny batch, got %d bytes vs uncompressed %d", len(adaptive), len(uncompressed))
	}
}
```

`TestAdaptiveCompressionFallsBackForTinyBatches` is the test that proves the "measure, don't assume" claim: a single one-byte record should never come out of `EncodeRecordBatchAdaptive` larger (or even just needlessly gzip-wrapped) than the plain uncompressed form.

---

# Benchmarking Size and Speed

```bash
go test -bench=. -benchmem ./internal/protocol/...
```

Write two benchmarks — one over a repetitive, compression-friendly batch, one over a batch of effectively random bytes — and compare both `ns/op` (compression costs CPU time) and the actual encoded byte length (which `testing.B` doesn't report directly, so log it once via `b.Logf` rather than trying to force it into the benchmark table). The repetitive case should show a clear size win at a real CPU cost; the random case should show `EncodeRecordBatchAdaptive` correctly declining to compress at all.

---

# Exercises

## Exercise 1

Add a second codec — `compress/flate` (raw DEFLATE, no gzip header/trailer/checksum overhead) — as `CodecDeflate`. Compare its output size against `CodecGzip` for the same repetitive test batch from this chapter. Since gzip is literally DEFLATE plus a small fixed header and a CRC32 trailer, how much of gzip's overhead do you expect flate to save on a *small* batch versus a *large* one?

## Exercise 2

`EncodeRecordBatchAdaptive` always tries `CodecGzip` specifically. Generalize it to `EncodeRecordBatchBestOf(batch RecordBatch, candidates []Codec) ([]byte, error)`, trying every candidate codec and keeping whichever result is smallest (including `CodecNone` as an implicit candidate).

## Exercise 3

Compression happens synchronously inside whatever call site builds the batch — for a producer sending very large batches, that's real latency added to every produce call. Sketch (comments are fine) how you'd overlap compression with network I/O for a producer sending many batches back to back, without breaking correlation ID ordering (Chapter 3) between requests.

---

# Summary

By completing this chapter, you have learned:

* why compression belongs at the batch level, and why Chapter 9's batching decision made this chapter nearly free to add;
* how to design a pluggable codec using a small interface plus a registry, so new algorithms never require touching encode/decode logic;
* why adaptive, measured compression (try it, keep it only if it actually helped) is the correct default, not unconditional compression;
* how well-layered code (Chapters 1–21's discipline about what each package is allowed to know) let this entire feature land without a single change to storage, replication, or dispatch logic.

---

# What's Next?

**Phase 7 (Performance) is complete.** Every major subsystem — networking, storage, the broker domain, consumers, clustering, consensus, and now performance — has been built, tested, and reasoned about individually.

**Chapter 25**, the final chapter, puts all of it together at once: standing up a real three-node cluster, running the exact benchmark methodology the project's founding principles called for back in Chapter 1 — 1,000 through 1,000,000 messages, measuring latency — and reflecting on the series as a whole.

---
