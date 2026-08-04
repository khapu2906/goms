# Chapter 23 — mmap & Vectored I/O

> *"The fastest way to serve a byte is to never let it visit your process's memory at all."*

---

# Goal

Chapter 22 reduced *allocation* on the `Produce`/`Fetch` hot path, but every byte still travels: disk → kernel page cache → our Go process's memory → kernel socket buffer → network. This chapter removes one of those hops in each direction: **memory-mapping** the sparse index (Chapter 5) so lookups need no `read()` syscalls at all, and **`sendfile`-based serving** for `Fetch` so the bulk of a response's bytes move straight from the page cache to the socket, never entering our process's memory.

```text
Before:  disk → read() → Go []byte → response buffer → write() → socket
After:   disk → page cache ─────── sendfile() ──────────────────→ socket
                                (Go process never touches these bytes)
```

---

# Learning Objectives

By the end of this chapter, you will understand:

* `mmap`: mapping a file directly into your process's address space, so reads and writes are memory accesses, not syscalls
* Why real systems pre-allocate an mmap'd file to a fixed capacity, rather than remapping on every growth
* `sendfile`: how the kernel can copy bytes from one file descriptor to another without ever copying them into userspace
* Why Go's `io.Copy` can trigger `sendfile` automatically, and what conditions have to hold for that to happen
* A genuine, deliberate tradeoff this chapter introduces: skipping Chapter 6's per-read checksum verification on the zero-copy path, and why that's defensible

---

# Part 1 — Memory-Mapping the Index

## Why the Index, Not the Log

Chapter 5's `Index` currently does two separate things on every append: write to a `bufio.Writer`, and append to an in-memory `[]indexEntry` slice — effectively keeping the data twice, once on disk and once deserialized in Go memory. A memory-mapped file collapses that into one: the mapped bytes **are** the data structure. No deserialization step, no separate in-memory copy to keep in sync.

We map the index, not the log, deliberately. The log's records are checksummed (Chapter 6) and read as opaque byte payloads of varying size — not naturally suited to being treated as an addressable array. The index is exactly the opposite: small, fixed-width (8-byte) entries, read constantly (every single `Read` call does a `Lookup`), and never needing payload interpretation. This is also what real Kafka actually does — its offset and time indexes are memory-mapped; the log segments themselves are not.

## Step 1 — Pre-Allocate and Map

```text
internal/storage/index.go — revised
```

```go
package storage

import (
	"encoding/binary"
	"fmt"
	"os"
	"syscall"
)

const indexMmapCapacity = 10 * 1024 * 1024 // 10 MB pre-allocated per index file

type Index struct {
	file *os.File
	data []byte // memory-mapped view, capacity indexMmapCapacity
	size int64  // logical size actually in use, a multiple of indexEntryWidth
}

func OpenIndex(path string) (*Index, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}

	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}

	idx := &Index{file: f, size: info.Size()}
	if err := idx.mmap(); err != nil {
		f.Close()
		return nil, err
	}

	return idx, nil
}

func (idx *Index) mmap() error {
	if err := idx.file.Truncate(indexMmapCapacity); err != nil {
		return err
	}

	data, err := syscall.Mmap(int(idx.file.Fd()), 0, indexMmapCapacity,
		syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		return fmt.Errorf("storage: mmap index: %w", err)
	}

	idx.data = data
	return nil
}
```

We `Truncate` the file up to the full capacity *before* mapping — `mmap` needs the file to already be at least as large as the mapped region. `Truncate` only ever extends a shorter file (it doesn't touch existing bytes), so any entries from a previous run are preserved exactly, and `idx.size` (read via `Stat` *before* the truncate) correctly reflects how much of that mapped region is actually meaningful data versus unused, pre-allocated space.

## Step 2 — Append and Lookup, Directly Against Mapped Memory

```go
func (idx *Index) Append(relativeOffset, position uint32) error {
	if idx.size+indexEntryWidth > indexMmapCapacity {
		return fmt.Errorf("storage: index full (capacity %d bytes)", indexMmapCapacity)
	}

	binary.BigEndian.PutUint32(idx.data[idx.size:idx.size+4], relativeOffset)
	binary.BigEndian.PutUint32(idx.data[idx.size+4:idx.size+8], position)

	idx.size += indexEntryWidth
	return nil
}

func (idx *Index) Lookup(relativeOffset uint32) (anchorOffset, position uint32, found bool) {
	n := int(idx.size / indexEntryWidth)
	if n == 0 {
		return 0, 0, false
	}

	lo, hi := 0, n-1
	best := -1

	for lo <= hi {
		mid := (lo + hi) / 2
		entryOffset := binary.BigEndian.Uint32(idx.data[mid*indexEntryWidth : mid*indexEntryWidth+4])

		if entryOffset <= relativeOffset {
			best = mid
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}

	if best == -1 {
		return 0, 0, false
	}

	base := best * indexEntryWidth
	return binary.BigEndian.Uint32(idx.data[base : base+4]),
		binary.BigEndian.Uint32(idx.data[base+4 : base+8]),
		true
}

func (idx *Index) Close() error {
	if err := syscall.Munmap(idx.data); err != nil {
		return err
	}
	if err := idx.file.Truncate(idx.size); err != nil { // shrink back to real size on disk
		return err
	}
	return idx.file.Close()
}
```

`Append` is now just two `binary.BigEndian.PutUint32` calls directly into a Go byte slice — no `Write` syscall at all. The kernel flushes the underlying dirty pages to disk on its own schedule (or when `Close`/an explicit `msync` forces it); this is the same lazy-write-back tradeoff Chapter 4's `Sync()`-per-write deliberately avoided for the log itself, made consciously here for the index instead, since losing the last few unflushed index entries is recoverable — Chapter 6's recovery scan can always rebuild missing tail entries from the log, which remains the actual source of truth.

`Close` truncates back down to `idx.size` before closing — otherwise the file would permanently occupy the full 10 MB on disk, even for a segment with only a handful of entries.

*(A portability note, honestly: `syscall.Mmap`/`Munmap` are POSIX-specific — this code builds on Linux, macOS, and BSD, but not natively on Windows, which needs a different API entirely. "Standard library only" doesn't mean "portable for free"; real systems that need Windows support typically gate this behind a build tag with a fallback implementation. We don't do that here, for scope.)*

---

# Part 2 — Zero-Copy Fetch Serving

## Finding Record Boundaries Without Reading Payloads

Serving a `Fetch` response via `sendfile` means the bulk payload bytes should never enter our process. But we still need to know **where a whole number of records ends** within `maxBytes`, to keep response framing correct for the client — and that means reading the small, fixed-size record *headers*, just never their payloads.

```go
// internal/storage/log.go — additions

// headerOnlyAdvance reads a record's header at pos (not its payload) and
// returns the record's total byte length and the position right after it.
func (l *Log) headerOnlyAdvance(pos int64) (recordLen int32, nextPos int64, err error) {
	header := make([]byte, recordHeaderWidth)
	if _, err := l.file.ReadAt(header, pos); err != nil {
		return 0, 0, err
	}

	length := binary.BigEndian.Uint32(header[0:4])
	total := int64(recordHeaderWidth) + int64(length)

	return int32(total), pos + total, nil
}
```

```go
// internal/storage/segment.go — additions

// PlanRead returns the byte range [start, end) in the segment's log file
// covering as many whole records as fit within maxBytes, starting at
// offset — without reading a single payload byte.
func (s *Segment) PlanRead(offset int64, maxBytes int32) (start, end int64, err error) {
	relative := uint32(offset - s.baseOffset)

	anchorOffset, position, found := s.index.Lookup(relative)
	if !found {
		anchorOffset, position = 0, 0
	}

	pos := int64(position)
	for i := uint32(0); i < relative-anchorOffset; i++ {
		_, next, err := s.log.headerOnlyAdvance(pos)
		if err != nil {
			return 0, 0, err
		}
		pos = next
	}

	start = pos
	var collected int32

	for collected < maxBytes {
		recordLen, next, err := s.log.headerOnlyAdvance(pos)
		if err != nil {
			break // reached the end of what's been written
		}
		pos = next
		collected += recordLen
	}

	return start, pos, nil
}
```

## Serving the Byte Range With `sendfile`

```text
internal/broker/fetch_sendfile.go
```

```go
package broker

import (
	"io"
	"net"
	"os"
)

// SendFetchZeroCopy streams [start, end) of a partition's active log file
// directly to conn, using a private file handle (never Chapter 4's shared,
// ReadAt-safe *os.File) so this doesn't interfere with concurrent readers.
func SendFetchZeroCopy(conn *net.TCPConn, logPath string, start, end int64) (int64, error) {
	f, err := os.Open(logPath)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	if _, err := f.Seek(start, io.SeekStart); err != nil {
		return 0, err
	}

	limited := &io.LimitedReader{R: f, N: end - start}
	return io.Copy(conn, limited)
}
```

`io.Copy(conn, limited)` is where the actual zero-copy trick happens, and it's worth being precise about *why*: `*net.TCPConn` implements `io.ReaderFrom`, and Go's `net` package special-cases the situation where the source is (or wraps) an `*os.File` — on Linux, this triggers the `sendfile(2)` syscall internally, moving bytes kernel-side, page cache straight to socket buffer, with no userspace copy at all. We get this by simply calling `io.Copy` correctly — no explicit `syscall.Sendfile` call needed, though it's happening underneath.

We deliberately open a **separate, private** `*os.File` for this, via a fresh `os.Open`, rather than reusing `Segment`'s existing file handle. `Seek` mutates a file handle's shared internal cursor (Chapter 4) — sharing that across concurrent zero-copy sends would reintroduce exactly the race Chapter 4's `ReadAt`-based design existed to avoid. A private handle per send is cheap (opening a file is fast) and keeps every concurrent send fully independent.

## The Tradeoff We're Making, On Purpose

`SendFetchZeroCopy` never checksums the bytes it sends — it can't, without reading them, which would defeat the entire point. This is a **deliberate** loss of Chapter 6's per-read integrity guarantee on this specific path, not an oversight, and it's worth being honest about rather than hand-waved:

* The data was checksummed once, when it was originally written (Chapter 6) and, if replicated, independently re-verified as it was written on each replica.
* Storage-medium corruption *after* a successful write (bit rot) would now go undetected on this path until something eventually reads the data through a checksummed path instead — Chapter 6's recovery scan, for instance, the next time this broker restarts.
* This is the same tradeoff real Kafka makes for exactly the same reason — its own high-throughput fetch path relies on `sendfile` and does not re-verify checksums per read for this reason.

If your workload's integrity requirements don't tolerate that gap, the correct answer is Chapter 22's pooled-buffer path, not this one — that's a genuine, workload-dependent choice, not a strictly-better-or-worse one.

---

# Testing

`PlanRead` is pure, deterministic logic — test it directly, no networking involved:

```text
internal/storage/plan_read_test.go
```

```go
package storage

import "testing"

func TestPlanReadCoversWholeRecordsOnly(t *testing.T) {
	dir := t.TempDir()

	seg, err := OpenSegment(dir, 0)
	if err != nil {
		t.Fatalf("OpenSegment() error = %v", err)
	}
	defer seg.Close()

	seg.Append([]byte("aaa"))
	seg.Append([]byte("bb"))
	seg.Append([]byte("c"))

	start, end, err := seg.PlanRead(0, 1<<20) // generous maxBytes: expect all 3 records
	if err != nil {
		t.Fatalf("PlanRead() error = %v", err)
	}
	if start != 0 {
		t.Fatalf("start = %d, want 0", start)
	}
	if got := end - start; got != seg.log.size {
		t.Fatalf("planned range covers %d bytes, want the full segment size %d", got, seg.log.size)
	}
}

func TestPlanReadStopsAtMaxBytesOnRecordBoundary(t *testing.T) {
	dir := t.TempDir()

	seg, err := OpenSegment(dir, 0)
	if err != nil {
		t.Fatalf("OpenSegment() error = %v", err)
	}
	defer seg.Close()

	seg.Append([]byte("aaaaaaaaaa")) // 10 bytes + 8-byte header = 18 bytes
	seg.Append([]byte("bbbbbbbbbb")) // another 18 bytes

	start, end, err := seg.PlanRead(0, 20) // enough for record 1 (18 bytes), not enough for both (36)
	if err != nil {
		t.Fatalf("PlanRead() error = %v", err)
	}

	if got := end - start; got != 18 {
		t.Fatalf("planned range = %d bytes, want exactly 18 (one whole record, never a partial one)", got)
	}
}
```

For `SendFetchZeroCopy`, a real `net.Listen` on loopback is the right level to test at — confirming the correct bytes arrive is what matters; asserting that `sendfile` specifically fired is an OS-level implementation detail not worth pinning a portable test to:

```go
func TestSendFetchZeroCopyDeliversExactBytes(t *testing.T) {
	dir := t.TempDir()
	seg, _ := OpenSegment(dir, 0)
	defer seg.Close()

	seg.Append([]byte("hello"))
	seg.Append([]byte("world"))

	start, end, _ := seg.PlanRead(0, 1<<20)

	listener, _ := net.Listen("tcp", "127.0.0.1:0")
	defer listener.Close()

	go func() {
		conn, _ := listener.Accept()
		defer conn.Close()
		SendFetchZeroCopy(conn.(*net.TCPConn), seg.logPath, start, end)
	}()

	client, _ := net.Dial("tcp", listener.Addr().String())
	defer client.Close()

	got := make([]byte, end-start)
	if _, err := io.ReadFull(client, got); err != nil {
		t.Fatalf("ReadFull() error = %v", err)
	}

	// We're checking the raw bytes match what's on disk, not decoding
	// them — SendFetchZeroCopy sends the framed on-disk records verbatim.
	want := make([]byte, end-start)
	seg.log.file.ReadAt(want, start)

	if string(got) != string(want) {
		t.Fatal("bytes received over the wire don't match the bytes on disk")
	}
}
```

---

# Running It

```bash
go test ./internal/storage/... ./internal/broker/...
```

```text
ok  	github.com/khapu2906/goms/internal/storage	0.061s
ok  	github.com/khapu2906/goms/internal/broker	0.734s
```

---

# Exercises

## Exercise 1

`indexMmapCapacity` is a hardcoded 10 MB. What happens, exactly, when a segment's sparse index would need more entries than that capacity allows (`Append` returns an error, above)? Given Chapter 5's `defaultMaxSegmentBytes` and `defaultIndexIntervalBytes`, calculate the worst-case number of index entries a single segment could produce, and confirm 10 MB has headroom — or fix the constants if it doesn't.

## Exercise 2

`SendFetchZeroCopy` opens a brand-new `*os.File` on every call. For a broker under heavy fetch load, that's a lot of `open`/`close` syscalls. Sketch a small pool of reusable, pre-opened file handles per active segment (careful: unlike Chapter 22's buffer pool, a pooled file handle's `Seek`-based position *is* shared mutable state — what has to be true about how you use one for pooling to be safe here?).

## Exercise 3

Add an integrity mode: a `Partition` config flag that, when set, falls back to the Chapter 6 checksummed read path instead of `SendFetchZeroCopy`, and write a test proving both paths return byte-identical results for the same request — so an operator can trade throughput for verification without the two code paths silently disagreeing.

---

# Summary

By completing this chapter, you have learned:

* how memory-mapping a file turns reads and writes into plain memory accesses instead of syscalls, and why pre-allocating capacity up front avoids needing to remap on growth;
* why a sparse, fixed-width index (Chapter 5) is a natural fit for `mmap`, while variable-length checksummed log records (Chapter 6) are not;
* how `sendfile`, triggered automatically by `io.Copy` under the right conditions, moves bytes from page cache to socket without ever entering process memory;
* why finding record boundaries for a zero-copy response only requires reading small headers, never payloads;
* a real, deliberate tradeoff — skipping per-read checksum verification for throughput — and specifically why that's defensible rather than merely convenient.

---

# What's Next?

We've reduced allocations (Chapter 22) and reduced copies (this chapter). The next lever is reducing the number of *bytes* that need to move at all.

**Chapter 24** adds pluggable compression for record batches — trading CPU for bandwidth and disk space, with the same "make the tradeoff explicit, don't hide it" honesty this chapter tried to model.

---
