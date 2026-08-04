# Chapter 6 — Crash Recovery

> *"Sync() tells you a write reached the disk. It says nothing about the write before it."*

---

# Goal

Chapters 4 and 5 assumed every `Write` either fully completes or the process is still alive to know it didn't. Real machines don't cooperate: power fails, the OS OOM-killer strikes, `kill -9` happens mid-syscall. When that happens **during** a record's write — after the 8-byte header lands but before the payload finishes, say — the log file is left with a **torn write**: a record that looks like it exists but isn't actually complete or correct.

This chapter makes our storage layer detect that and recover cleanly on the next startup, instead of crashing on read or silently returning garbage.

```text
Before crash:            [rec0][rec1][rec2][rec3 -- torn, only half written]
                                                    ^
                                          process dies here

On next Open():          [rec0][rec1][rec2]  ← truncated back to last valid record
```

---

# Learning Objectives

By the end of this chapter, you will understand:

* What a "torn write" is and why `fsync` doesn't fully prevent it
* How to add per-record integrity checking with `hash/crc32`
* The WAL (write-ahead log) recovery pattern: replay from the start, stop at the first sign of trouble, discard everything after
* Why `file.Truncate()` is the right tool for discarding a corrupt tail
* The difference between "detecting corruption" and "recovering from it" — and why our recovery strategy is deliberately lossy

---

# What "Torn Write" Actually Means

A single `Write()` call for an 8-byte header plus a 200-byte payload isn't one atomic operation from the OS's point of view. It can be split across multiple underlying writes, buffered in the page cache, and flushed to physical disk at different times. If the process is killed (or the machine loses power) partway through, you can end up with any of these states on disk:

* The full header, zero payload bytes.
* The full header, a partial payload.
* Nothing at all (never made it out of the page cache).

Chapter 4's `Sync()`-after-every-`Append()` guarantees that once `Append` **returns successfully**, that record is durable. It says nothing about a crash **during** the write that hadn't returned yet. That in-flight record is exactly the torn write we need to detect.

---

# Adding a Checksum

Detecting "this record is incomplete" is easy — the file is just shorter than the header claims. Detecting "this record is complete but *wrong*" (a torn write that happened to leave a full-length but garbled payload, or plain bit rot on the storage medium) needs something stronger: a **checksum**.

We extend every record's on-disk header with a CRC32 of the payload:

```text
+------------------+
| Length   (uint32)|
+------------------+
| CRC32    (uint32)|
+------------------+
| Payload           |
+------------------+
```

`hash/crc32` is standard library, fast (hardware-accelerated on most modern CPUs via SSE4.2/ARMv8 instructions when available), and more than sufficient for detecting accidental corruption — this is not a cryptographic guarantee against a malicious actor, just a way to notice "these bytes aren't what we wrote."

---

# The Recovery Algorithm

On every `Open()`, before accepting any new writes, we **replay the entire log from the start**, verifying each record. The moment something doesn't check out — a truncated header, a payload shorter than the length field claims, or a checksum mismatch — we stop and treat everything from that point onward as garbage:

```text
pos = 0
while pos < file size:
    read 8-byte header at pos
        if fewer than 8 bytes available → STOP (torn header)
    length, wantCRC = decode(header)
    if pos + 8 + length > file size → STOP (torn payload)
    read `length` bytes at pos+8
    if crc32(payload) != wantCRC → STOP (corrupt payload)
    pos = pos + 8 + length   # this record is good, move to the next

truncate file to `pos`
```

This is the same pattern real write-ahead logs (databases, Kafka included) use: the log is the source of truth, and recovery means replaying it and trusting it only as far as it verifiably checks out.

It's worth being honest about what this buys us and what it doesn't: **we are not recovering the torn record.** Its data is gone — we never got confirmation it was durably written in the first place, so there's nothing to recover; we're only making sure it doesn't corrupt or confuse anything that reads the log afterward. This is the same guarantee `Sync()`-per-write was already implicitly promising: if `Append()` didn't return successfully, don't expect that data to survive.

---

# Part 2 — Implementation

## Step 1 — Extend the Record Format

This revises `internal/storage/log.go` from Chapter 4:

```go
package storage

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"sync"
)

const recordHeaderWidth = 8 // 4 bytes length + 4 bytes crc32

type Log struct {
	mu   sync.Mutex
	file *os.File
	size int64
}

func Open(path string) (*Log, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}

	validSize, err := recoverValidSize(f)
	if err != nil {
		f.Close()
		return nil, err
	}

	if err := f.Truncate(validSize); err != nil {
		f.Close()
		return nil, err
	}

	return &Log{file: f, size: validSize}, nil
}

func (l *Log) Close() error {
	return l.file.Close()
}
```

Because we open the file with `O_APPEND`, every `Write` call always lands at the file's *current* end — including right after a `Truncate()` shrinks it. That's what lets `Open()` cut off a torn tail and immediately be ready to accept correct new appends at exactly that boundary, with no manual seeking required.

## Step 2 — Write and Verify Checksums

```go
func (l *Log) Append(record []byte) (offset int64, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	offset = l.size

	var header [recordHeaderWidth]byte
	binary.BigEndian.PutUint32(header[0:4], uint32(len(record)))
	binary.BigEndian.PutUint32(header[4:8], crc32.ChecksumIEEE(record))

	if _, err := l.file.Write(header[:]); err != nil {
		return 0, err
	}
	if _, err := l.file.Write(record); err != nil {
		return 0, err
	}
	if err := l.file.Sync(); err != nil {
		return 0, err
	}

	l.size += int64(recordHeaderWidth + len(record))
	return offset, nil
}

func (l *Log) ReadAt(offset int64) (record []byte, nextOffset int64, err error) {
	header := make([]byte, recordHeaderWidth)
	if _, err := l.file.ReadAt(header, offset); err != nil {
		return nil, 0, err
	}

	length := binary.BigEndian.Uint32(header[0:4])
	wantCRC := binary.BigEndian.Uint32(header[4:8])

	record = make([]byte, length)
	if _, err := l.file.ReadAt(record, offset+recordHeaderWidth); err != nil {
		return nil, 0, err
	}

	if got := crc32.ChecksumIEEE(record); got != wantCRC {
		return nil, 0, fmt.Errorf("storage: checksum mismatch at offset %d: got %x want %x", offset, got, wantCRC)
	}

	nextOffset = offset + recordHeaderWidth + int64(length)
	return record, nextOffset, nil
}
```

`ReadAt` now rejects corrupted records at **any** position, not just the tail — this catches storage-medium bit rot on old, previously-valid data too, not just torn writes from the most recent crash.

## Step 3 — The Recovery Scan

```go
func recoverValidSize(f *os.File) (int64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}

	size := info.Size()
	var pos int64

	for pos < size {
		header := make([]byte, recordHeaderWidth)

		n, err := f.ReadAt(header, pos)
		if err != nil || n < recordHeaderWidth {
			break // torn header — stop, discard the rest
		}

		length := binary.BigEndian.Uint32(header[0:4])
		wantCRC := binary.BigEndian.Uint32(header[4:8])

		recordEnd := pos + recordHeaderWidth + int64(length)
		if recordEnd > size {
			break // torn payload — the write never finished
		}

		record := make([]byte, length)
		if _, err := f.ReadAt(record, pos+recordHeaderWidth); err != nil {
			break
		}

		if crc32.ChecksumIEEE(record) != wantCRC {
			break // full-length but wrong — torn write or bit rot
		}

		pos = recordEnd
	}

	return pos, nil
}
```

`pos` only ever advances past a record that has been fully verified. The function can never return a size that includes a broken record, by construction.

## Step 4 — Prove It With a Simulated Crash

We can't literally `kill -9` the test process mid-write and have it be deterministic, but we can simulate the *exact byte-level result* of a torn write: open the same file with a second `*os.File` handle and append bytes that look like a record but aren't complete.

```text
internal/storage/log_recovery_test.go
```

```go
package storage

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

func TestRecoversFromTornTrailingWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.log")

	l, err := Open(path)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}

	off0, _ := l.Append([]byte("first"))
	off1, _ := l.Append([]byte("second"))

	validSize := l.size
	l.Close()

	// Simulate a crash mid-write: append a header claiming a 100-byte
	// payload, but only actually write 10 bytes of it.
	raw, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open raw: %v", err)
	}

	var header [recordHeaderWidth]byte
	binary.BigEndian.PutUint32(header[0:4], 100) // claims 100 bytes
	binary.BigEndian.PutUint32(header[4:8], 0xDEADBEEF)
	raw.Write(header[:])
	raw.Write([]byte("only10byt")) // far short of 100
	raw.Close()

	// Reopen — this must trigger recovery.
	l2, err := Open(path)
	if err != nil {
		t.Fatalf("Open() after simulated crash error = %v", err)
	}
	defer l2.Close()

	if l2.size != validSize {
		t.Fatalf("recovered size = %d, want %d (torn record should be fully discarded)", l2.size, validSize)
	}

	rec0, _, err := l2.ReadAt(off0)
	if err != nil || string(rec0) != "first" {
		t.Fatalf("first record damaged after recovery: %q, err=%v", rec0, err)
	}

	rec1, _, err := l2.ReadAt(off1)
	if err != nil || string(rec1) != "second" {
		t.Fatalf("second record damaged after recovery: %q, err=%v", rec1, err)
	}

	// The log must still be appendable after recovery.
	off2, err := l2.Append([]byte("third"))
	if err != nil {
		t.Fatalf("Append() after recovery error = %v", err)
	}
	rec2, _, err := l2.ReadAt(off2)
	if err != nil || string(rec2) != "third" {
		t.Fatalf("post-recovery append unreadable: %q, err=%v", rec2, err)
	}
}

func TestReadAtDetectsCorruptionAnywhere(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.log")

	l, err := Open(path)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer l.Close()

	offset, _ := l.Append([]byte("hello"))

	// Flip a byte in the payload directly on disk — simulates bit rot,
	// not a torn write.
	f, _ := os.OpenFile(path, os.O_WRONLY, 0o644)
	f.WriteAt([]byte{'X'}, offset+recordHeaderWidth)
	f.Close()

	if _, _, err := l.ReadAt(offset); err == nil {
		t.Fatal("expected checksum error for corrupted payload, got nil")
	}
}
```

`TestRecoversFromTornTrailingWrite` is the important one: it proves the exact failure mode this chapter exists for. `TestReadAtDetectsCorruptionAnywhere` proves the checksum catches corruption that has nothing to do with process crashes at all.

---

# Running It

```bash
go test ./internal/storage/...
```

```text
ok  	github.com/khapu2906/goms/internal/storage	0.045s
```

---

# Current Limitations

* `Segment` and `SegmentManager` from Chapter 5 don't yet call this recovery path on their `Index` files — an index can still end up inconsistent with its log after a crash. Fixing that properly means being able to **rebuild** an index from a verified log, which is this chapter's Exercise 2.
* Recovery is O(segment size) — every `Open()` replays the entire active segment from byte zero. For a segment near `defaultMaxSegmentBytes`, that's bounded and cheap; it would not be if segments were unbounded, which is exactly why Chapter 5 bounded them first.

---

# Exercises

## Exercise 1

`recoverValidSize` currently treats *any* problem (torn header, torn payload, bad checksum) identically: stop and truncate. Add a distinct log message (not an error — recovery should still succeed) that tells the operator *which* of the three cases triggered the truncation. This matters operationally: a checksum mismatch on old, previously-synced data is a much more alarming signal (possible disk failure) than a torn write on the last record (an expected, harmless consequence of a crash).

## Exercise 2

Implement `RebuildIndex(seg *Segment) error`: given a segment whose `.log` file has already been recovered (Step 3), replay it from `baseOffset` and regenerate the `.index` file from scratch, discarding whatever was there before. Call this whenever a segment's index and log disagree on size at `OpenSegment` time.

## Exercise 3

Our recovery scan reads every record's full payload into memory to checksum it, even for segments with thousands of records. For a large segment, rewrite the scan to stream through the file with a bounded-size buffer (say, 64 KB) instead of allocating per-record.

---

# Summary

By completing this chapter, you have learned:

* what a torn write is, and why `Sync()` alone doesn't protect against a crash *during* a write;
* how to add per-record integrity checking with `hash/crc32`;
* the WAL recovery pattern — replay from the start, stop at the first sign of trouble, truncate the rest;
* why `O_APPEND` combined with `Truncate()` is exactly the right pair of tools for "discard a corrupt tail, then keep appending safely";
* the difference between detecting corruption (checksums, everywhere) and recovering from it (only possible at the tail, and only by discarding).

---

# What's Next?

Our log now survives crashes, but it also never shrinks — every message we've ever received is still sitting on disk forever. That's not sustainable, and it isn't what Kafka does by default either.

**Chapter 7** implements **retention**: deleting whole segments once they're older than a configured time window or the partition exceeds a configured size, using exactly the "segments are immutable, deletion is just `os.Remove`" property Chapter 5 was designed around.

---
