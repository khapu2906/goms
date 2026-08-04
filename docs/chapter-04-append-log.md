# Chapter 4 — Append-Only Log

> *"Memory forgets. Disks — if you write to them correctly — do not."*

---

# Goal

Every message our broker has handled so far lives only in a Go slice in RAM. Kill the process, and it's gone. That's fine for a request dispatcher demo; it's disqualifying for anything calling itself a message broker.

This chapter starts **Phase 2 — Storage**, which the project's own philosophy calls the most important phase. We implement the single data structure everything else in this series is built on top of: an **append-only log** backed by a real file.

By the end of this chapter, the following must be true:

```text
append message
      │
      ▼
restart broker
      │
      ▼
message vẫn còn   (the message is still there)
```

That sequence — append, restart, verify — becomes the standard test for every storage feature we add from here on.

---

# Learning Objectives

By the end of this chapter, you will understand:

* Why Kafka's storage model is "append-only log," not "database table"
* How `os.File` maps to raw disk I/O in Go
* The difference between `Write` (uses the file's internal cursor) and `WriteAt`/`ReadAt` (positional, cursor-independent)
* What `fsync` actually does, and why skipping it is dangerous
* Why sequential writes are dramatically faster than random writes on both spinning disks and SSDs
* How to design a durability test that actually proves something (kill the process, don't just call `Close()`)

---

# Why "Append-Only," Not "Database"

A natural first instinct is to reach for a key-value store or embedded database for message storage. Kafka deliberately doesn't do this. Instead:

* Every new message is **appended** to the end of a file. Never inserted in the middle, never updated in place.
* An **offset** — literally a byte position, exposed as a simple increasing integer — identifies a message's location.
* Consumers just remember "the last offset I read" and ask for whatever comes after it.

```text
File on disk:

[msg0][msg1][msg2][msg3][msg4] ...
  ↑                        ↑
offset 0              offset N
```

This buys us two enormous advantages over a general-purpose database:

**Writes are sequential.** The disk head (or, for an SSD, the write amplification pattern) never has to jump around. Appending to the end of a file is close to the fastest thing you can ask a storage device to do — orders of magnitude faster than random writes at the same total byte volume.

**There's no update logic to get wrong.** A message, once written, never changes. No locking for concurrent updates to the same record, no "what if two writers touch the same row" — just "where do I append next."

---

# `os.File`: Two Different Ways to Move Bytes

Go's `os.File` gives you two families of methods, and picking the wrong one silently introduces bugs once you have concurrent readers and writers:

**Cursor-based** — `Write`, `Read`, `Seek`. The file keeps an internal position; every call moves it forward. If two goroutines call `Write` on the same `*os.File` concurrently, their writes can interleave the cursor unpredictably.

**Positional** — `WriteAt(p []byte, off int64)`, `ReadAt(p []byte, off int64)`. You supply the exact byte offset every time. The file's internal cursor is never touched. This is the Go wrapper around `pwrite`/`pread` at the OS level, and it's what makes concurrent access safe: many goroutines can call `ReadAt` on the same file handle at the same time, each with its own offset, with no coordination needed.

Our log will use both, deliberately:

* **Appending** is always sequential and single-writer, so we use cursor-based `Write` (protected by a mutex, since even sequential writers must not interleave).
| **Reading** will eventually be done by many consumers at once, at arbitrary offsets, so we use `ReadAt` — no mutex required for reads.

---

# What `fsync` Actually Buys You

When you call `file.Write()`, the bytes usually land in the operating system's **page cache**, not on the physical disk. The write call returns success, but if the machine loses power in the next second, that data can vanish — the OS hasn't actually flushed it to persistent storage yet.

```text
Write() ──▶ Page cache (in RAM) ──▶ (eventually, lazily) ──▶ Physical disk
```

`file.Sync()` (Go's wrapper around `fsync(2)`) forces the OS to flush that data to the physical device before returning. Only after `Sync()` returns can you be confident the write survives a crash.

This is a genuine tradeoff:

* **`Sync()` after every append** — maximum durability, much lower throughput (every write now waits on physical I/O).
* **`Sync()` periodically or in batches** — much higher throughput, but a crash can lose the last few unsynced messages.

Real Kafka defaults to the second approach and lets operators tune it. We'll implement `Sync()`-per-write in this chapter for correctness and simplicity, and revisit batched syncing in **Chapter 22** once we're explicitly optimizing for performance.

---

# Reusing the Frame Format — On Disk

Chapter 1 designed a length-prefixed frame for the network:

```text
+----------------------+
| uint32 Length        |
+----------------------+
| Payload               |
+----------------------+
```

The exact same shape works for records on disk. A file is, after all, just a very long byte stream you can seek into — not so different from the TCP byte stream we already learned not to trust for message boundaries. Each record on disk gets:

```text
+----------------------+
| uint32 Length        |
+----------------------+
| Record Bytes          |
+----------------------+
```

An **offset** in our log is simply the byte position where one of these length-prefixed records begins.

---

# Part 2 — Implementing the Log

## Step 1 — Create the Package

```text
internal/storage/log.go
```

```go
package storage

import (
	"encoding/binary"
	"os"
	"sync"
)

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

	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}

	return &Log{file: f, size: info.Size()}, nil
}

func (l *Log) Close() error {
	return l.file.Close()
}
```

Note `Open` reads the file's current size via `Stat()`. This is what makes restart-safety possible with almost no extra code: if the file already has 3 records in it from a previous run, `l.size` starts at the byte offset right after the last one — the next `Append` picks up exactly where the last process left off.

## Step 2 — Append

```go
func (l *Log) Append(record []byte) (offset int64, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	offset = l.size

	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(record)))

	if _, err := l.file.Write(header[:]); err != nil {
		return 0, err
	}

	if _, err := l.file.Write(record); err != nil {
		return 0, err
	}

	if err := l.file.Sync(); err != nil {
		return 0, err
	}

	l.size += int64(len(header) + len(record))

	return offset, nil
}
```

The mutex matters even though appends are the only writes: two goroutines both calling `Append` at the same time could otherwise interleave their `Write` calls and corrupt the file (goroutine A's header, then goroutine B's header, then goroutine A's payload — a nonsense record).

## Step 3 — Read at an Offset

```go
func (l *Log) ReadAt(offset int64) (record []byte, nextOffset int64, err error) {
	header := make([]byte, 4)

	if _, err := l.file.ReadAt(header, offset); err != nil {
		return nil, 0, err
	}

	length := binary.BigEndian.Uint32(header)

	record = make([]byte, length)
	if _, err := l.file.ReadAt(record, offset+4); err != nil {
		return nil, 0, err
	}

	nextOffset = offset + 4 + int64(length)

	return record, nextOffset, nil
}
```

Notice `ReadAt` never touches `l.mu`. It doesn't need to — `os.File.ReadAt` is safe to call concurrently from many goroutines because it never moves the file's shared internal cursor. This is exactly the property that will let multiple consumers, in later chapters, read from the same log file at different offsets without contending on a lock.

When a caller reads past the last record, the underlying `ReadAt` returns `io.EOF` — that becomes our "no more records" signal.

## Step 4 — Test the Restart Guarantee

This is the test that actually matters for this chapter — not just "does encode/decode round-trip," but "does data survive a process restart":

```text
internal/storage/log_test.go
```

```go
package storage

import (
	"os"
	"path/filepath"
	"testing"
)

func TestAppendThenReadAt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.log")

	l, err := Open(path)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}

	offset, err := l.Append([]byte("hello"))
	if err != nil {
		t.Fatalf("Append() error = %v", err)
	}

	record, _, err := l.ReadAt(offset)
	if err != nil {
		t.Fatalf("ReadAt() error = %v", err)
	}

	if string(record) != "hello" {
		t.Fatalf("got %q, want %q", record, "hello")
	}

	l.Close()
}

func TestSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.log")

	l1, err := Open(path)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}

	offset, err := l1.Append([]byte("survives a restart"))
	if err != nil {
		t.Fatalf("Append() error = %v", err)
	}

	l1.Close() // simulates the process exiting

	// A brand new Log, opening the same file, as if the broker restarted.
	l2, err := Open(path)
	if err != nil {
		t.Fatalf("Open() (second run) error = %v", err)
	}
	defer l2.Close()

	record, _, err := l2.ReadAt(offset)
	if err != nil {
		t.Fatalf("ReadAt() (second run) error = %v", err)
	}

	if string(record) != "survives a restart" {
		t.Fatalf("got %q, want %q", record, "survives a restart")
	}
}

func TestAppendAfterRestartContinuesAtCorrectOffset(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.log")

	l1, _ := Open(path)
	first, _ := l1.Append([]byte("first"))
	l1.Close()

	l2, _ := Open(path)
	defer l2.Close()

	second, err := l2.Append([]byte("second"))
	if err != nil {
		t.Fatalf("Append() error = %v", err)
	}

	if second <= first {
		t.Fatalf("second offset %d did not advance past first offset %d", second, first)
	}

	record, _, err := l2.ReadAt(first)
	if err != nil || string(record) != "first" {
		t.Fatalf("first record corrupted after restart: %q, err=%v", record, err)
	}
}
```

`TestAppendAfterRestartContinuesAtCorrectOffset` is the one worth staring at: it proves `Open()`'s `Stat()`-based size recovery actually works, by writing after a simulated restart and confirming the old record wasn't overwritten or corrupted.

---

# Running It

```bash
go test ./internal/storage/...
```

```text
ok  	github.com/khapu2906/goms/internal/storage	0.004s
```

You can also verify it by hand:

```bash
go run ./cmd/broker &   # not yet wired to storage — that's Chapter 10
```

Actually appending real messages through the broker doesn't happen until **Chapter 10 (Produce Pipeline)**, once we have topics and partitions to attach a log to. For now, `internal/storage` is a self-contained, fully tested package with no dependents yet — same as how `internal/protocol` started in Chapter 1 before `network` existed to use it.

---

# Current Limitations

* One log = one file. Real Kafka splits a log into many bounded **segments**; ours grows forever. (Chapter 5.)
* If the process crashes **mid-write** — not mid-`Close()`, but literally while a `Write` syscall is in flight — the file can end with a truncated, unreadable trailing record. We don't detect or repair that yet. (Chapter 6.)
* Nothing ever deletes old data. (Chapter 7.)
* `Sync()` runs on every single append, which will not scale to real throughput. (Chapter 22.)

---

# Exercises

## Exercise 1

Add a `Log.Size() int64` method that returns the current end-of-log offset (useful later for "give me everything from offset X to the end").

## Exercise 2

Write a benchmark comparing `Sync()`-per-write against never calling `Sync()` at all, appending 10,000 small records. How much throughput are we paying for durability?

## Exercise 3

`ReadAt` currently allocates a new `[]byte` on every call. Sketch (in comments, no need to implement yet) how you'd change the signature to accept a caller-provided buffer instead, and what would need to change in the header decode step to make that safe.

---

# Summary

By completing this chapter, you have learned:

* why Kafka models storage as an append-only log instead of a mutable database;
* the difference between cursor-based and positional file I/O in Go, and why positional reads are what makes concurrent consumers safe later;
* what `fsync` actually guarantees, and the throughput cost of calling it too often;
* how to write a test that proves durability across a simulated process restart, not just a round-trip in memory.

---

# What's Next?

A single ever-growing file has two problems: it's awkward to delete old data from the *middle* of a file, and reading from an arbitrary offset in a multi-gigabyte file means scanning from byte zero unless we build an index.

**Chapter 5** splits the log into bounded **segments** and adds a **sparse index** so we can jump close to any offset without a linear scan.

---
