# Chapter 5 — Segments & Sparse Index

> *"You never delete from the middle of a log. You delete whole segments."*

---

# Goal

Chapter 4 gave us a working, restart-safe append-only log — but it's a **single file that grows forever**. That creates two real problems:

1. **Deleting old data means deleting from the middle of a file.** There's no cheap way to do that; you'd have to rewrite the entire file.
2. **Finding an arbitrary offset means scanning from byte zero.** A multi-gigabyte log with no index turns every read into an O(n) walk.

This chapter fixes both by splitting the log into **segments** — bounded, immutable-once-full files — and adding a **sparse index** so we can jump close to any offset in roughly constant time.

We also fix a small but important inaccuracy from Chapter 4: what `Log.Append` returned as an "offset" was actually a **byte position**. Real Kafka's offset is a **logical, sequential message number** — 0, 1, 2, 3... — completely independent of how many bytes each message takes. This chapter introduces that split properly.

---

# Learning Objectives

By the end of this chapter, you will understand:

* Why Kafka splits a log into segments instead of one growing file
* The difference between a **logical offset** (message number) and a **physical position** (byte location) — and why conflating them is a bug
* What a **sparse index** is, and why it doesn't need one entry per message
* How to implement binary search over a sorted slice in Go
* `bufio.Writer` for buffered, batched disk writes

---

# Why Segments

Real Kafka never lets a single log file grow unbounded. Instead, a partition's log is a **sequence of segment files**, each capped at a configurable size (1 GB by default in real Kafka):

```text
Partition log:

[ segment-0000000000.log ]  offsets 0     .. 999
[ segment-0000001000.log ]  offsets 1000  .. 1999
[ segment-0000002000.log ]  offsets 2000  .. (active, still being written)
```

Only the **last** segment is ever written to. Every older segment is immutable — once it's full, it's sealed and never touched again except for reads or whole-file deletion.

This buys us:

* **Cheap deletion.** Retention (Chapter 7) becomes "delete the oldest whole file," an `os.Remove`, not a rewrite.
* **Cheap indexing.** Each segment gets its own small index instead of one giant index for the whole log.
* **Bounded file sizes**, which matters for things like memory-mapping a segment later (Chapter 23) — you can't practically `mmap` a file that grows forever.

Each segment is named after its **base offset** — the offset of the first message it contains. That's exactly how you find the right segment for a given offset later: find the segment whose base offset is the largest one still ≤ your target.

---

# Logical Offset vs. Physical Position

This is the correction to Chapter 4. Let's be precise about the two numbers we've been carrying:

* **Offset** — "this is the 4,301st message ever written to this partition." A simple increasing integer, one per message, independent of message size.
* **Position** — "this message's bytes start at byte 88,432 in this file." Depends entirely on how big every prior message was.

```text
Offset:    0        1        2        3
             │        │        │        │
Position:  0       17       40       41
           (msg0=17B) (msg1=23B) (msg2=1B)
```

Chapter 4's `Log.Append` returns a **position** (it has no way to know about "message number" — it just knows where bytes landed). From this chapter on, `Segment` is the layer that tracks the logical offset and uses `Log` purely for physical storage.

---

# The Sparse Index

A **dense** index would store the position of *every single offset* — accurate, but its size grows exactly as fast as the log itself, defeating the point.

A **sparse** index instead stores the position of only *some* offsets — say, roughly one entry every 4 KB of log growth — and relies on a short linear scan to cover the gap:

```text
Index (sparse):
  offset 0    → position 0
  offset 812  → position 4096
  offset 1630 → position 8192
  ...

Looking up offset 900:
  1. Binary search index → closest entry ≤ 900 is (812, pos 4096)
  2. Seek to position 4096
  3. Walk forward 88 records (900 - 812) reading sequentially
  4. Land exactly on offset 900
```

This is the same trade every index in this book will make: **spend a little linear scanning to save a lot of index size.** A sparse index for a 1 GB segment might be a few hundred KB — small enough to comfortably hold in memory.

---

# Part 2 — Implementation

## Step 1 — The Index File

```text
internal/storage/index.go
```

```go
package storage

import (
	"bufio"
	"encoding/binary"
	"io"
	"os"
)

const indexEntryWidth = 8 // 4 bytes relative offset + 4 bytes position

type indexEntry struct {
	RelativeOffset uint32
	Position       uint32
}

type Index struct {
	file    *os.File
	w       *bufio.Writer
	entries []indexEntry
}

func OpenIndex(path string) (*Index, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}

	entries, err := loadIndexEntries(f)
	if err != nil {
		f.Close()
		return nil, err
	}

	return &Index{file: f, w: bufio.NewWriter(f), entries: entries}, nil
}

func loadIndexEntries(f *os.File) ([]indexEntry, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}

	buf := make([]byte, info.Size())
	if _, err := f.ReadAt(buf, 0); err != nil && err != io.EOF {
		return nil, err
	}

	var entries []indexEntry
	for i := 0; i+indexEntryWidth <= len(buf); i += indexEntryWidth {
		entries = append(entries, indexEntry{
			RelativeOffset: binary.BigEndian.Uint32(buf[i : i+4]),
			Position:       binary.BigEndian.Uint32(buf[i+4 : i+8]),
		})
	}

	return entries, nil
}

// Append adds a new (relativeOffset, position) pair. Entries must be
// appended in increasing relativeOffset order — Lookup's binary search
// depends on that invariant.
func (idx *Index) Append(relativeOffset, position uint32) error {
	var buf [indexEntryWidth]byte
	binary.BigEndian.PutUint32(buf[0:4], relativeOffset)
	binary.BigEndian.PutUint32(buf[4:8], position)

	if _, err := idx.w.Write(buf[:]); err != nil {
		return err
	}
	if err := idx.w.Flush(); err != nil {
		return err
	}

	idx.entries = append(idx.entries, indexEntry{relativeOffset, position})
	return nil
}

// Lookup returns the closest indexed entry at or before relativeOffset.
// The caller is expected to scan forward from Position by (relativeOffset
// - anchorOffset) records to reach the exact one requested.
func (idx *Index) Lookup(relativeOffset uint32) (anchorOffset, position uint32, found bool) {
	lo, hi := 0, len(idx.entries)-1
	best := -1

	for lo <= hi {
		mid := (lo + hi) / 2
		if idx.entries[mid].RelativeOffset <= relativeOffset {
			best = mid
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}

	if best == -1 {
		return 0, 0, false
	}

	e := idx.entries[best]
	return e.RelativeOffset, e.Position, true
}

func (idx *Index) Close() error {
	return idx.file.Close()
}
```

We use `bufio.Writer` here deliberately, even though `storage.Log` from Chapter 4 wrote directly with `os.File.Write`. Index entries are small (8 bytes) and frequent; writing each one directly to the OS would mean a syscall per entry. `bufio.Writer` batches them in a memory buffer and flushes in larger chunks — a different tradeoff than the log itself, which we want durable (synced) on every single record, not just fast.

`loadIndexEntries` is what makes the index restart-safe, the same way `Log.Open`'s `Stat()` call did in Chapter 4: read whatever's already on disk back into memory when we open the file.

## Step 2 — The Segment

```text
internal/storage/segment.go
```

```go
package storage

import (
	"fmt"
	"path/filepath"
)

const (
	defaultIndexIntervalBytes = 4096   // roughly one index entry per 4 KB of log growth
	defaultMaxSegmentBytes    = 1 << 20 // 1 MB — small on purpose, so rollover is easy to trigger in tests
)

type Segment struct {
	baseOffset int64
	nextOffset int64

	log   *Log
	index *Index

	bytesSinceIndex int64
}

func OpenSegment(dir string, baseOffset int64) (*Segment, error) {
	logPath := filepath.Join(dir, fmt.Sprintf("%020d.log", baseOffset))
	indexPath := filepath.Join(dir, fmt.Sprintf("%020d.index", baseOffset))

	log, err := Open(logPath)
	if err != nil {
		return nil, err
	}

	index, err := OpenIndex(indexPath)
	if err != nil {
		log.Close()
		return nil, err
	}

	return &Segment{
		baseOffset: baseOffset,
		nextOffset: baseOffset,
		log:        log,
		index:      index,
	}, nil
}

func (s *Segment) Append(record []byte) (offset int64, err error) {
	position, err := s.log.Append(record)
	if err != nil {
		return 0, err
	}

	offset = s.nextOffset

	if offset == s.baseOffset || s.bytesSinceIndex >= defaultIndexIntervalBytes {
		if err := s.index.Append(uint32(offset-s.baseOffset), uint32(position)); err != nil {
			return 0, err
		}
		s.bytesSinceIndex = 0
	}

	s.bytesSinceIndex += int64(4 + len(record))
	s.nextOffset++

	return offset, nil
}

func (s *Segment) Read(offset int64) ([]byte, error) {
	relative := uint32(offset - s.baseOffset)

	anchorOffset, position, found := s.index.Lookup(relative)
	if !found {
		anchorOffset, position = 0, 0
	}

	pos := int64(position)
	skip := relative - anchorOffset

	var record []byte
	for i := uint32(0); i <= skip; i++ {
		rec, next, err := s.log.ReadAt(pos)
		if err != nil {
			return nil, err
		}
		record = rec
		pos = next
	}

	return record, nil
}

func (s *Segment) Full() bool {
	return s.log.size >= defaultMaxSegmentBytes
}

func (s *Segment) Close() error {
	if err := s.log.Close(); err != nil {
		return err
	}
	return s.index.Close()
}
```

We always index the very first record of a segment (`offset == s.baseOffset`) — otherwise a lookup for the first few records in a fresh segment would have nothing to anchor to.

`Read`'s loop is the "spend a little scanning to save a lot of index size" trade made concrete: `skip` is almost always small (bounded by how many records fit in `defaultIndexIntervalBytes`), so this is nowhere near a full linear scan of the segment.

## Step 3 — Rolling Over to a New Segment

We need something that owns *all* the segments for a partition, appends to whichever one is active, and creates a new one when the active segment fills up.

```text
internal/storage/segments.go
```

```go
package storage

import (
	"fmt"
	"sync"
)

type SegmentManager struct {
	dir string

	mu       sync.Mutex
	segments []*Segment
}

func OpenSegmentManager(dir string) (*SegmentManager, error) {
	seg, err := OpenSegment(dir, 0)
	if err != nil {
		return nil, err
	}

	return &SegmentManager{dir: dir, segments: []*Segment{seg}}, nil
}

func (m *SegmentManager) active() *Segment {
	return m.segments[len(m.segments)-1]
}

func (m *SegmentManager) Append(record []byte) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	active := m.active()

	if active.Full() {
		next, err := OpenSegment(m.dir, active.nextOffset)
		if err != nil {
			return 0, err
		}
		m.segments = append(m.segments, next)
		active = next
	}

	return active.Append(record)
}

func (m *SegmentManager) Read(offset int64) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for i := len(m.segments) - 1; i >= 0; i-- {
		if m.segments[i].baseOffset <= offset {
			return m.segments[i].Read(offset)
		}
	}

	return nil, fmt.Errorf("storage: offset %d not found", offset)
}
```

`OpenSegmentManager` always starts with a fresh segment at base offset 0 for now — discovering and reopening *existing* segments from a directory after a restart is genuinely more involved (you have to list the directory, parse filenames, and figure out which one is "active"). We leave that as this chapter's exercise, and Chapter 6 (Crash Recovery) will need to solve a harder version of the same problem anyway.

## Step 4 — Test Rollover and Cross-Segment Reads

```text
internal/storage/segments_test.go
```

```go
package storage

import (
	"fmt"
	"testing"
)

func TestSegmentManagerRollsOverAndReadsAcrossSegments(t *testing.T) {
	dir := t.TempDir()

	m, err := OpenSegmentManager(dir)
	if err != nil {
		t.Fatalf("OpenSegmentManager() error = %v", err)
	}

	// Write enough records to force at least one rollover past
	// defaultMaxSegmentBytes.
	const recordSize = 1024
	const numRecords = (defaultMaxSegmentBytes / recordSize) + 10

	record := make([]byte, recordSize)

	var firstOffset, lastOffset int64
	for i := 0; i < numRecords; i++ {
		offset, err := m.Append(record)
		if err != nil {
			t.Fatalf("Append() error = %v", err)
		}
		if i == 0 {
			firstOffset = offset
		}
		lastOffset = offset
	}

	if len(m.segments) < 2 {
		t.Fatalf("expected at least 2 segments after %d records, got %d", numRecords, len(m.segments))
	}

	if _, err := m.Read(firstOffset); err != nil {
		t.Fatalf("Read(first segment) error = %v", err)
	}

	if _, err := m.Read(lastOffset); err != nil {
		t.Fatalf("Read(active segment) error = %v", err)
	}
}

func TestSegmentIndexIsSparseNotDense(t *testing.T) {
	dir := t.TempDir()

	seg, err := OpenSegment(dir, 0)
	if err != nil {
		t.Fatalf("OpenSegment() error = %v", err)
	}
	defer seg.Close()

	for i := 0; i < 1000; i++ {
		if _, err := seg.Append([]byte(fmt.Sprintf("record-%d", i))); err != nil {
			t.Fatalf("Append() error = %v", err)
		}
	}

	if len(seg.index.entries) >= 1000 {
		t.Fatalf("index has %d entries for 1000 records — it isn't sparse", len(seg.index.entries))
	}

	// But every offset must still be readable, including ones between
	// index entries.
	for _, offset := range []int64{0, 1, 250, 500, 999} {
		if _, err := seg.Read(offset); err != nil {
			t.Fatalf("Read(%d) error = %v", offset, err)
		}
	}
}
```

The second test is the important one: it asserts the index has **fewer entries than records** (proving it's actually sparse, not accidentally dense), while every offset — including ones with no direct index entry — is still readable via the scan-forward step.

---

# Running It

```bash
go test ./internal/storage/...
```

```text
ok  	github.com/khapu2906/goms/internal/storage	0.031s
```

---

# Exercises

## Exercise 1

`OpenSegmentManager` always starts fresh at base offset 0. Implement segment discovery: list `dir`, find all `*.log` files, parse their base offset from the filename, sort them, and reopen each as a `Segment`. The largest base offset becomes the active segment.

## Exercise 2

Right now `defaultIndexIntervalBytes` and `defaultMaxSegmentBytes` are hardcoded constants. Turn them into fields on `SegmentManager`, configurable via `OpenSegmentManager(dir string, opts ...Option)`.

## Exercise 3

Add a `SegmentManager.Segments() []int64` method that returns the base offsets of every segment currently on disk. This is exactly what Chapter 7 (Retention) will need to decide which whole segments are old enough to delete.

---

# Summary

By completing this chapter, you have learned:

* why Kafka bounds log files into immutable segments instead of one growing file;
* the difference between a logical offset and a physical byte position, and why our Chapter 4 log was actually returning the latter;
* how a sparse index trades a small amount of linear scanning for a dramatically smaller index size;
* how to implement binary search over a sorted slice in Go;
* when to reach for `bufio.Writer` (frequent small writes where perfect per-write durability isn't required) versus direct `os.File.Write` + `Sync()` (Chapter 4's log, where every record must survive immediately).

---

# What's Next?

We can now durably store an unbounded stream of messages across many segment files, and find any offset quickly. But we've been assuming every `Write` either fully succeeds or the process keeps running. Real machines crash mid-write.

**Chapter 6** asks: what does our log look like if the broker is killed at the worst possible moment — half a record written to disk — and how do we detect and recover from that on the next startup?

---
