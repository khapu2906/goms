# Chapter 7 — Retention (and Why Compaction Waits)

> *"A log that never deletes anything isn't durable. It's just a full disk, later."*

---

# Goal

Every message our broker has ever received is still sitting on disk, forever. That's not a feature — Chapter 5 split the log into segments specifically so that deleting old data would be cheap (`os.Remove`, not a rewrite). This chapter finally uses that property.

We implement **retention**: a background process that deletes whole segments once they're older than a configured age, or once the partition's total size exceeds a configured limit — exactly what real Kafka's `log.retention.ms` and `log.retention.bytes` do.

We'll also explain why this chapter is titled the way it is: Kafka has a second, different data-management feature called **log compaction**, and we're deliberately not implementing it yet. More on that at the end.

---

# Learning Objectives

By the end of this chapter, you will understand:

* The two retention strategies real Kafka supports: time-based and size-based
* Why deletion only ever happens to the **oldest, sealed** segments — never the active one
* `time.Ticker` for running a periodic background task
* Using a `done` channel to cleanly stop a background goroutine
* Why log compaction is a fundamentally different feature from retention, and why it can't be implemented before Chapter 9

---

# Two Retention Strategies

**Time-based**: delete a segment once it's older than `MaxAge` (Kafka's default is 7 days). This bounds *how far back* a consumer can ever ask to read from.

**Size-based**: delete the oldest segments once the partition's total on-disk size exceeds `MaxBytes`. This bounds *disk usage*, regardless of how much time has passed — useful when message volume is unpredictable.

Both strategies only ever touch segments **other than the active one** — the segment currently being appended to is never a deletion candidate, for the obvious reason that it's still receiving new data.

```text
[ sealed, oldest ] [ sealed ] [ sealed ] [ active, being written ]
        ↑
  candidate for deletion if too old / partition too large
```

---

# Part 2 — Implementation

## Step 1 — Give Segments Deletable Paths

Chapter 5's `Segment` opened its files but didn't keep their paths around — we need them now to delete the files later. This is a small revision to `internal/storage/segment.go`:

```go
type Segment struct {
	baseOffset int64
	nextOffset int64

	log   *Log
	index *Index

	logPath   string
	indexPath string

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
		logPath:    logPath,
		indexPath:  indexPath,
	}, nil
}

// Delete closes and permanently removes both files backing this segment.
// Only ever call this on a sealed (non-active) segment.
func (s *Segment) Delete() error {
	if err := s.log.Close(); err != nil {
		return err
	}
	if err := s.index.Close(); err != nil {
		return err
	}
	if err := os.Remove(s.logPath); err != nil {
		return err
	}
	return os.Remove(s.indexPath)
}
```

## Step 2 — Apply a Retention Policy

```text
internal/storage/retention.go
```

```go
package storage

import (
	"os"
	"time"
)

type RetentionPolicy struct {
	MaxBytes int64         // 0 disables size-based retention
	MaxAge   time.Duration // 0 disables time-based retention
}

// ApplyRetention deletes sealed segments, oldest first, until neither
// policy is violated. It returns the base offsets of every segment it
// deleted, for logging.
func (m *SegmentManager) ApplyRetention(policy RetentionPolicy) ([]int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var deleted []int64

	for len(m.segments) > 1 { // never delete the active (last) segment
		oldest := m.segments[0]

		if !shouldDelete(oldest, policy, m.totalBytesLocked()) {
			break
		}

		if err := oldest.Delete(); err != nil {
			return deleted, err
		}

		deleted = append(deleted, oldest.baseOffset)
		m.segments = m.segments[1:]
	}

	return deleted, nil
}

func shouldDelete(seg *Segment, policy RetentionPolicy, totalBytes int64) bool {
	if policy.MaxAge > 0 {
		if info, err := os.Stat(seg.logPath); err == nil {
			if time.Since(info.ModTime()) > policy.MaxAge {
				return true
			}
		}
	}

	if policy.MaxBytes > 0 && totalBytes > policy.MaxBytes {
		return true
	}

	return false
}

func (m *SegmentManager) totalBytesLocked() int64 {
	var total int64
	for _, s := range m.segments {
		total += s.log.size
	}
	return total
}
```

We use a sealed segment's log file **modification time** as a proxy for "how old is this data." That's an approximation — the true timestamp of the newest message inside it would be more precise, and is what real Kafka actually tracks — but it costs us nothing extra to implement right now and is accurate enough once a segment is sealed and its mtime stops changing.

The loop in `ApplyRetention` keeps deleting the oldest segment as long as *either* condition holds, then stops — this is what makes size-based retention self-limiting: once total size drops back under `MaxBytes`, `shouldDelete` returns `false` and we stop, even if there are more old segments left.

## Step 3 — Run It Periodically in the Background

```text
internal/storage/retention_loop.go
```

```go
package storage

import (
	"log"
	"time"
)

// RunRetentionLoop applies policy on every tick until done is closed.
// Intended to be started with `go`.
func (m *SegmentManager) RunRetentionLoop(policy RetentionPolicy, interval time.Duration, done <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			deleted, err := m.ApplyRetention(policy)
			if err != nil {
				log.Println("retention: error applying policy:", err)
				continue
			}
			for _, offset := range deleted {
				log.Printf("retention: deleted segment (base offset %d)", offset)
			}

		case <-done:
			return
		}
	}
}
```

The `done` channel is the standard Go idiom for telling a background goroutine to stop: the caller closes it, `select` immediately unblocks on the `<-done` case (a closed channel is always ready to receive), and the goroutine returns instead of leaking forever.

## Step 4 — Test Both Policies

```text
internal/storage/retention_test.go
```

```go
package storage

import (
	"os"
	"testing"
	"time"
)

func TestApplyRetentionBySize(t *testing.T) {
	dir := t.TempDir()

	m, err := OpenSegmentManager(dir)
	if err != nil {
		t.Fatalf("OpenSegmentManager() error = %v", err)
	}

	record := make([]byte, 1024)
	const recordsPerRollover = (defaultMaxSegmentBytes / 1024) + 1

	// Force three full segments plus a bit of an active fourth one.
	for i := 0; i < recordsPerRollover*3; i++ {
		if _, err := m.Append(record); err != nil {
			t.Fatalf("Append() error = %v", err)
		}
	}

	if len(m.segments) < 3 {
		t.Fatalf("expected at least 3 segments, got %d", len(m.segments))
	}

	oldestPath := m.segments[0].logPath

	deleted, err := m.ApplyRetention(RetentionPolicy{MaxBytes: defaultMaxSegmentBytes})
	if err != nil {
		t.Fatalf("ApplyRetention() error = %v", err)
	}

	if len(deleted) == 0 {
		t.Fatal("expected at least one segment to be deleted")
	}

	if _, err := os.Stat(oldestPath); !os.IsNotExist(err) {
		t.Fatalf("oldest segment file still exists on disk: %s", oldestPath)
	}

	// The active segment must never be deleted.
	if len(m.segments) < 1 {
		t.Fatal("retention deleted the active segment — it must always keep at least one")
	}
}

func TestApplyRetentionByAge(t *testing.T) {
	dir := t.TempDir()

	m, err := OpenSegmentManager(dir)
	if err != nil {
		t.Fatalf("OpenSegmentManager() error = %v", err)
	}

	record := make([]byte, 1024)
	const recordsPerRollover = (defaultMaxSegmentBytes / 1024) + 1

	for i := 0; i < recordsPerRollover; i++ {
		m.Append(record)
	}

	if len(m.segments) < 2 {
		t.Fatalf("expected a rollover to have happened, got %d segment(s)", len(m.segments))
	}

	// Simulate the sealed segment being 30 days old.
	sealed := m.segments[0]
	old := time.Now().Add(-30 * 24 * time.Hour)
	if err := os.Chtimes(sealed.logPath, old, old); err != nil {
		t.Fatalf("Chtimes() error = %v", err)
	}

	deleted, err := m.ApplyRetention(RetentionPolicy{MaxAge: 7 * 24 * time.Hour})
	if err != nil {
		t.Fatalf("ApplyRetention() error = %v", err)
	}

	if len(deleted) != 1 || deleted[0] != sealed.baseOffset {
		t.Fatalf("expected sealed segment %d to be deleted, got %v", sealed.baseOffset, deleted)
	}
}
```

`TestApplyRetentionByAge` uses `os.Chtimes` to fake a file's modification time rather than actually waiting 30 days — the same trick real-world tests for anything time-based lean on.

---

# Running It

```bash
go test ./internal/storage/...
```

```text
ok  	github.com/khapu2906/goms/internal/storage	0.089s
```

---

# Deep Dive — Why Not Compaction Too?

Real Kafka has a second, unrelated data-management feature: **log compaction**. Instead of deleting old segments wholesale, a compacted topic keeps only the **latest value for each message key**, discarding older duplicates:

```text
Before compaction (key=value):
  [user1=A] [user2=X] [user1=B] [user3=Q] [user1=C]

After compaction:
  [user2=X] [user3=Q] [user1=C]   ← only the newest value per key survives
```

This is what backs Kafka's "changelog topic" pattern — a topic that behaves like a compacted key-value snapshot rather than a pure event stream, commonly used underneath KTables in Kafka Streams.

We can't implement it yet, for a concrete reason: **compaction requires messages to have keys**, and our on-disk record right now is an undifferentiated blob of bytes — `internal/storage.Log` has no concept of "key" versus "value" at all. That distinction is introduced in **Chapter 9 (Message Format & Batches)**, when we design the actual message envelope.

Retention and compaction also aren't mutually exclusive in real Kafka — a topic can be configured to use both, or either, via `log.cleanup.policy = delete,compact`. Once Chapter 9 gives us keyed messages, implementing a basic compactor (rewrite a sealed segment keeping only the last offset per key) is a natural extension exercise — we call it out again at the end of Chapter 9.

---

# Exercises

## Exercise 1

`RunRetentionLoop` logs every deletion but has no way to report *why* a segment was deleted (age vs. size). Extend `shouldDelete` to return a reason string alongside the bool, and thread it through to the log message.

## Exercise 2

Right now `ApplyRetention` must be called manually or via `RunRetentionLoop`; nothing calls it from `cmd/broker` yet. Sketch how you'd wire a `RetentionPolicy` and interval into `cmd/broker/main.go`'s startup sequence once a real partition (Chapter 8) exists to own a `SegmentManager`.

## Exercise 3

Add a metric-style method `SegmentManager.Stats() (segmentCount int, totalBytes int64, oldestSegmentAge time.Duration)`. This is the kind of introspection a real operator needs before trusting retention is behaving as configured.

---

# Summary

By completing this chapter, you have learned:

* the two retention strategies real Kafka supports, and why both only ever touch sealed (non-active) segments;
* how to run a periodic background task safely with `time.Ticker` and a `done` channel;
* why segment-based storage (Chapter 5) is what makes deletion cheap — `os.Remove`, not a rewrite;
* why log compaction is a genuinely different feature from retention, and why it has a hard dependency on message keys we haven't built yet.

---

# What's Next?

**Phase 2 (Storage) is complete.** We have a durable, crash-safe, segmented, self-cleaning append-only log — but it's still just a generic byte log with no idea what a "topic" or "partition" is, and nothing in the broker calls into it yet.

**Chapter 8** starts **Phase 3 — Broker Domain**: giving the broker the concept of topics and partitions, and deciding which partition a given message should be routed into.

---
