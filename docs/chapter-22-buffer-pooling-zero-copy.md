# Chapter 22 — Buffer Pooling & Zero-Copy

> *"The fastest allocation is the one that never happens — but reusing memory carelessly is how you turn a performance win into a data race."*

---

# Goal

Every chapter since Chapter 10 has been correctness-focused: get `Produce` and `Fetch` working, then get replication, consensus, and failover working on top of them. Nothing so far has asked "how many times does this allocate per request?" This chapter starts **Phase 7 — Performance**, and the answer, on the `Produce`/`Fetch` hot path, is: more than it needs to.

We fix the easy, safe part of that with `sync.Pool` — and, deliberately, we're going to build the **unsafe** version first, prove it's broken with the race detector, and then fix it. This isn't a detour: pooling bugs are exactly this shape in real production Go code, and the fix is not "don't pool," it's "understand what you're allowed to do with something after you `Put` it back."

```text
Without pooling:  every request → fresh bytes.Buffer → grows via several
                   small reallocations as data is written into it

With pooling:      every request → reused bytes.Buffer, already grown to a
                   comfortable size from prior use → far fewer reallocations
```

---

# Learning Objectives

By the end of this chapter, you will understand:

* Why allocation-per-request matters: GC pressure, not just the allocation call itself
* `sync.Pool`'s actual contract: `Get` may return a reused object *or* a brand-new one, and pooled objects can be silently dropped between GC cycles
* The classic pooling bug — returning a slice view into a buffer you then hand back to the pool — and why `go test -race` catches it
* The "reuse the scratch space, copy out the final result" pattern, which is what makes pooling safe when ownership can't be cleanly transferred
* Why true zero-copy (serving bytes straight from a file to a socket, no userspace buffer at all) is a different technique, and why it's Chapter 23's job, not this chapter's

---

# Why This Matters: Allocation Is Cheap, Garbage Collection Isn't

A single `make([]byte, n)` is fast — nanoseconds. The cost that actually shows up under load isn't the allocation itself; it's **everything an allocation obligates the Go runtime to do later**: track the object, scan it during garbage collection, eventually reclaim it. A broker handling thousands of `Produce`/`Fetch` calls per second, each building a small response buffer from scratch, is generating a steady stream of garbage that the GC has to keep sweeping — CPU time stolen from actually serving requests.

`sync.Pool` lets us reuse the *memory*, not just avoid the allocation call: a `bytes.Buffer` that's already been grown to hold a typical response once doesn't need to regrow from zero on the next request.

---

# Part 2 — Building It (Wrong, Then Right)

## Step 1 — The Naive (Broken) Version

```text
internal/bufpool/bufpool.go
```

```go
package bufpool

import (
	"bytes"
	"sync"
)

var pool = sync.Pool{
	New: func() any { return new(bytes.Buffer) },
}

func Get() *bytes.Buffer {
	return pool.Get().(*bytes.Buffer)
}

func Put(buf *bytes.Buffer) {
	buf.Reset()
	pool.Put(buf)
}
```

Now the tempting, wrong way to use it in `ProduceHandler` (Chapter 17):

```go
// DO NOT DO THIS
buf := bufpool.Get()
defer bufpool.Put(buf)

binary.Write(buf, binary.BigEndian, int32(partition.ID))
binary.Write(buf, binary.BigEndian, offset)

return buf.Bytes(), nil // ← returning a slice backed by the pooled buffer
```

This looks completely reasonable, and it compiles, and it might even pass most test runs. It is a genuine bug: `buf.Bytes()` returns a slice pointing directly into `buf`'s internal backing array. The `defer bufpool.Put(buf)` runs *after* `return`, but the byte slice we just handed back to our caller (`Dispatcher.Dispatch`, which writes it to the network) **still points at that same backing array** — which `Put` immediately makes available for a completely different, concurrent request to `Reset()` and overwrite.

## Step 2 — Proving It's Broken

```text
internal/broker/pool_race_test.go
```

```go
package broker

import (
	"sync"
	"testing"

	"github.com/khapu2906/goms/internal/protocol"
)

func TestProduceHandlerConcurrentCallsDoNotCorruptEachOthersResponses(t *testing.T) {
	tm := NewTopicManager(t.TempDir())
	tm.CreateTopic("orders", 1)

	cl := testClusterWithReplicas(t, 1, []int32{1})
	handler := ProduceHandler(tm, cl, 1)

	var wg sync.WaitGroup
	results := make([][]byte, 50)

	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()

			batch := protocol.RecordBatch{Records: []protocol.Record{{Value: []byte("v")}}}
			req := buildProduceRequestBodyWithAcks(t, "orders", nil, 1, batch)

			resp, err := handler(req)
			if err != nil {
				t.Errorf("handler() error = %v", err)
				return
			}

			// Copy immediately — if the underlying buffer gets recycled and
			// overwritten before we read it, catching that reliably needs
			// the race detector, not just this assertion.
			results[i] = append([]byte(nil), resp...)
		}(i)
	}

	wg.Wait()
}
```

Run this specifically with the race detector — that's what actually surfaces the bug, not the assertions themselves:

```bash
go test -race ./internal/broker/... -run TestProduceHandlerConcurrentCallsDoNotCorruptEachOthersResponses
```

With the naive `buf.Bytes()`-returning version from Step 1, this reliably reports a data race: one goroutine's `Reset()` (inside `Put`, from a *different* request that already returned) racing against another goroutine still reading the "returned" slice from the first. This is precisely why real Go style guides say a function must never retain (or return) a reference to something it's about to hand back to a pool.

## Step 3 — The Fix: Copy Out, Then Return the Scratch Space

```go
func ProduceHandler(topics *TopicManager, cl *cluster.Cluster, selfID int32) Handler {
	return func(body []byte) ([]byte, error) {
		// ... unchanged decoding and append logic from Chapter 17 ...

		buf := bufpool.Get()
		defer bufpool.Put(buf)

		binary.Write(buf, binary.BigEndian, int32(partition.ID))
		binary.Write(buf, binary.BigEndian, offset)

		out := make([]byte, buf.Len())
		copy(out, buf.Bytes())

		return out, nil
	}
}
```

We still allocate `out` — one allocation per call, same as before pooling. What we've actually eliminated is the **internal regrowth** a fresh `bytes.Buffer{}` goes through: starting at zero capacity, `Write` calls trigger `append`'s doubling-growth strategy, meaning a brand-new buffer typically reallocates its backing array two or three times before settling at a size big enough for a typical response. A *pooled* buffer, after its first few uses across the life of the broker, already has a large-enough backing array and needs zero regrowths for a typical response — `Reset()` only zeroes the length, not the capacity.

`FetchHandler` (Chapter 17) gets the identical treatment: pooled scratch buffer for assembling the response, one final `copy` into a right-sized slice before returning.

---

# Benchmarking the Difference

```text
internal/broker/pool_bench_test.go
```

```go
package broker

import "testing"

func BenchmarkProduceHandlerFreshBufferEachCall(b *testing.B) {
	// ... same handler body as Step 1, but with `var buf bytes.Buffer`
	// instead of bufpool.Get()/Put() ...
}

func BenchmarkProduceHandlerPooledBuffer(b *testing.B) {
	// ... the Step 3 version ...
}
```

```bash
go test -bench=BenchmarkProduceHandler -benchmem ./internal/broker/...
```

Run both, side by side, and look at `allocs/op` specifically (not just `ns/op`) — that's the number this chapter's change actually targets. Expect the pooled version to show noticeably fewer allocations per call than the fresh-buffer version, even though neither reaches zero (the final `out := make(...)` copy is still one allocation we're deliberately keeping, for safety). Exact numbers depend on your machine and Go version; the *shape* of the comparison — pooled meaningfully lower, never literally zero — is the point, not a specific figure.

---

# `sync.Pool`'s Actual Contract

A few properties worth knowing before reaching for `sync.Pool` anywhere else in this codebase:

* **`Get` may return a brand-new object.** The pool is a cache, not a guarantee — under load with no idle buffers available, `New` runs just like a normal allocation would.
* **Pooled objects can vanish between garbage collections.** `sync.Pool` is explicitly allowed to drop everything in it during a GC cycle, on the theory that if memory pressure is high enough to trigger a collection, holding onto idle pooled objects isn't worth it. Don't rely on a pool as a cache for anything you can't afford to lose.
* **Never read or write something after `Put`-ing it.** This chapter's entire lesson, restated as a rule.

---

# Deep Dive — Why This Isn't "Zero-Copy" Yet

Even the fixed version in Step 3 still copies bytes: from `storage.Log.ReadAt`'s allocated record, into the response buffer, into the final `out` slice, into the kernel's socket send buffer (Chapter 2). Real **zero-copy** serving means skipping the userspace copy entirely — handing the kernel a file descriptor and an offset, and letting it move bytes directly from the page cache to the network card via `sendfile(2)`, without ever landing in our process's memory at all.

Go's standard library already does this automatically in one specific case: `io.Copy(dst, src)` checks whether `dst` implements `io.ReaderFrom` — `*net.TCPConn` does — and if `src` is an `*os.File`, the resulting `ReadFrom` call can invoke `sendfile` under the hood on Linux, moving data kernel-side with no userspace buffer at all.

Our `Segment`/`Log` types (Chapters 4–7) don't expose a raw `*os.File` up through `Partition.Read` — everything currently returns fully-materialized `[]byte`, specifically so checksums (Chapter 6) and indexing (Chapter 5) could be layered on cleanly. Getting real `sendfile`-based zero-copy serving means redesigning the read path to stream from the file handle directly for the *hot, already-verified* case — which is exactly **Chapter 23**'s subject, alongside memory-mapped reads.

---

# Exercises

## Exercise 1

Apply the same "pool the scratch space, copy out the result" pattern to `storage.Log.ReadAt` (Chapter 6), which currently does `record := make([]byte, length)` on every single call. Benchmark before and after with a workload that reads many small records in a tight loop.

## Exercise 2

Write a test that specifically exercises `sync.Pool`'s "may return a new object" behavior: call `runtime.GC()` between two `bufpool.Get()`/`Put()` cycles and confirm your code doesn't assume the second `Get()` returns the *same* object as the first (it may or may not — the correct code shouldn't care either way).

## Exercise 3

Pool something other than a `*bytes.Buffer`: add a pool of fixed-size `[]byte` (say, 4 KB) for `Consumer.Poll`'s (Chapter 12) response-parsing path, where the buffer's lifetime is naturally scoped to a single `Poll` call and never escapes it — confirm this case is actually simpler to make safe than the `Produce`/`Fetch` case in this chapter, and explain in a comment exactly why.

---

# Summary

By completing this chapter, you have learned:

* why allocation rate, not allocation cost, is what actually shows up as overhead under sustained load;
* the classic `sync.Pool` bug — returning a slice view into something you then recycle — and how to catch it with `go test -race` instead of hoping to notice it in production;
* the "reuse scratch space, copy out the final result" pattern that makes pooling safe without needing to redesign an API's ownership contract;
* `sync.Pool`'s real guarantees (a cache, not a guarantee of reuse, and not a durable cache across GC cycles either);
* why true zero-copy I/O is a different, larger technique than buffer pooling, and specifically what's blocking us from it today.

---

# What's Next?

**Chapter 23** tackles the harder, bigger win: memory-mapping segment files and using vectored/`sendfile`-based I/O to serve `Fetch` responses with dramatically fewer copies — the change this chapter's deep dive said our current `Partition.Read` signature isn't yet shaped to support.

---
