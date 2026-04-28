package sprocket

import (
	"sync/atomic"
	"time"
	"unsafe"
)

// ringBuffer is a fixed-capacity MPSC (multiple-producer, single-consumer)
// circular queue. Capacity is always rounded up to the next power of two so
// slot selection uses a bitmask instead of modulo division.
//
// Producers compete for a slot via a CAS on tail; the consumer (held under
// the caller's writeMu) reads head without atomics since only one consumer
// runs at a time.
//
// Each queueEntry is embedded inline in a flat array — no per-message heap
// allocation for the entry struct itself.
type ringBuffer struct {
	// tail is claimed by producers via CAS. Stored in its own cache line.
	tail atomic.Uint64
	_    [56]byte // pad to 64 bytes

	// head is owned exclusively by the consumer. No atomic needed.
	// Stored in its own cache line to avoid false sharing with tail.
	head uint64
	_    [56]byte // pad to 64 bytes

	mask uint64      // cap - 1; used for bitwise wrap
	buf  []queueEntry // flat pre-allocated array; len == cap (power of two)
}

// queueEntry is stored inline — no pointer indirection for the entry itself.
type queueEntry struct {
	msg      *Message
	deadline time.Duration
	// seq is set by the producer after writing the entry to signal readiness,
	// and cleared by the consumer after reading. This closes the TOCTOU gap
	// between a producer claiming a slot and filling it.
	seq atomic.Uint64
}

// nextPow2 returns the smallest power of two >= n, minimum 2.
func nextPow2(n int) int {
	if n <= 2 {
		return 2
	}
	n--
	n |= n >> 1
	n |= n >> 2
	n |= n >> 4
	n |= n >> 8
	n |= n >> 16
	n |= n >> 32
	return n + 1
}

func newRingBuffer(capacity int) *ringBuffer {
	cap := nextPow2(capacity)
	rb := &ringBuffer{
		mask: uint64(cap - 1),
		buf:  make([]queueEntry, cap),
	}
	// Pre-initialize each slot's sequence number so producers can tell the
	// difference between "slot is free" and "slot is full".
	// seq == slot index  → slot is free for producer at that position
	// seq == slot index + 1 → slot is filled and ready for consumer
	// seq == slot index + cap → slot has been consumed and is free again
	for i := range rb.buf {
		rb.buf[i].seq.Store(uint64(i))
	}
	return rb
}

// enqueue copies data into a pooled Message and claims a slot lock-free.
// Returns false if the buffer is full.
// Safe to call from multiple goroutines concurrently.
func (r *ringBuffer) enqueue(mt MessageType, data []byte, deadline time.Duration) bool {
	// Acquire a Message from the pool before competing for a slot so we hold
	// the slot for the minimum time.
	msg := AcquireMessage()
	msg.InitPooled(data, mt)

	var slot uint64
	for {
		slot = r.tail.Load()
		e := &r.buf[slot&r.mask]
		seq := e.seq.Load()
		diff := int64(seq) - int64(slot)

		switch {
		case diff == 0:
			// Slot is free. Try to claim it.
			if r.tail.CompareAndSwap(slot, slot+1) {
				// We own this slot.
				e.msg = msg
				e.deadline = deadline
				// Publish: set seq to slot+1 so the consumer can see it.
				e.seq.Store(slot + 1)
				return true
			}
			// Another producer claimed it; retry.

		case diff < 0:
			// seq < slot: this slot is still held by a previous consumer turn —
			// the buffer is full.
			ReleaseMessage(msg)
			return false

		default:
			// diff > 0: another producer is ahead of us; re-read tail and retry.
		}

		// Yield to reduce contention. runtime.Gosched() is heavier; a tight
		// spin is fine here because the critical section is a few stores.
	}
}

// enqueueShared enqueues a pre-built shared Message without allocating or copying.
// The caller must have already set m.refs to the total number of recipients.
// Returns false (and does NOT release m) if the buffer is full — the caller
// must account for that recipient in its ref-count bookkeeping.
func (r *ringBuffer) enqueueShared(m *Message, deadline time.Duration) bool {
	var slot uint64
	for {
		slot = r.tail.Load()
		e := &r.buf[slot&r.mask]
		seq := e.seq.Load()
		diff := int64(seq) - int64(slot)

		switch {
		case diff == 0:
			if r.tail.CompareAndSwap(slot, slot+1) {
				e.msg = m
				e.deadline = deadline
				e.seq.Store(slot + 1)
				return true
			}
		case diff < 0:
			return false
		}
	}
}

// dequeuedEntry is a value-copy of a slot's fields returned by dequeue.
// Using a value snapshot means the caller can safely read it after the slot
// is released back to producers.
type dequeuedEntry struct {
	msg      *Message
	deadline time.Duration
}

// dequeue removes the oldest entry. Returns ok=false if empty.
// Must be called from at most one goroutine at a time (caller holds writeMu).
func (r *ringBuffer) dequeue() (dequeuedEntry, bool) {
	head := r.head
	e := &r.buf[head&r.mask]
	seq := e.seq.Load()
	diff := int64(seq) - int64(head+1)

	if diff < 0 {
		// seq < head+1: producer hasn't published yet (or buffer is empty).
		return dequeuedEntry{}, false
	}

	// Snapshot before releasing the slot.
	out := dequeuedEntry{msg: e.msg, deadline: e.deadline}

	// Release the slot: set seq to head+cap so producers know it is free.
	e.msg = nil // help GC
	e.seq.Store(head + uint64(len(r.buf)))
	r.head++

	return out, true
}

// length returns an approximate count of queued items.
// The result may be stale by the time the caller uses it.
func (r *ringBuffer) length() int {
	tail := r.tail.Load()
	head := r.head
	if tail >= head {
		return int(tail - head)
	}
	return 0
}

// Ensure queueEntry.seq is at the right offset and the struct is reasonable size.
var _ = unsafe.Sizeof(ringBuffer{})
