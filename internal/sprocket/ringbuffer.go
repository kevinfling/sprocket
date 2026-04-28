package sprocket

import (
	"sync"
	"time"
)

// ringBuffer is a fixed-size circular buffer for *Message.
// It uses a mutex but operations are extremely short (pointer copies).
// This outperforms channels for high-throughput batched scenarios.
type ringBuffer struct {
	mu   sync.Mutex
	buf  []*queueEntry
	head int
	tail int
	size int
	cap  int
}

type queueEntry struct {
	msg      *Message
	deadline time.Duration // 0 = use default
}

func newRingBuffer(capacity int) *ringBuffer {
	return &ringBuffer{
		buf: make([]*queueEntry, capacity),
		cap: capacity,
	}
}

// enqueue adds a message copy to the buffer. Returns false if full.
func (r *ringBuffer) enqueue(mt MessageType, data []byte, deadline time.Duration) bool {
	msg := AcquireMessage()
	msg.InitPooled(data, mt)

	r.mu.Lock()
	if r.size == r.cap {
		r.mu.Unlock()
		ReleaseMessage(msg)
		return false
	}
	r.buf[r.tail] = &queueEntry{msg: msg, deadline: deadline}
	r.tail = (r.tail + 1) % r.cap
	r.size++
	r.mu.Unlock()
	return true
}

// dequeue removes and returns the oldest message. Returns ok=false if empty.
func (r *ringBuffer) dequeue() (*queueEntry, bool) {
	r.mu.Lock()
	if r.size == 0 {
		r.mu.Unlock()
		return nil, false
	}
	ent := r.buf[r.head]
	r.buf[r.head] = nil // help GC
	r.head = (r.head + 1) % r.cap
	r.size--
	r.mu.Unlock()
	return ent, true
}

// length returns the current number of queued messages.
func (r *ringBuffer) length() int {
	r.mu.Lock()
	n := r.size
	r.mu.Unlock()
	return n
}
