package core

import (
	"sync"
	"sync/atomic"
)

// Message represents a WebSocket message. It is pooled to reduce GC pressure.
type Message struct {
	Type MessageType
	// Payload is the message body. It may reference pooled memory.
	Payload []byte
	// refs is used for shared broadcast messages. When > 0, ReleaseMessage
	// decrements it and only returns to the pool when it reaches zero.
	// A zero value means single-owner (normal) mode.
	refs atomic.Int32
	// pooled indicates whether Payload comes from a buffer pool.
	pooled bool
	// buf references the pooled buffer if pooled is true.
	buf []byte
}

var messagePool = sync.Pool{
	New: func() any {
		return &Message{}
	},
}

// AcquireMessage gets a Message from the pool.
func AcquireMessage() *Message {
	return messagePool.Get().(*Message)
}

// ReleaseMessage returns a Message to the pool.
// For shared messages (refs > 0) it decrements the count and only recycles
// when the last reference is dropped. The Payload must not be used after calling this.
func ReleaseMessage(m *Message) {
	if m == nil {
		return
	}
	// If shared, decrement and bail unless this is the last reference.
	if m.refs.Load() > 0 && m.refs.Add(-1) > 0 {
		return
	}
	if m.pooled && m.buf != nil {
		releaseBuffer(m.buf)
		m.buf = nil
		m.pooled = false
	}
	m.Payload = nil
	m.Type = 0
	messagePool.Put(m)
}

// InitShared prepares a Message to be enqueued into n queues simultaneously.
// Each queue must call ReleaseMessage exactly once; the buffer is recycled only
// after the last release. n must be > 0.
func (m *Message) InitShared(src []byte, mt MessageType, n int32) {
	m.Type = mt
	if len(src) > 0 {
		m.buf = acquireBuffer(len(src))
		m.Payload = m.buf[:len(src)]
		copy(m.Payload, src)
		m.pooled = true
	}
	m.refs.Store(n)
}

var (
	poolSmall  = &sync.Pool{New: func() any { return make([]byte, 256) }}
	poolMedium = &sync.Pool{New: func() any { return make([]byte, 4096) }}
	poolLarge  = &sync.Pool{New: func() any { return make([]byte, 65536) }}
)

// AcquireBuffer gets a byte slice with capacity >= n from the appropriate pool.
// Exported so transport implementations can use the same pool.
func AcquireBuffer(n int) []byte {
	var b []byte
	switch {
	case n <= 256:
		b = poolSmall.Get().([]byte)
	case n <= 4096:
		b = poolMedium.Get().([]byte)
	case n <= 65536:
		b = poolLarge.Get().([]byte)
	default:
		return make([]byte, n)
	}
	if cap(b) < n {
		return make([]byte, n)
	}
	return b[:n]
}

// ReleaseBuffer returns a byte slice to its pool.
func ReleaseBuffer(b []byte) {
	if b == nil {
		return
	}
	n := cap(b)
	switch {
	case n == 256:
		poolSmall.Put(b)
	case n == 4096:
		poolMedium.Put(b)
	case n == 65536:
		poolLarge.Put(b)
	}
}

// acquireBuffer is the unexported alias used within this package.
func acquireBuffer(n int) []byte { return AcquireBuffer(n) }

// releaseBuffer is the unexported alias used within this package.
func releaseBuffer(b []byte) { ReleaseBuffer(b) }

// InitPooled sets the message payload using a pooled buffer copy of src.
// This is used by internal write queues that need to take ownership of the data.
func (m *Message) InitPooled(src []byte, mt MessageType) {
	m.Type = mt
	if len(src) > 0 {
		m.buf = acquireBuffer(len(src))
		m.Payload = m.buf[:len(src)]
		copy(m.Payload, src)
		m.pooled = true
	}
}

// CopyToPooled copies src into a pooled buffer and returns a Message.
// The returned Message must be released with ReleaseMessage.
func CopyToPooled(src []byte, mt MessageType) *Message {
	m := AcquireMessage()
	m.Type = mt
	if len(src) > 0 {
		m.buf = acquireBuffer(len(src))
		m.Payload = m.buf[:len(src)]
		copy(m.Payload, src)
		m.pooled = true
	}
	return m
}

// MessageToBytes returns a pooled byte slice containing the message.
// The caller must call ReleaseBuffer on the returned slice when done.
// Deprecated: use direct framing where possible.
func MessageToBytes(m *Message) []byte {
	if m == nil || len(m.Payload) == 0 {
		return nil
	}
	b := acquireBuffer(len(m.Payload))
	copy(b, m.Payload)
	return b[:len(m.Payload)]
}
