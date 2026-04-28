package sprocket

import (
	"bytes"
	"testing"
)

func TestMessagePool(t *testing.T) {
	m := AcquireMessage()
	if m == nil {
		t.Fatal("expected non-nil message")
	}
	m.Type = TextMessage
	m.Payload = []byte("hello")
	ReleaseMessage(m)

	m2 := AcquireMessage()
	// The pool may return the same object; that's fine.
	if m2 == nil {
		t.Fatal("expected non-nil message from pool")
	}
	ReleaseMessage(m2)
}

func TestCopyToPooled(t *testing.T) {
	src := []byte("test data")
	m := CopyToPooled(src, BinaryMessage)
	if m.Type != BinaryMessage {
		t.Fatal("expected binary type")
	}
	if !bytes.Equal(m.Payload, src) {
		t.Fatal("expected payload to match")
	}
	ReleaseMessage(m)
}

func TestBufferPool(t *testing.T) {
	b := acquireBuffer(100)
	if len(b) != 100 {
		t.Fatalf("expected length 100, got %d", len(b))
	}
	releaseBuffer(b)

	// Large buffer should not be pooled.
	big := acquireBuffer(100000)
	if len(big) != 100000 {
		t.Fatalf("expected length 100000, got %d", len(big))
	}
	releaseBuffer(big) // no-op for large buffers.
}
