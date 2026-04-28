package sprocket

import (
	"testing"
)

func TestRingBufferEnqueueDequeue(t *testing.T) {
	rb := newRingBuffer(4)
	if ok := rb.enqueue(TextMessage, []byte("a"), 0); !ok {
		t.Fatal("expected enqueue to succeed")
	}
	if ok := rb.enqueue(TextMessage, []byte("b"), 0); !ok {
		t.Fatal("expected enqueue to succeed")
	}
	if ok := rb.enqueue(TextMessage, []byte("c"), 0); !ok {
		t.Fatal("expected enqueue to succeed")
	}
	if ok := rb.enqueue(TextMessage, []byte("d"), 0); !ok {
		t.Fatal("expected enqueue to succeed")
	}
	if ok := rb.enqueue(TextMessage, []byte("e"), 0); ok {
		t.Fatal("expected enqueue to fail on full buffer")
	}

	ent, ok := rb.dequeue()
	if !ok {
		t.Fatal("expected dequeue to succeed")
	}
	if string(ent.msg.Payload) != "a" {
		t.Fatalf("expected a, got %s", string(ent.msg.Payload))
	}
	ReleaseMessage(ent.msg)


	if rb.length() != 3 {
		t.Fatalf("expected length 3, got %d", rb.length())
	}
}
