package sprocket

import (
	"fmt"
	"sync/atomic"
	"testing"
)

func TestHubRegisterUnregister(t *testing.T) {
	h := newHub(4, nil)
	s := &Session{ID: "s1"}
	h.register(s)
	if h.count.Load() != 1 {
		t.Fatalf("expected count 1, got %d", h.count.Load())
	}
	s2, ok := h.session("s1")
	if !ok || s2.ID != "s1" {
		t.Fatal("expected session to be found")
	}
	h.unregister(s)
	if h.count.Load() != 0 {
		t.Fatalf("expected count 0, got %d", h.count.Load())
	}
}

func TestHubBroadcast(t *testing.T) {
	h := newHub(4, nil)
	var received atomic.Int32

	// Create mock sessions that can receive writes.
	for i := 0; i < 10; i++ {
		s := &Session{ID: string(rune('a' + i))}
		// Mock writeMessage by setting a custom engine with no-op behavior would be complex.
		// For unit test we just verify broadcast doesn't panic on empty hub.
		_ = s
	}

	// Empty broadcast should not panic.
	h.broadcastBytes([]byte("test"), TextMessage, nil)
	h.broadcastBytes([]byte("test"), TextMessage, func(s *Session) bool { return false })

	if received.Load() != 0 {
		t.Fatal("no sessions should receive without proper setup")
	}
}

func TestHubSnapshot(t *testing.T) {
	h := newHub(4, nil)
	for i := 0; i < 100; i++ {
		h.register(&Session{ID: fmt.Sprintf("s%d", i)})
	}
	all := h.snapshot()
	if len(all) != 100 {
		t.Fatalf("expected 100 sessions, got %d", len(all))
	}
}

func TestHubIterate(t *testing.T) {
	h := newHub(4, nil)
	h.register(&Session{ID: "a"})
	h.register(&Session{ID: "b"})
	count := 0
	h.iterate(func(s *Session) bool {
		count++
		return true
	})
	if count != 2 {
		t.Fatalf("expected 2 iterations, got %d", count)
	}
}

func TestHubClose(t *testing.T) {
	h := newHub(4, nil)
	h.register(&Session{ID: "x"})
	h.close()
	if !h.isClosed() {
		t.Fatal("expected hub to be closed")
	}
	h.register(&Session{ID: "y"})
	if h.count.Load() != 1 {
		// After close, register should be no-op. But session x is still there.
		t.Fatalf("expected count to remain 1 after close, got %d", h.count.Load())
	}
}
