package sprocket

import (
	"testing"
)

// BenchmarkEngineBroadcast measures broadcast throughput with no sessions.
// It establishes a baseline for the broadcast path overhead.
func BenchmarkEngineBroadcast(b *testing.B) {
	e := New(WithHubShards(64))
	defer e.Close()
	payload := []byte("hello world benchmark payload")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = e.Broadcast(payload)
	}
}

// BenchmarkHubSnapshot measures the cost of snapshotting sessions.
func BenchmarkHubSnapshot(b *testing.B) {
	h := newHub(32, nil)
	for i := 0; i < 10000; i++ {
		h.register(&Session{ID: string(rune('a'+i%26)) + string(rune(i))})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = h.snapshot()
	}
}

// BenchmarkHubIterate measures iteration overhead.
func BenchmarkHubIterate(b *testing.B) {
	h := newHub(32, nil)
	for i := 0; i < 10000; i++ {
		h.register(&Session{ID: string(rune('a'+i%26)) + string(rune(i))})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		count := 0
		h.iterate(func(s *Session) bool {
			count++
			return true
		})
		_ = count
	}
}

// BenchmarkRingBufferEnqueueDequeue measures queue throughput.
func BenchmarkRingBufferEnqueueDequeue(b *testing.B) {
	rb := newRingBuffer(1024)
	payload := []byte("test")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rb.enqueue(TextMessage, payload, 0)
		ent, ok := rb.dequeue()
		if ok {
			ReleaseMessage(ent.msg)
		}
	}
}

// BenchmarkMessagePool measures acquire/release overhead.
func BenchmarkMessagePool(b *testing.B) {
	payload := []byte("pool test")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m := CopyToPooled(payload, TextMessage)
		ReleaseMessage(m)
	}
}

// BenchmarkSessionWriteMessage measures session write enqueue.
func BenchmarkSessionWriteMessage(b *testing.B) {
	e := New(WithTransport("mock"), WithMessageBufferSize(1024))
	defer e.Close()
	s := newSession("bench", nil, &mockConn{}, e)
	payload := make([]byte, 128)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = s.Write(payload)
	}
}

// BenchmarkRoomBroadcast measures room broadcast with many members.
func BenchmarkRoomBroadcast(b *testing.B) {
	e := New(WithHubShards(32), WithTransport("mock"))
	defer e.Close()
	r := newRoom("bench", e, 32)
	for i := 0; i < 1000; i++ {
		r.Join(newSession(string(rune('a'+i%26))+string(rune(i)), nil, &mockConn{}, e))
	}
	payload := []byte("room broadcast")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Broadcast(payload)
	}
}

// BenchmarkConcurrentBroadcasts measures concurrent broadcast safety.
func BenchmarkConcurrentBroadcasts(b *testing.B) {
	e := New(WithHubShards(64), WithTransport("mock"))
	defer e.Close()
	for i := 0; i < 1000; i++ {
		e.hub.register(newSession(string(rune('a'+i%26))+string(rune(i)), nil, &mockConn{}, e))
	}
	payload := []byte("concurrent")
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = e.Broadcast(payload)
		}
	})
}

// BenchmarkEngineSessionCount is an atomic load benchmark.
func BenchmarkEngineSessionCount(b *testing.B) {
	e := New()
	defer e.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = e.SessionCount()
	}
}

// BenchmarkAcquireReleaseBuffer measures buffer pool performance.
func BenchmarkAcquireReleaseBuffer(b *testing.B) {
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf := acquireBuffer(512)
		releaseBuffer(buf)
	}
}

// BenchmarkShardedHubRegister measures hub registration throughput.
func BenchmarkShardedHubRegister(b *testing.B) {
	h := newHub(64, nil)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s := &Session{ID: string(rune('a' + i%26))}
		h.register(s)
		h.unregister(s)
	}
}
