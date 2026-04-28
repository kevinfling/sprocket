package sprocket_test

import (
	"testing"

	sprocket "github.com/kevinfling/sprocket"
)

func BenchmarkEngineBroadcast(b *testing.B) {
	e := sprocket.New(sprocket.WithHubShards(64))
	defer e.Close()
	payload := []byte("hello world benchmark payload")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = e.Broadcast(payload)
	}
}

func BenchmarkEngineSessionCount(b *testing.B) {
	e := sprocket.New()
	defer e.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = e.SessionCount()
	}
}

func BenchmarkMessagePool(b *testing.B) {
	payload := []byte("pool test")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m := sprocket.CopyToPooled(payload, sprocket.TextMessage)
		sprocket.ReleaseMessage(m)
	}
}

func BenchmarkAcquireReleaseBuffer(b *testing.B) {
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf := sprocket.AcquireBuffer(512)
		sprocket.ReleaseBuffer(buf)
	}
}
