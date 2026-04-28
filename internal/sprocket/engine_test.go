package sprocket

import (
	"testing"
)

func TestNewEngine(t *testing.T) {
	e := New(WithHubShards(16), WithMessageBufferSize(64))
	if e == nil {
		t.Fatal("expected non-nil engine")
	}
	if e.config.HubShards != 16 {
		t.Fatalf("expected 16 shards, got %d", e.config.HubShards)
	}
	if e.config.MessageBufferSize != 64 {
		t.Fatalf("expected buffer size 64, got %d", e.config.MessageBufferSize)
	}
	e.Close()
}

func TestEngineSessionCount(t *testing.T) {
	e := New(WithTransport("mock"))
	if e.SessionCount() != 0 {
		t.Fatalf("expected 0 sessions, got %d", e.SessionCount())
	}
	e.Close()
}

func TestEngineBroadcastFilter(t *testing.T) {
	e := New(WithTransport("mock"))
	called := false
	e.HandleMessage(func(s *Session, msg []byte) {
		called = true
	})
	// Without real connections, broadcast should not panic.
	_ = e.Broadcast([]byte("hello"))
	_ = e.BroadcastFilter([]byte("hello"), func(s *Session) bool { return true })
	_ = e.BroadcastBinary([]byte{0x01})
	_ = e.BroadcastBinaryFilter([]byte{0x01}, func(s *Session) bool { return true })
	if called {
		t.Fatal("message handler should not be called without connections")
	}
	e.Close()
}

func TestEngineRoom(t *testing.T) {
	e := New(WithHubShards(8))
	r1 := e.Room("test")
	r2 := e.Room("test")
	if r1 != r2 {
		t.Fatal("expected same room instance")
	}
	if r1.Name() != "test" {
		t.Fatalf("expected room name test, got %s", r1.Name())
	}

	e.DeleteRoom("test")
	rooms := e.Rooms()
	for _, name := range rooms {
		if name == "test" {
			t.Fatal("expected room to be deleted")
		}
	}
	e.Close()
}

func TestEngineClose(t *testing.T) {
	e := New()
	if err := e.Close(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := e.Close(); err != nil {
		t.Fatalf("second close should be safe: %v", err)
	}
}

func TestEngineHandlers(t *testing.T) {
	e := New()

	e.HandleConnect(func(s *Session) {})
	e.HandleDisconnect(func(s *Session) {})
	e.HandleMessage(func(s *Session, msg []byte) {})
	e.HandleMessageBinary(func(s *Session, msg []byte) {})
	e.HandleError(func(s *Session, err error) {})
	e.HandlePong(func(s *Session) {})

	// Verify handlers are set (not executed without connections).
	if e.connectHandler == nil || e.disconnectHandler == nil {
		t.Fatal("handlers should be set")
	}
	e.Close()
}
