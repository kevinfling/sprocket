package sprocket_test

import (
	"testing"

	sprocket "github.com/kevinfling/sprocket"
)

func TestEngineCreateAndClose(t *testing.T) {
	e := sprocket.New(sprocket.WithTransport("mock"))
	if e == nil {
		t.Fatal("expected non-nil engine")
	}
	if err := e.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestEngineBroadcastNoSessions(t *testing.T) {
	e := sprocket.New(sprocket.WithTransport("mock"))
	defer e.Close()

	if err := e.Broadcast([]byte("hello")); err != nil {
		t.Fatalf("broadcast: %v", err)
	}
	if err := e.BroadcastBinary([]byte{1, 2, 3}); err != nil {
		t.Fatalf("broadcast binary: %v", err)
	}
}

func TestEngineSessionCount(t *testing.T) {
	e := sprocket.New(sprocket.WithTransport("mock"))
	defer e.Close()

	if n := e.SessionCount(); n != 0 {
		t.Fatalf("expected 0 sessions, got %d", n)
	}
}

func TestEngineRoomLifecycle(t *testing.T) {
	e := sprocket.New(sprocket.WithTransport("mock"))
	defer e.Close()

	r := e.Room("lobby")
	if r == nil {
		t.Fatal("expected non-nil room")
	}
	if r.Name() != "lobby" {
		t.Fatalf("expected name 'lobby', got %q", r.Name())
	}
	if r.MemberCount() != 0 {
		t.Fatalf("expected 0 members, got %d", r.MemberCount())
	}

	// Broadcast to empty room should not panic.
	r.Broadcast([]byte("test"))

	e.DeleteRoom("lobby")
	rooms := e.Rooms()
	for _, name := range rooms {
		if name == "lobby" {
			t.Fatal("expected room to be deleted")
		}
	}
}

func TestEngineBroadcastAfterClose(t *testing.T) {
	e := sprocket.New(sprocket.WithTransport("mock"))
	e.Close()

	if err := e.Broadcast([]byte("hello")); err != sprocket.ErrHubClosed {
		t.Fatalf("expected ErrHubClosed, got %v", err)
	}
}

func TestEngineHandlerRegistration(t *testing.T) {
	e := sprocket.New(sprocket.WithTransport("mock"))
	defer e.Close()

	e.HandleConnect(func(s *sprocket.Session) {})
	e.HandleDisconnect(func(s *sprocket.Session) {})
	e.HandleMessage(func(s *sprocket.Session, data []byte) {})
	e.HandleMessageBinary(func(s *sprocket.Session, data []byte) {})
	e.HandleError(func(s *sprocket.Session, err error) {})
}
