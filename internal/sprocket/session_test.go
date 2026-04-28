package sprocket

import (
	"testing"
)

func TestSessionState(t *testing.T) {
	e := New(WithTransport("mock"))
	// Create a session manually with a mock conn.
	// We can't easily create a real session without an upgrade, but we can test the basics.
	s := &Session{ID: "test", engine: e}
	s.state.Store(sessionStateOpen)
	if !s.IsOpen() {
		t.Fatal("expected session to be open")
	}
	if s.IsClosed() {
		t.Fatal("expected session not to be closed")
	}
}

func TestSessionKeys(t *testing.T) {
	s := &Session{ID: "k1"}
	s.Set("foo", "bar")
	v, ok := s.Get("foo")
	if !ok || v != "bar" {
		t.Fatal("expected key foo=bar")
	}
	s.Delete("foo")
	_, ok = s.Get("foo")
	if ok {
		t.Fatal("expected key foo to be deleted")
	}
}

func TestSessionMustGet(t *testing.T) {
	s := &Session{ID: "k2"}
	s.Set("x", 42)
	if s.MustGet("x") != 42 {
		t.Fatal("expected MustGet to return 42")
	}
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic for missing key")
		}
	}()
	s.MustGet("missing")
}
