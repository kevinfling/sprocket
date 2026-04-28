package sprocket

import (
	"fmt"
	"testing"
)

func TestRoomJoinLeave(t *testing.T) {
	e := New(WithHubShards(4))
	r := newRoom("r1", e, 4)
	s1 := newSession("s1", nil, &mockConn{}, e)
	s2 := newSession("s2", nil, &mockConn{}, e)

	if !r.Join(s1) {
		t.Fatal("expected join to succeed")
	}
	if !r.Join(s2) {
		t.Fatal("expected join to succeed")
	}
	if r.MemberCount() != 2 {
		t.Fatalf("expected 2 members, got %d", r.MemberCount())
	}
	if !r.IsMember("s1") {
		t.Fatal("expected s1 to be member")
	}

	if !r.Leave(s1) {
		t.Fatal("expected leave to succeed")
	}
	if r.IsMember("s1") {
		t.Fatal("expected s1 to not be member")
	}

	// Broadcast should not panic.
	r.Broadcast([]byte("hello"))
	r.BroadcastBinary([]byte{0x01})

	r.Close()
	if !r.closed.Load() {
		t.Fatal("expected room to be closed")
	}
	if r.Join(s2) {
		t.Fatal("expected join to fail after close")
	}
	e.Close()
}

func TestRoomMembers(t *testing.T) {
	e := New(WithHubShards(2))
	r := newRoom("r2", e, 2)
	for i := 0; i < 50; i++ {
		r.Join(newSession(fmt.Sprintf("s%d", i), nil, &mockConn{}, e))
	}
	members := r.Members()
	if len(members) != 50 {
		t.Fatalf("expected 50 members, got %d", len(members))
	}
	e.Close()
}
