package sprocket

import (
	"sync"
	"sync/atomic"
)

// Room represents a topic that sessions can subscribe to for targeted broadcasting.
// Rooms use sharded maps internally to minimize lock contention during join/leave.
type Room struct {
	name   string
	engine *Engine
	shards []*roomShard
	count  atomic.Int64
	closed atomic.Bool
}

type roomShard struct {
	mu       sync.RWMutex
	sessions map[string]*Session
}

func newRoom(name string, engine *Engine, numShards int) *Room {
	if numShards <= 0 {
		numShards = engine.config.HubShards
	}
	r := &Room{
		name:   name,
		engine: engine,
		shards: make([]*roomShard, numShards),
	}
	for i := 0; i < numShards; i++ {
		r.shards[i] = &roomShard{sessions: make(map[string]*Session)}
	}
	return r
}

func (r *Room) shardFor(id string) *roomShard {
	return r.shards[fnv32a(id)%uint32(len(r.shards))]
}

// Join adds a session to the room. Returns false if the room is closed.
func (r *Room) Join(s *Session) bool {
	if r.closed.Load() {
		return false
	}
	sh := r.shardFor(s.ID)
	sh.mu.Lock()
	sh.sessions[s.ID] = s
	sh.mu.Unlock()
	r.count.Add(1)
	return true
}

// Leave removes a session from the room.
func (r *Room) Leave(s *Session) bool {
	sh := r.shardFor(s.ID)
	sh.mu.Lock()
	_, ok := sh.sessions[s.ID]
	delete(sh.sessions, s.ID)
	sh.mu.Unlock()
	if ok {
		r.count.Add(-1)
	}
	return ok
}

// IsMember reports whether a session is in the room.
func (r *Room) IsMember(sessionID string) bool {
	sh := r.shardFor(sessionID)
	sh.mu.RLock()
	_, ok := sh.sessions[sessionID]
	sh.mu.RUnlock()
	return ok
}

// Broadcast sends a text message to all members.
func (r *Room) Broadcast(data []byte) {
	r.broadcast(data, TextMessage)
}

// BroadcastBinary sends a binary message to all members.
func (r *Room) BroadcastBinary(data []byte) {
	r.broadcast(data, BinaryMessage)
}

func (r *Room) broadcast(data []byte, mt MessageType) {
	if r.closed.Load() {
		return
	}

	var recipients []*Session
	for _, sh := range r.shards {
		sh.mu.RLock()
		for _, s := range sh.sessions {
			recipients = append(recipients, s)
		}
		sh.mu.RUnlock()
	}
	if len(recipients) == 0 {
		return
	}

	msg := AcquireMessage()
	msg.InitShared(data, mt, int32(len(recipients)))
	for _, s := range recipients {
		s.writeSharedNoSignal(msg)
	}
	r.engine.wakeWorkers()
}

// Members returns a snapshot of current room members.
func (r *Room) Members() []*Session {
	var all []*Session
	for _, sh := range r.shards {
		sh.mu.RLock()
		for _, s := range sh.sessions {
			all = append(all, s)
		}
		sh.mu.RUnlock()
	}
	return all
}

// MemberCount returns the approximate number of members (atomic).
func (r *Room) MemberCount() int64 {
	return r.count.Load()
}

// Close removes all members and marks the room closed.
func (r *Room) Close() {
	if !r.closed.CompareAndSwap(false, true) {
		return
	}
	for _, sh := range r.shards {
		sh.mu.Lock()
		sh.sessions = make(map[string]*Session)
		sh.mu.Unlock()
	}
	r.count.Store(0)
}

// Name returns the room identifier.
func (r *Room) Name() string {
	return r.name
}

// --- Engine room management ---

// Room gets or creates a named room.
func (e *Engine) Room(name string) *Room {
	e.roomsMu.RLock()
	room, ok := e.rooms[name]
	e.roomsMu.RUnlock()
	if ok {
		return room
	}

	e.roomsMu.Lock()
	defer e.roomsMu.Unlock()
	room, ok = e.rooms[name]
	if ok {
		return room
	}
	room = newRoom(name, e, e.config.HubShards)
	e.rooms[name] = room
	return room
}

// DeleteRoom removes a room from the engine.
func (e *Engine) DeleteRoom(name string) {
	e.roomsMu.Lock()
	room, ok := e.rooms[name]
	delete(e.rooms, name)
	e.roomsMu.Unlock()
	if ok {
		room.Close()
	}
}

// Rooms returns a snapshot of all room names.
func (e *Engine) Rooms() []string {
	e.roomsMu.RLock()
	defer e.roomsMu.RUnlock()
	names := make([]string, 0, len(e.rooms))
	for name := range e.rooms {
		names = append(names, name)
	}
	return names
}
