package sprocket

import (
	"hash/fnv"
	"sync"
	"sync/atomic"
)

// hub manages all active sessions using sharding to reduce lock contention.
type hub struct {
	shards []*hubShard
	closed atomic.Bool
	count  atomic.Int64
}

type hubShard struct {
	mu       sync.RWMutex
	sessions map[string]*Session
}

func newHub(numShards int) *hub {
	if numShards <= 0 {
		numShards = DefaultHubShards
	}
	h := &hub{
		shards: make([]*hubShard, numShards),
	}
	for i := 0; i < numShards; i++ {
		h.shards[i] = &hubShard{sessions: make(map[string]*Session)}
	}
	return h
}

func (h *hub) shardFor(id string) *hubShard {
	hh := fnv.New32a()
	_, _ = hh.Write([]byte(id))
	return h.shards[hh.Sum32()%uint32(len(h.shards))]
}

func (h *hub) register(s *Session) {
	if h.closed.Load() {
		return
	}
	sh := h.shardFor(s.ID)
	sh.mu.Lock()
	sh.sessions[s.ID] = s
	sh.mu.Unlock()
	h.count.Add(1)
}

func (h *hub) unregister(s *Session) {
	sh := h.shardFor(s.ID)
	sh.mu.Lock()
	delete(sh.sessions, s.ID)
	sh.mu.Unlock()
	h.count.Add(-1)
}

func (h *hub) session(id string) (*Session, bool) {
	sh := h.shardFor(id)
	sh.mu.RLock()
	s, ok := sh.sessions[id]
	sh.mu.RUnlock()
	return s, ok
}

func (h *hub) isClosed() bool {
	return h.closed.Load()
}

func (h *hub) close() {
	if !h.closed.CompareAndSwap(false, true) {
		return
	}
	var all []*Session
	for _, sh := range h.shards {
		sh.mu.RLock()
		for _, s := range sh.sessions {
			all = append(all, s)
		}
		sh.mu.RUnlock()
	}
	for _, s := range all {
		s.Close()
	}
}

// broadcast sends a message to all sessions matching the filter.
// If filter is nil, all sessions receive the message.
// The message is NOT copied; it must not be modified after calling broadcast.
func (h *hub) broadcast(msg *Message, filter func(*Session) bool) {
	if h.closed.Load() {
		return
	}
	for _, sh := range h.shards {
		sh.mu.RLock()
		for _, s := range sh.sessions {
			if filter != nil && !filter(s) {
				continue
			}
			_ = s.writeMessage(msg.Type, msg.Payload, 0)
		}
		sh.mu.RUnlock()
	}
}

// broadcastBytes sends raw bytes to all sessions matching the filter.
// This variant avoids Message allocation by encoding once and writing raw.
func (h *hub) broadcastBytes(data []byte, mt MessageType, filter func(*Session) bool) {
	if h.closed.Load() {
		return
	}
	for _, sh := range h.shards {
		sh.mu.RLock()
		for _, s := range sh.sessions {
			if filter != nil && !filter(s) {
				continue
			}
			_ = s.writeMessage(mt, data, 0)
		}
		sh.mu.RUnlock()
	}
}

// iterate calls fn for every session. If fn returns false, iteration stops.
func (h *hub) iterate(fn func(*Session) bool) {
	if h.closed.Load() {
		return
	}
	for _, sh := range h.shards {
		sh.mu.RLock()
		for _, s := range sh.sessions {
			if !fn(s) {
				sh.mu.RUnlock()
				return
			}
		}
		sh.mu.RUnlock()
	}
}

// snapshot returns a slice of all current sessions.
// Use sparingly; it allocates and holds locks across all shards.
func (h *hub) snapshot() []*Session {
	all := make([]*Session, 0, h.count.Load())
	for _, sh := range h.shards {
		sh.mu.RLock()
		for _, s := range sh.sessions {
			all = append(all, s)
		}
		sh.mu.RUnlock()
	}
	return all
}

// snapshotFiltered returns sessions matching the predicate.
func (h *hub) snapshotFiltered(filter func(*Session) bool) []*Session {
	var out []*Session
	for _, sh := range h.shards {
		sh.mu.RLock()
		for _, s := range sh.sessions {
			if filter(s) {
				out = append(out, s)
			}
		}
		sh.mu.RUnlock()
	}
	return out
}
