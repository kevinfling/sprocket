package sprocket

import (
	"sync"
	"sync/atomic"
)

// hub manages all active sessions using sharding to reduce lock contention.
type hub struct {
	engine *Engine
	shards []*hubShard
	closed atomic.Bool
	count  atomic.Int64
}

// hubShard stores sessions in a flat slice for cache-friendly iteration,
// with a map index for O(1) lookup and deletion.
type hubShard struct {
	mu      sync.RWMutex
	slice   []*Session        // contiguous for fast scan
	index   map[string]int    // session ID → position in slice
}

func newHub(numShards int, engine *Engine) *hub {
	if numShards <= 0 {
		numShards = DefaultHubShards
	}
	h := &hub{
		engine: engine,
		shards: make([]*hubShard, numShards),
	}
	for i := 0; i < numShards; i++ {
		h.shards[i] = &hubShard{index: make(map[string]int)}
	}
	return h
}

func (h *hub) shardFor(id string) *hubShard {
	return h.shards[fnv32a(id)%uint32(len(h.shards))]
}

func (h *hub) register(s *Session) {
	if h.closed.Load() {
		return
	}
	sh := h.shardFor(s.ID)
	sh.mu.Lock()
	if _, exists := sh.index[s.ID]; !exists {
		sh.index[s.ID] = len(sh.slice)
		sh.slice = append(sh.slice, s)
	}
	sh.mu.Unlock()
	h.count.Add(1)
}

func (h *hub) unregister(s *Session) {
	sh := h.shardFor(s.ID)
	sh.mu.Lock()
	if i, ok := sh.index[s.ID]; ok {
		last := len(sh.slice) - 1
		if i != last {
			// Swap with tail and update the displaced session's index entry.
			sh.slice[i] = sh.slice[last]
			sh.index[sh.slice[i].ID] = i
		}
		sh.slice[last] = nil // release pointer for GC
		sh.slice = sh.slice[:last]
		delete(sh.index, s.ID)
	}
	sh.mu.Unlock()
	h.count.Add(-1)
}

func (h *hub) session(id string) (*Session, bool) {
	sh := h.shardFor(id)
	sh.mu.RLock()
	i, ok := sh.index[id]
	var s *Session
	if ok {
		s = sh.slice[i]
	}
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
		all = append(all, sh.slice...)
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
		for _, s := range sh.slice {
			if filter != nil && !filter(s) {
				continue
			}
			_ = s.writeMessage(msg.Type, msg.Payload, 0)
		}
		sh.mu.RUnlock()
	}
}

// broadcastBytes sends raw bytes to all sessions matching the filter using a
// single pooled Message shared across all recipients.
func (h *hub) broadcastBytes(data []byte, mt MessageType, filter func(*Session) bool) {
	if h.closed.Load() {
		return
	}

	var recipients []*Session
	for _, sh := range h.shards {
		sh.mu.RLock()
		for _, s := range sh.slice {
			if filter == nil || filter(s) {
				recipients = append(recipients, s)
			}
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
	h.engine.wakeWorkers()
}

// iterate calls fn for every session. If fn returns false, iteration stops.
func (h *hub) iterate(fn func(*Session) bool) {
	if h.closed.Load() {
		return
	}
	for _, sh := range h.shards {
		sh.mu.RLock()
		for _, s := range sh.slice {
			if !fn(s) {
				sh.mu.RUnlock()
				return
			}
		}
		sh.mu.RUnlock()
	}
}

// snapshot returns a slice of all current sessions.
func (h *hub) snapshot() []*Session {
	all := make([]*Session, 0, h.count.Load())
	for _, sh := range h.shards {
		sh.mu.RLock()
		all = append(all, sh.slice...)
		sh.mu.RUnlock()
	}
	return all
}

// snapshotFiltered returns sessions matching the predicate.
func (h *hub) snapshotFiltered(filter func(*Session) bool) []*Session {
	var out []*Session
	for _, sh := range h.shards {
		sh.mu.RLock()
		for _, s := range sh.slice {
			if filter(s) {
				out = append(out, s)
			}
		}
		sh.mu.RUnlock()
	}
	return out
}
