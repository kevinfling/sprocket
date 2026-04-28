package sprocket

import (
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"sync"
	"time"

	"github.com/kevinfling/sprocket/core"
)

// HandlerFunc is the signature for sprocket event handlers.
type HandlerFunc func(*Session)

// MessageHandlerFunc handles incoming messages.
type MessageHandlerFunc func(*Session, []byte)

// ErrorHandlerFunc handles errors.
type ErrorHandlerFunc func(*Session, error)

// CloseHandlerFunc handles close control frames.
type CloseHandlerFunc func(*Session, int, string) error

// Engine is the central WebSocket manager. It integrates with http.Handler
// and provides first-class Gin support via adapter functions.
type Engine struct {
	config    *Config
	transport Transport
	hub       *hub

	// Lifecycle hooks (set via Option or Handle* methods)
	connectHandler           HandlerFunc
	disconnectHandler        HandlerFunc
	pongHandler              HandlerFunc
	messageHandler           MessageHandlerFunc
	messageHandlerBinary     MessageHandlerFunc
	messageSentHandler       MessageHandlerFunc
	messageSentHandlerBinary MessageHandlerFunc
	errorHandler             ErrorHandlerFunc
	closeHandler             CloseHandlerFunc

	// writePumpSignal is used by sessions to signal their write pump.
	// Using a single channel with multiple workers reduces goroutine overhead.
	writePumpSignal chan *Session
	// numWorkers is the size of the write worker pool, used to bound
	// the number of wake signals sent during a broadcast.
	numWorkers int
	// stopWritePump signals the write worker pool to exit.
	stopWritePump chan struct{}

	// rooms holds named room instances.
	roomsMu sync.RWMutex
	rooms   map[string]*Room

	// shutdown coordination
	shutdownOnce sync.Once
	shutdownDone chan struct{}
}

// New creates a new Engine with default configuration.
func New(opts ...Option) *Engine {
	cfg := newDefaultConfig()
	for _, o := range opts {
		o(cfg)
	}
	if cfg.IDGenerator == nil {
		cfg.IDGenerator = defaultIDGenerator
	}

	// Select transport.
	trans := core.GetTransport(cfg.TransportName)
	if trans == nil {
		trans = core.DefaultTransport()
	}

	numWorkers := cfg.HubShards
	if numWorkers < 4 {
		numWorkers = 4
	}
	e := &Engine{
		config:          cfg,
		transport:       trans,
		writePumpSignal: make(chan *Session, cfg.MessageBufferSize*4),
		numWorkers:      numWorkers,
		stopWritePump:   make(chan struct{}),
		shutdownDone:    make(chan struct{}),
		rooms:           make(map[string]*Room),
	}
	e.hub = newHub(cfg.HubShards, e)
	// Start write worker pool.
	for i := 0; i < numWorkers; i++ {
		go e.writeWorker()
	}
	// Start ping pinger that checks all sessions.
	go e.pingWorker()
	return e
}

// HandleRequest upgrades an HTTP request to WebSocket and manages the session.
func (e *Engine) HandleRequest(w http.ResponseWriter, r *http.Request) error {
	return e.HandleRequestWithKeys(w, r, nil)
}

// HandleRequestWithKeys upgrades an HTTP request and attaches key/value metadata.
func (e *Engine) HandleRequestWithKeys(w http.ResponseWriter, r *http.Request, keys map[string]any) error {
	if e.hub.isClosed() {
		return ErrHubClosed
	}

	tcfg := &TransportConfig{
		ReadBufferSize:    e.config.ReadBufferSize,
		WriteBufferSize:   e.config.WriteBufferSize,
		MaxMessageSize:    e.config.MaxMessageSize,
		HandshakeTimeout:  e.config.HandshakeTimeout,
		CheckOrigin:       e.config.CheckOrigin,
		EnableCompression: e.config.EnableCompression,
		CompressLevel:     e.config.CompressLevel,
		Subprotocols:      e.config.Subprotocols,
	}

	conn, err := e.transport.Upgrade(w, r, tcfg)
	if err != nil {
		return err
	}

	session := newSession(e.config.IDGenerator(), r, conn, e)
	for k, v := range keys {
		session.Set(k, v)
	}

	e.hub.register(session)

	if e.connectHandler != nil {
		e.connectHandler(session)
	}

	// Start read pump (blocks until disconnect).
	session.readPump()

	// Read pump exited; clean up.
	session.drainAndClose()
	e.hub.unregister(session)

	if e.disconnectHandler != nil {
		e.disconnectHandler(session)
	}
	return nil
}

// HandleConnect registers a callback for new connections.
func (e *Engine) HandleConnect(fn HandlerFunc) {
	e.connectHandler = fn
}

// HandleDisconnect registers a callback for disconnections.
func (e *Engine) HandleDisconnect(fn HandlerFunc) {
	e.disconnectHandler = fn
}

// HandlePong registers a callback for pong frames.
func (e *Engine) HandlePong(fn HandlerFunc) {
	e.pongHandler = fn
}

// HandleMessage registers a callback for text messages.
func (e *Engine) HandleMessage(fn MessageHandlerFunc) {
	e.messageHandler = fn
}

// HandleMessageBinary registers a callback for binary messages.
func (e *Engine) HandleMessageBinary(fn MessageHandlerFunc) {
	e.messageHandlerBinary = fn
}

// HandleSentMessage registers a callback after a text message is sent.
func (e *Engine) HandleSentMessage(fn MessageHandlerFunc) {
	e.messageSentHandler = fn
}

// HandleSentMessageBinary registers a callback after a binary message is sent.
func (e *Engine) HandleSentMessageBinary(fn MessageHandlerFunc) {
	e.messageSentHandlerBinary = fn
}

// HandleError registers a callback for errors.
func (e *Engine) HandleError(fn ErrorHandlerFunc) {
	e.errorHandler = fn
}

// HandleClose registers a callback for close control frames.
func (e *Engine) HandleClose(fn CloseHandlerFunc) {
	e.closeHandler = fn
}

// Broadcast sends a text message to all connected sessions.
func (e *Engine) Broadcast(data []byte) error {
	if e.hub.isClosed() {
		return ErrHubClosed
	}
	e.hub.broadcastBytes(data, TextMessage, nil)
	return nil
}

// BroadcastBinary sends a binary message to all connected sessions.
func (e *Engine) BroadcastBinary(data []byte) error {
	if e.hub.isClosed() {
		return ErrHubClosed
	}
	e.hub.broadcastBytes(data, BinaryMessage, nil)
	return nil
}

// BroadcastFilter broadcasts a text message to sessions where fn returns true.
func (e *Engine) BroadcastFilter(data []byte, fn func(*Session) bool) error {
	if e.hub.isClosed() {
		return ErrHubClosed
	}
	e.hub.broadcastBytes(data, TextMessage, fn)
	return nil
}

// BroadcastBinaryFilter broadcasts a binary message with filtering.
func (e *Engine) BroadcastBinaryFilter(data []byte, fn func(*Session) bool) error {
	if e.hub.isClosed() {
		return ErrHubClosed
	}
	e.hub.broadcastBytes(data, BinaryMessage, fn)
	return nil
}

// Session returns a session by ID if it exists.
func (e *Engine) Session(id string) (*Session, bool) {
	return e.hub.session(id)
}

// Sessions returns a snapshot of all current sessions.
func (e *Engine) Sessions() []*Session {
	return e.hub.snapshot()
}

// SessionCount returns the number of connected sessions (approximate, atomic).
func (e *Engine) SessionCount() int64 {
	return e.hub.count.Load()
}

// Close shuts down the engine, closing all sessions.
func (e *Engine) Close() error {
	e.shutdownOnce.Do(func() {
		e.hub.close()
		close(e.stopWritePump)
		// Wait for write workers to drain (best effort).
		time.Sleep(100 * time.Millisecond)
		close(e.shutdownDone)
	})
	return nil
}

// wakeWorkers sends up to numWorkers signals into writePumpSignal using a
// sentinel nil value. Workers treat nil as a no-op probe that causes them to
// drain whatever is already queued via the periodic ticker path.
// This lets broadcast callers issue one wake per worker instead of one per session.
func (e *Engine) wakeWorkers() {
	// Send at most numWorkers signals; stop early if channel is full.
	for i := 0; i < e.numWorkers; i++ {
		select {
		case e.writePumpSignal <- nil:
		default:
			return
		}
	}
}

// writeWorker processes write signals from sessions.
// Each worker handles a batch of sessions to amortize scheduling cost.
func (e *Engine) writeWorker() {
	ticker := time.NewTicker(e.config.WriteFlushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-e.stopWritePump:
			return
		case s := <-e.writePumpSignal:
			if s != nil {
				e.flushSession(s)
			}
			// Drain additional signals for this worker to batch process.
		drain:
			for i := 0; i < e.config.BroadcastBatchSize; i++ {
				select {
				case s2 := <-e.writePumpSignal:
					if s2 != nil {
						e.flushSession(s2)
					}
				default:
					break drain
				}
			}
		case <-ticker.C:
			// Periodic flush for any sessions that didn't signal.
		}
	}
}

// flushSession writes all queued messages for a single session.
func (e *Engine) flushSession(s *Session) {
	if s.state.Load() != sessionStateOpen {
		return
	}
	// Clear the signal bit so the session can signal again.
	s.writeSignal.Store(0)

	deadline := time.Now().Add(e.config.WriteWait)
	s.writeMu.Lock()
	for {
		ent, ok := s.writeQueue.dequeue()
		if !ok {
			break
		}
		msg := ent.msg
		wd := ent.deadline
		if wd > 0 {
			_ = s.conn.SetWriteDeadline(time.Now().Add(wd))
		} else {
			_ = s.conn.SetWriteDeadline(deadline)
		}
		err := s.conn.WriteMessage(msg.Type, msg.Payload)
		if err != nil {
			if e.errorHandler != nil {
				e.errorHandler(s, err)
			}
			ReleaseMessage(msg)
			break
		}
		if msg.Type == TextMessage && e.messageSentHandler != nil {
			e.messageSentHandler(s, msg.Payload)
		}
		if msg.Type == BinaryMessage && e.messageSentHandlerBinary != nil {
			e.messageSentHandlerBinary(s, msg.Payload)
		}
		ReleaseMessage(msg)
	}
	s.writeMu.Unlock()
}

// pingWorker periodically pings all sessions and removes stale ones.
func (e *Engine) pingWorker() {
	ticker := time.NewTicker(e.config.PingPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-e.stopWritePump:
			return
		case <-ticker.C:
			if e.hub.isClosed() {
				return
			}
			now := time.Now()
			cutoff := now.Add(-e.config.PongWait)
			e.hub.iterate(func(s *Session) bool {
				lastPong := time.Unix(0, s.lastPong.Load())
				if lastPong.Before(cutoff) {
					go s.Close()
					return true
				}
				s.ping()
				return true
			})
		}
	}
}

func defaultIDGenerator() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
