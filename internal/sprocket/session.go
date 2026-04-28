package sprocket

import (
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

const (
	sessionStateOpen uint32 = iota
	sessionStateClosing
	sessionStateClosed
)

// Session represents a single WebSocket connection.
// It is designed for minimal allocations and lock-free reads of state.
type Session struct {
	// ID is a unique identifier for this session.
	ID string
	// Request is the HTTP upgrade request.
	Request *http.Request

	// keys holds session-local key/value pairs.
	// Use sync.Map for lock-free reads; writes are rare in hot paths.
	keys sync.Map

	// conn is the underlying WebSocket connection.
	conn Conn

	// engine back-reference for callbacks and config.
	engine *Engine

	// state is the session lifecycle state (atomic).
	state atomic.Uint32

	// writeQueue is a ring buffer of outbound messages.
	writeQueue *ringBuffer

	// writeSignal is used to wake the write pump (1 = signal pending, 0 = none).
	writeSignal atomic.Uint32

	// writeMu serializes access to the connection write path.
	writeMu sync.Mutex

	// flushTimer triggers periodic write flushing for low-latency coalescing.
	flushTimer *time.Timer

	// closedChan is closed when the session enters closed state.
	closedChan chan struct{}

	// lastPong stores the unix nano time of the last received pong.
	lastPong atomic.Int64

	// writeDeadline allows overriding the default WriteWait for a single message.
	writeDeadline atomic.Int64
}

// newSession creates a new session with pre-allocated resources.
func newSession(id string, req *http.Request, conn Conn, engine *Engine) *Session {
	s := &Session{
		ID:         id,
		Request:    req,
		conn:       conn,
		engine:     engine,
		writeQueue: newRingBuffer(engine.config.MessageBufferSize),
		closedChan: make(chan struct{}),
	}
	s.state.Store(sessionStateOpen)
	s.lastPong.Store(time.Now().UnixNano())
	s.writeDeadline.Store(0)
	return s
}

// IsOpen reports whether the session is still open (atomic, lock-free).
func (s *Session) IsOpen() bool {
	return s.state.Load() == sessionStateOpen
}

// IsClosed reports whether the session is fully closed.
func (s *Session) IsClosed() bool {
	return s.state.Load() == sessionStateClosed
}

// LocalAddr returns the local network address.
func (s *Session) LocalAddr() string {
	return s.conn.LocalAddr()
}

// RemoteAddr returns the remote network address.
func (s *Session) RemoteAddr() string {
	return s.conn.RemoteAddr()
}

// Set stores a key/value pair in the session.
func (s *Session) Set(key string, value any) {
	s.keys.Store(key, value)
}

// Get retrieves a value from the session.
func (s *Session) Get(key string) (any, bool) {
	return s.keys.Load(key)
}

// MustGet retrieves a value or panics if absent.
func (s *Session) MustGet(key string) any {
	v, ok := s.keys.Load(key)
	if !ok {
		panic("sprocket: key \"" + key + "\" does not exist")
	}
	return v
}

// Delete removes a key from the session.
func (s *Session) Delete(key string) {
	s.keys.Delete(key)
}

// Write enqueues a text message to be sent asynchronously.
// Returns ErrSessionClosed if the session is not open.
func (s *Session) Write(data []byte) error {
	return s.writeMessage(TextMessage, data, 0)
}

// WriteBinary enqueues a binary message to be sent asynchronously.
func (s *Session) WriteBinary(data []byte) error {
	return s.writeMessage(BinaryMessage, data, 0)
}

// WriteWithDeadline enqueues a text message with a custom write deadline.
// If deadline is zero, the engine default is used.
func (s *Session) WriteWithDeadline(data []byte, deadline time.Duration) error {
	return s.writeMessage(TextMessage, data, deadline)
}

// WriteBinaryWithDeadline enqueues a binary message with a custom write deadline.
func (s *Session) WriteBinaryWithDeadline(data []byte, deadline time.Duration) error {
	return s.writeMessage(BinaryMessage, data, deadline)
}

// writeMessage enqueues a message. It makes a copy of data so the caller
// can reuse their buffer immediately.
func (s *Session) writeMessage(mt MessageType, data []byte, deadline time.Duration) error {
	if s.state.Load() != sessionStateOpen {
		return ErrSessionClosed
	}

	// Fast path: try to enqueue without allocation.
	if !s.writeQueue.enqueue(mt, data, deadline) {
		// Buffer full: invoke error handler but don't block caller.
		if s.engine.errorHandler != nil {
			s.engine.errorHandler(s, ErrMessageBufferFull)
		}
		return ErrMessageBufferFull
	}

	// Signal the write pump that data is available.
	if s.writeSignal.CompareAndSwap(0, 1) {
		select {
		case s.engine.writePumpSignal <- s:
		default:
			// Pump is already processing; signal will be cleared when it drains.
		}
	}
	return nil
}

// writeShared enqueues a pre-built shared Message and signals the write pump.
// The caller has already set m.refs to include this recipient.
// If the queue is full the ref is decremented and false is returned.
func (s *Session) writeShared(m *Message) bool {
	if s.state.Load() != sessionStateOpen {
		ReleaseMessage(m)
		return false
	}
	if !s.writeQueue.enqueueShared(m, 0) {
		ReleaseMessage(m)
		if s.engine.errorHandler != nil {
			s.engine.errorHandler(s, ErrMessageBufferFull)
		}
		return false
	}
	if s.writeSignal.CompareAndSwap(0, 1) {
		select {
		case s.engine.writePumpSignal <- s:
		default:
		}
	}
	return true
}

// writeSharedNoSignal enqueues a shared Message without touching the channel.
// Used by broadcast paths that will call engine.wakeWorkers once after all enqueues.
func (s *Session) writeSharedNoSignal(m *Message) bool {
	if s.state.Load() != sessionStateOpen {
		ReleaseMessage(m)
		return false
	}
	if !s.writeQueue.enqueueShared(m, 0) {
		ReleaseMessage(m)
		if s.engine.errorHandler != nil {
			s.engine.errorHandler(s, ErrMessageBufferFull)
		}
		return false
	}
	s.writeSignal.Store(1)
	return true
}

// Close gracefully closes the session by enqueueing a close message.
func (s *Session) Close() error {
	if !s.state.CompareAndSwap(sessionStateOpen, sessionStateClosing) {
		return ErrSessionClosed
	}
	s.writeMessage(CloseMessage, nil, 0)
	return nil
}

// CloseWithCode closes the session with a specific WebSocket close code and text.
func (s *Session) CloseWithCode(code int, text string) error {
	if !s.state.CompareAndSwap(sessionStateOpen, sessionStateClosing) {
		return ErrSessionClosed
	}
	// Encode close code + text into payload.
	payload := make([]byte, 2+len(text))
	payload[0] = byte(code >> 8)
	payload[1] = byte(code)
	copy(payload[2:], text)
	s.writeMessage(CloseMessage, payload, 0)
	return nil
}

// RawConn returns the underlying transport connection for advanced operations.
func (s *Session) RawConn() Conn {
	return s.conn
}

// readPump reads messages from the underlying connection until an error occurs.
func (s *Session) readPump() {
	s.conn.SetReadLimit(s.engine.config.MaxMessageSize)
	s.conn.SetReadDeadline(time.Now().Add(s.engine.config.PongWait))

	s.conn.SetPongHandler(func(appData string) error {
		s.lastPong.Store(time.Now().UnixNano())
		s.conn.SetReadDeadline(time.Now().Add(s.engine.config.PongWait))
		if s.engine.pongHandler != nil {
			s.engine.pongHandler(s)
		}
		return nil
	})

	s.conn.SetCloseHandler(func(code int, text string) error {
		if s.engine.closeHandler != nil {
			return s.engine.closeHandler(s, code, text)
		}
		return nil
	})

	for {
		mt, data, err := s.conn.ReadMessage()
		if err != nil {
			if s.engine.errorHandler != nil {
				s.engine.errorHandler(s, err)
			}
			break
		}

		if mt == TextMessage || mt == BinaryMessage {
			if s.engine.config.ConcurrentMessageHandling {
				// Copy data because it may be reused by the transport on next read.
				dup := make([]byte, len(data))
				copy(dup, data)
				go s.handleMessage(mt, dup)
			} else {
				s.handleMessage(mt, data)
			}
		}
		// Control messages (ping/pong/close) are handled by transport callbacks.
	}
}

func (s *Session) handleMessage(mt MessageType, data []byte) {
	switch mt {
	case TextMessage:
		if s.engine.messageHandler != nil {
			s.engine.messageHandler(s, data)
		}
	case BinaryMessage:
		if s.engine.messageHandlerBinary != nil {
			s.engine.messageHandlerBinary(s, data)
		}
	}
}

// drainAndClose flushes pending writes then closes the connection.
func (s *Session) drainAndClose() {
	if !s.state.CompareAndSwap(sessionStateClosing, sessionStateClosed) {
		// Already closed or not yet closing; force to closed.
		s.state.Store(sessionStateClosed)
	}
	// Flush any remaining messages with a short deadline.
	s.flushWrites(time.Now().Add(2 * time.Second))
	s.conn.Close(1000, "")
	close(s.closedChan)
}

// flushWrites writes all pending messages in the queue.
func (s *Session) flushWrites(deadline time.Time) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	for {
		ent, ok := s.writeQueue.dequeue()
		if !ok {
			break
		}
		msg := ent.msg
		_ = s.conn.SetWriteDeadline(deadline)
		_ = s.conn.WriteMessage(msg.Type, msg.Payload)
		ReleaseMessage(msg)
	}
}

// ping sends a ping frame.
func (s *Session) ping() {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_ = s.conn.SetWriteDeadline(time.Now().Add(s.engine.config.WriteWait))
	_ = s.conn.WriteMessage(PingMessage, nil)
}

// checkPong returns true if a pong was received within the expected window.
func (s *Session) checkPong() bool {
	last := time.Unix(0, s.lastPong.Load())
	return time.Since(last) < s.engine.config.PongWait
}
