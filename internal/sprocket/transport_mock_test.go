package sprocket

import (
	"errors"
	"net"
	"net/http"
	"sync"
	"time"
)

func init() {
	RegisterTransport("mock", &mockTransport{})
}

type mockTransport struct{}

func (t *mockTransport) Upgrade(w http.ResponseWriter, r *http.Request, config *TransportConfig) (Conn, error) {
	c1, _ := net.Pipe()
	// Return the server side; tests can use the other end as the client side.
	return &mockConn{conn: c1, reader: c1, writer: c1}, nil
}

type mockConn struct {
	conn         net.Conn
	reader       net.Conn
	writer       net.Conn
	readLimit    int64
	mu           sync.Mutex
	closed       bool
	pingHandler  func(string) error
	pongHandler  func(string) error
	closeHandler func(int, string) error
}

func (m *mockConn) ReadMessage() (MessageType, []byte, error) {
	if m.conn == nil {
		return CloseMessage, nil, errors.New("mock: no connection")
	}
	// Simple framing: 1 byte type + 4 bytes length + payload
	header := make([]byte, 5)
	if _, err := m.conn.Read(header); err != nil {
		return CloseMessage, nil, err
	}
	mt := MessageType(header[0])
	length := int(header[1])<<24 | int(header[2])<<16 | int(header[3])<<8 | int(header[4])
	if length > 0 {
		payload := make([]byte, length)
		if _, err := m.conn.Read(payload); err != nil {
			return CloseMessage, nil, err
		}
		return mt, payload, nil
	}
	return mt, nil, nil
}

func (m *mockConn) WriteMessage(mt MessageType, data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return errors.New("mock: connection closed")
	}
	if m.conn == nil {
		return nil
	}
	length := len(data)
	header := [5]byte{byte(mt), byte(length >> 24), byte(length >> 16), byte(length >> 8), byte(length)}
	if _, err := m.conn.Write(header[:]); err != nil {
		return err
	}
	if length > 0 {
		if _, err := m.conn.Write(data); err != nil {
			return err
		}
	}
	return nil
}

func (m *mockConn) WriteMessageWithDeadline(mt MessageType, data []byte, deadline time.Time) error {
	if m.conn != nil {
		_ = m.conn.SetWriteDeadline(deadline)
	}
	return m.WriteMessage(mt, data)
}

func (m *mockConn) Close(code int, text string) error {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	if m.conn == nil {
		return nil
	}
	return m.conn.Close()
}

func (m *mockConn) LocalAddr() string  { return "mock-local" }
func (m *mockConn) RemoteAddr() string { return "mock-remote" }

func (m *mockConn) SetReadLimit(limit int64) {
	m.readLimit = limit
}

func (m *mockConn) SetReadDeadline(t time.Time) error {
	if m.conn == nil {
		return nil
	}
	return m.conn.SetReadDeadline(t)
}

func (m *mockConn) SetWriteDeadline(t time.Time) error {
	if m.conn == nil {
		return nil
	}
	return m.conn.SetWriteDeadline(t)
}

func (m *mockConn) SetPingHandler(handler func(appData string) error) {
	m.pingHandler = handler
}

func (m *mockConn) SetPongHandler(handler func(appData string) error) {
	m.pongHandler = handler
}

func (m *mockConn) SetCloseHandler(handler func(code int, text string) error) {
	m.closeHandler = handler
}

func (m *mockConn) Raw() any {
	return m.conn
}
