package core

import (
	"net/http"
	"time"
)

// MessageType represents the type of a WebSocket message.
type MessageType uint8

const (
	// TextMessage denotes a text data message.
	TextMessage MessageType = iota + 1
	// BinaryMessage denotes a binary data message.
	BinaryMessage
	// CloseMessage denotes a close control message.
	CloseMessage
	// PingMessage denotes a ping control message.
	PingMessage
	// PongMessage denotes a pong control message.
	PongMessage
)

// Transport abstracts the underlying WebSocket implementation.
type Transport interface {
	Upgrade(w http.ResponseWriter, r *http.Request, config *TransportConfig) (Conn, error)
}

// TransportConfig holds transport-specific configuration.
type TransportConfig struct {
	ReadBufferSize    int
	WriteBufferSize   int
	MaxMessageSize    int64
	HandshakeTimeout  time.Duration
	CheckOrigin       func(r *http.Request) bool
	EnableCompression bool
	CompressLevel     int
	Subprotocols      []string
}

// Conn represents an active WebSocket connection.
type Conn interface {
	ReadMessage() (MessageType, []byte, error)
	WriteMessage(mt MessageType, data []byte) error
	WriteMessageWithDeadline(mt MessageType, data []byte, deadline time.Time) error
	Close(code int, text string) error
	LocalAddr() string
	RemoteAddr() string
	SetReadLimit(limit int64)
	SetReadDeadline(t time.Time) error
	SetWriteDeadline(t time.Time) error
	SetPingHandler(handler func(appData string) error)
	SetPongHandler(handler func(appData string) error)
	SetCloseHandler(handler func(code int, text string) error)
	Raw() any
}
