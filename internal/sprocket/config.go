package sprocket

import (
	"net/http"
	"time"
)

// Default configuration constants.
const (
	DefaultMessageBufferSize   = 256
	DefaultMaxMessageSize      = 64 * 1024
	DefaultReadBufferSize      = 4 * 1024
	DefaultWriteBufferSize     = 4 * 1024
	DefaultWriteWait           = 10 * time.Second
	DefaultPongWait            = 60 * time.Second
	DefaultPingPeriod          = 54 * time.Second
	DefaultHandshakeTimeout    = 5 * time.Second
	DefaultHubShards           = 32
	DefaultBroadcastBatchSize  = 128
	DefaultWriteFlushInterval  = 50 * time.Millisecond
	DefaultCompressionLevel    = 1 // BestSpeed for low latency
	DefaultBufferPoolSmallSize = 128
	DefaultBufferPoolLargeSize = 8192
)

// Config holds all configurable parameters for a sprocket Engine.
// Use Option functions to configure; zero value Config is not usable.
type Config struct {
	// MessageBufferSize is the capacity of each session's outbound message queue.
	MessageBufferSize int
	// MaxMessageSize is the maximum size in bytes for a message frame.
	MaxMessageSize int64
	// ReadBufferSize is the size of the transport read buffer.
	ReadBufferSize int
	// WriteBufferSize is the size of the transport write buffer.
	WriteBufferSize int
	// WriteWait is the maximum duration to wait for a write to complete.
	WriteWait time.Duration
	// PongWait is the maximum duration to wait for a pong response.
	PongWait time.Duration
	// PingPeriod is how often to send ping frames. Must be less than PongWait.
	PingPeriod time.Duration
	// HandshakeTimeout is the maximum duration for the WS handshake.
	HandshakeTimeout time.Duration
	// ConcurrentMessageHandling enables spawning a goroutine per incoming message.
	ConcurrentMessageHandling bool
	// HubShards is the number of shards in the session hub. More shards = less contention.
	HubShards int
	// BroadcastBatchSize is the maximum number of sessions processed per broadcast batch.
	BroadcastBatchSize int
	// WriteFlushInterval is how often to flush batched writes.
	WriteFlushInterval time.Duration
	// EnableCompression enables per-message deflate.
	EnableCompression bool
	// CompressLevel sets the compression level (1=BestSpeed, 9=BestCompression).
	CompressLevel int
	// Subprotocols lists supported WebSocket subprotocols.
	Subprotocols []string
	// CheckOrigin validates the origin of upgrade requests. Nil allows all.
	CheckOrigin func(r *http.Request) bool
	// IDGenerator generates unique session IDs. Defaults to crypto/rand based.
	IDGenerator func() string
	// TransportName selects the registered transport to use.
	TransportName string
}

func newDefaultConfig() *Config {
	return &Config{
		MessageBufferSize:  DefaultMessageBufferSize,
		MaxMessageSize:     DefaultMaxMessageSize,
		ReadBufferSize:     DefaultReadBufferSize,
		WriteBufferSize:    DefaultWriteBufferSize,
		WriteWait:          DefaultWriteWait,
		PongWait:           DefaultPongWait,
		PingPeriod:         DefaultPingPeriod,
		HandshakeTimeout:   DefaultHandshakeTimeout,
		HubShards:          DefaultHubShards,
		BroadcastBatchSize: DefaultBroadcastBatchSize,
		WriteFlushInterval: DefaultWriteFlushInterval,
		EnableCompression:  false,
		CompressLevel:      DefaultCompressionLevel,
		TransportName:      "gws",
	}
}
