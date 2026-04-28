package sprocket

import (
	"net/http"
	"time"
)

// Option configures an Engine.
type Option func(*Config)

// WithMessageBufferSize sets the session outbound queue capacity.
func WithMessageBufferSize(n int) Option {
	return func(c *Config) { c.MessageBufferSize = n }
}

// WithMaxMessageSize sets the maximum allowed message size.
func WithMaxMessageSize(n int64) Option {
	return func(c *Config) { c.MaxMessageSize = n }
}

// WithReadBufferSize sets the transport read buffer size.
func WithReadBufferSize(n int) Option {
	return func(c *Config) { c.ReadBufferSize = n }
}

// WithWriteBufferSize sets the transport write buffer size.
func WithWriteBufferSize(n int) Option {
	return func(c *Config) { c.WriteBufferSize = n }
}

// WithWriteWait sets the maximum write deadline duration.
func WithWriteWait(d time.Duration) Option {
	return func(c *Config) { c.WriteWait = d }
}

// WithPongWait sets the maximum time to wait for a pong response.
func WithPongWait(d time.Duration) Option {
	return func(c *Config) {
		c.PongWait = d
		if c.PingPeriod >= d {
			c.PingPeriod = d - 5*time.Second
		}
	}
}

// WithPingPeriod sets how often to send ping frames.
func WithPingPeriod(d time.Duration) Option {
	return func(c *Config) { c.PingPeriod = d }
}

// WithHandshakeTimeout sets the upgrade handshake timeout.
func WithHandshakeTimeout(d time.Duration) Option {
	return func(c *Config) { c.HandshakeTimeout = d }
}

// WithConcurrentMessageHandling enables a goroutine per received message.
func WithConcurrentMessageHandling() Option {
	return func(c *Config) { c.ConcurrentMessageHandling = true }
}

// WithHubShards sets the number of hub shards for reduced lock contention.
func WithHubShards(n int) Option {
	return func(c *Config) { c.HubShards = n }
}

// WithBroadcastBatchSize sets the write worker batch size.
func WithBroadcastBatchSize(n int) Option {
	return func(c *Config) { c.BroadcastBatchSize = n }
}

// WithWriteFlushInterval sets the interval for periodic write flushes.
func WithWriteFlushInterval(d time.Duration) Option {
	return func(c *Config) { c.WriteFlushInterval = d }
}

// WithCompression enables per-message deflate with the given level.
func WithCompression(level int) Option {
	return func(c *Config) {
		c.EnableCompression = true
		c.CompressLevel = level
	}
}

// WithSubprotocols sets the supported WebSocket subprotocols.
func WithSubprotocols(subprotocols ...string) Option {
	return func(c *Config) { c.Subprotocols = subprotocols }
}

// WithCheckOrigin sets the origin validation function.
func WithCheckOrigin(fn func(r *http.Request) bool) Option {
	return func(c *Config) { c.CheckOrigin = fn }
}

// WithIDGenerator sets a custom session ID generator.
func WithIDGenerator(fn func() string) Option {
	return func(c *Config) { c.IDGenerator = fn }
}

// WithTransport selects a registered transport by name.
func WithTransport(name string) Option {
	return func(c *Config) { c.TransportName = name }
}
