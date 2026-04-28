package sprocket

import isp "github.com/kevinfling/sprocket/internal/sprocket"

type Config = isp.Config

const (
	DefaultMessageBufferSize   = isp.DefaultMessageBufferSize
	DefaultMaxMessageSize      = isp.DefaultMaxMessageSize
	DefaultReadBufferSize      = isp.DefaultReadBufferSize
	DefaultWriteBufferSize     = isp.DefaultWriteBufferSize
	DefaultWriteWait           = isp.DefaultWriteWait
	DefaultPongWait            = isp.DefaultPongWait
	DefaultPingPeriod          = isp.DefaultPingPeriod
	DefaultHandshakeTimeout    = isp.DefaultHandshakeTimeout
	DefaultHubShards           = isp.DefaultHubShards
	DefaultBroadcastBatchSize  = isp.DefaultBroadcastBatchSize
	DefaultWriteFlushInterval  = isp.DefaultWriteFlushInterval
	DefaultCompressionLevel    = isp.DefaultCompressionLevel
	DefaultBufferPoolSmallSize = isp.DefaultBufferPoolSmallSize
	DefaultBufferPoolLargeSize = isp.DefaultBufferPoolLargeSize
)
