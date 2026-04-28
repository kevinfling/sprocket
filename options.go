package sprocket

import isp "github.com/kevinfling/sprocket/internal/sprocket"

type Option = isp.Option

var (
	WithMessageBufferSize      = isp.WithMessageBufferSize
	WithMaxMessageSize         = isp.WithMaxMessageSize
	WithReadBufferSize         = isp.WithReadBufferSize
	WithWriteBufferSize        = isp.WithWriteBufferSize
	WithWriteWait              = isp.WithWriteWait
	WithPongWait               = isp.WithPongWait
	WithPingPeriod             = isp.WithPingPeriod
	WithHandshakeTimeout       = isp.WithHandshakeTimeout
	WithConcurrentMessageHandling = isp.WithConcurrentMessageHandling
	WithHubShards              = isp.WithHubShards
	WithBroadcastBatchSize     = isp.WithBroadcastBatchSize
	WithWriteFlushInterval     = isp.WithWriteFlushInterval
	WithCompression            = isp.WithCompression
	WithSubprotocols           = isp.WithSubprotocols
	WithCheckOrigin            = isp.WithCheckOrigin
	WithIDGenerator            = isp.WithIDGenerator
	WithTransport              = isp.WithTransport
)
