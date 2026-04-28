package sprocket

import "github.com/kevinfling/sprocket/core"

type MessageType = core.MessageType

const (
	TextMessage   = core.TextMessage
	BinaryMessage = core.BinaryMessage
	CloseMessage  = core.CloseMessage
	PingMessage   = core.PingMessage
	PongMessage   = core.PongMessage
)

type Transport = core.Transport
type Conn = core.Conn
type TransportConfig = core.TransportConfig
type CloseError = core.CloseError
type Message = core.Message

var (
	ErrHubClosed             = core.ErrHubClosed
	ErrSessionClosed         = core.ErrSessionClosed
	ErrWriteClosed           = core.ErrWriteClosed
	ErrMessageBufferFull     = core.ErrMessageBufferFull
	ErrInvalidMessageType    = core.ErrInvalidMessageType
	ErrTransportNotAvailable = core.ErrTransportNotAvailable
	ErrRoomNotFound          = core.ErrRoomNotFound
	ErrTimeout               = core.ErrTimeout
)

var (
	AcquireMessage = core.AcquireMessage
	ReleaseMessage = core.ReleaseMessage
	CopyToPooled   = core.CopyToPooled
	MessageToBytes = core.MessageToBytes
	AcquireBuffer  = core.AcquireBuffer
	ReleaseBuffer  = core.ReleaseBuffer
)

var (
	RegisterTransport    = core.RegisterTransport
	SetDefaultTransport  = core.SetDefaultTransport
)
