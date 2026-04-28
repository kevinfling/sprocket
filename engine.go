package sprocket

import isp "github.com/kevinfling/sprocket/internal/sprocket"

// Public types re-exported from the internal implementation.
type Engine = isp.Engine
type Session = isp.Session
type Room = isp.Room
type HandlerFunc = isp.HandlerFunc
type MessageHandlerFunc = isp.MessageHandlerFunc
type ErrorHandlerFunc = isp.ErrorHandlerFunc
type CloseHandlerFunc = isp.CloseHandlerFunc

// New creates a new Engine with the given options.
func New(opts ...isp.Option) *isp.Engine {
	return isp.New(opts...)
}
