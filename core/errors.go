package core

import (
	"errors"
	"fmt"
)

// Common errors returned by sprocket.
var (
	ErrHubClosed             = errors.New("sprocket: hub is closed")
	ErrSessionClosed         = errors.New("sprocket: session is closed")
	ErrWriteClosed           = errors.New("sprocket: write to closed session")
	ErrMessageBufferFull     = errors.New("sprocket: message buffer full")
	ErrInvalidMessageType    = errors.New("sprocket: invalid message type")
	ErrTransportNotAvailable = errors.New("sprocket: transport not available")
	ErrRoomNotFound          = errors.New("sprocket: room not found")
	ErrTimeout               = errors.New("sprocket: operation timed out")
)

// CloseError represents a WebSocket close error with code and text.
type CloseError struct {
	Code int
	Text string
}

func (e *CloseError) Error() string {
	return fmt.Sprintf("sprocket: close error (code=%d, text=%s)", e.Code, e.Text)
}
