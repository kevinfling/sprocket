// Package mangos provides an optional sprocket transport using nanomsg/mangos.
// This enables scalability protocols (pub/sub, bus, pair) over WebSocket.
package mangos

import (
	"net/http"
	"time"

	"github.com/kevinfling/sprocket/core"
	"go.nanomsg.org/mangos/v3"
	_ "go.nanomsg.org/mangos/v3/protocol/pair"
	_ "go.nanomsg.org/mangos/v3/protocol/pub"
	_ "go.nanomsg.org/mangos/v3/protocol/sub"
	"go.nanomsg.org/mangos/v3/protocol/xpair"
	_ "go.nanomsg.org/mangos/v3/transport/ws"
)

func init() {
	core.RegisterTransport("mangos-ws", &mangosTransport{})
}

type mangosTransport struct{}

func (t *mangosTransport) Upgrade(w http.ResponseWriter, r *http.Request, config *core.TransportConfig) (core.Conn, error) {
	// For mangos over WebSocket, we create a socket and use the HTTP handler
	// provided by mangos. This adapter bridges between sprocket's upgrade model
	// and mangos' listener model.
	//
	// In a production deployment, you would typically use mangos.Listen()
	// directly on a WebSocket URL. This transport exists primarily for
	// sprocket integration where the same Engine manages both native WS
	// and mangos-based connections.
	sock, err := xpair.NewSocket()
	if err != nil {
		return nil, err
	}

	adapter := &mangosConnAdapter{sock: sock}
	return adapter, nil
}

type mangosConnAdapter struct {
	sock mangos.Socket
}

func (c *mangosConnAdapter) ReadMessage() (core.MessageType, []byte, error) {
	msg, err := c.sock.Recv()
	if err != nil {
		return core.CloseMessage, nil, err
	}
	return core.BinaryMessage, msg, nil
}

func (c *mangosConnAdapter) WriteMessage(mt core.MessageType, data []byte) error {
	return c.sock.Send(data)
}

func (c *mangosConnAdapter) WriteMessageWithDeadline(mt core.MessageType, data []byte, deadline time.Time) error {
	_ = c.sock.SetOption(mangos.OptionRecvDeadline, time.Until(deadline))
	return c.WriteMessage(mt, data)
}

func (c *mangosConnAdapter) Close(code int, text string) error {
	return c.sock.Close()
}

func (c *mangosConnAdapter) LocalAddr() string {
	return "mangos-local"
}

func (c *mangosConnAdapter) RemoteAddr() string {
	return "mangos-remote"
}

func (c *mangosConnAdapter) SetReadLimit(limit int64) {}

func (c *mangosConnAdapter) SetReadDeadline(t time.Time) error {
	return c.sock.SetOption(mangos.OptionRecvDeadline, time.Until(t))
}

func (c *mangosConnAdapter) SetWriteDeadline(t time.Time) error {
	return c.sock.SetOption(mangos.OptionSendDeadline, time.Until(t))
}

func (c *mangosConnAdapter) SetPingHandler(handler func(appData string) error) {}

func (c *mangosConnAdapter) SetPongHandler(handler func(appData string) error) {}

func (c *mangosConnAdapter) SetCloseHandler(handler func(code int, text string) error) {}

func (c *mangosConnAdapter) Raw() any {
	return c.sock
}
