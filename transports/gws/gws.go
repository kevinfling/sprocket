package gws

import (
	"errors"
	"net/http"
	"time"

	"github.com/kevinfling/sprocket/core"
	"github.com/lxzan/gws"
)

func init() {
	core.RegisterTransport("gws", &gwsTransport{})
}

type gwsTransport struct{}

func (t *gwsTransport) Upgrade(w http.ResponseWriter, r *http.Request, config *core.TransportConfig) (core.Conn, error) {
	option := &gws.ServerOption{
		ReadBufferSize:      config.ReadBufferSize,
		WriteBufferSize:     config.WriteBufferSize,
		ReadMaxPayloadSize:  int(config.MaxMessageSize),
		WriteMaxPayloadSize: int(config.MaxMessageSize),
		HandshakeTimeout:    config.HandshakeTimeout,
		SubProtocols:        config.Subprotocols,
	}
	if config.EnableCompression {
		option.PermessageDeflate = gws.PermessageDeflate{
			Enabled:               true,
			Level:                 config.CompressLevel,
			Threshold:             512,
			PoolSize:              32,
			ServerContextTakeover: true,
			ClientContextTakeover: true,
		}
	}

	adapter := &gwsEventAdapter{
		msgCh: make(chan gwsMessage, 2),
		done:  make(chan struct{}),
	}
	upgrader := gws.NewUpgrader(adapter, option)
	gconn, err := upgrader.Upgrade(w, r)
	if err != nil {
		return nil, err
	}
	adapter.conn = gconn
	go adapter.conn.ReadLoop()
	return &gwsConnAdapter{adapter: adapter, raw: gconn}, nil
}

type gwsEventAdapter struct {
	conn   *gws.Conn
	msgCh  chan gwsMessage
	done   chan struct{}
	closed bool
}

type gwsMessage struct {
	opcode  gws.Opcode
	payload []byte
}

func (e *gwsEventAdapter) OnOpen(socket *gws.Conn) {}

func (e *gwsEventAdapter) OnClose(socket *gws.Conn, err error) {
	if !e.closed {
		e.closed = true
		close(e.done)
	}
}

func (e *gwsEventAdapter) OnPing(socket *gws.Conn, payload []byte) {}

func (e *gwsEventAdapter) OnPong(socket *gws.Conn, payload []byte) {}

func (e *gwsEventAdapter) OnMessage(socket *gws.Conn, message *gws.Message) {
	data := message.Bytes()
	var payload []byte
	if len(data) > 0 {
		payload = make([]byte, len(data))
		copy(payload, data)
	}
	op := message.Opcode
	message.Close()

	select {
	case e.msgCh <- gwsMessage{opcode: op, payload: payload}:
	case <-e.done:
	}
}

type gwsConnAdapter struct {
	adapter *gwsEventAdapter
	raw     *gws.Conn
}

func (c *gwsConnAdapter) ReadMessage() (core.MessageType, []byte, error) {
	select {
	case msg, ok := <-c.adapter.msgCh:
		if !ok {
			return core.CloseMessage, nil, errors.New("gws: connection closed")
		}
		var mt core.MessageType
		switch msg.opcode {
		case gws.OpcodeText:
			mt = core.TextMessage
		case gws.OpcodeBinary:
			mt = core.BinaryMessage
		case gws.OpcodeCloseConnection:
			mt = core.CloseMessage
		case gws.OpcodePing:
			mt = core.PingMessage
		case gws.OpcodePong:
			mt = core.PongMessage
		default:
			mt = core.BinaryMessage
		}
		return mt, msg.payload, nil
	case <-c.adapter.done:
		return core.CloseMessage, nil, errors.New("gws: connection closed")
	}
}

func (c *gwsConnAdapter) WriteMessage(mt core.MessageType, data []byte) error {
	var op gws.Opcode
	switch mt {
	case core.TextMessage:
		op = gws.OpcodeText
	case core.BinaryMessage:
		op = gws.OpcodeBinary
	case core.CloseMessage:
		op = gws.OpcodeCloseConnection
	case core.PingMessage:
		op = gws.OpcodePing
	case core.PongMessage:
		op = gws.OpcodePong
	default:
		op = gws.OpcodeBinary
	}
	return c.raw.WriteMessage(op, data)
}

func (c *gwsConnAdapter) WriteMessageWithDeadline(mt core.MessageType, data []byte, deadline time.Time) error {
	_ = c.raw.SetWriteDeadline(deadline)
	return c.WriteMessage(mt, data)
}

func (c *gwsConnAdapter) Close(code int, text string) error {
	payload := make([]byte, 2+len(text))
	payload[0] = byte(code >> 8)
	payload[1] = byte(code)
	copy(payload[2:], text)
	return c.raw.WriteMessage(gws.OpcodeCloseConnection, payload)
}

func (c *gwsConnAdapter) LocalAddr() string {
	if addr := c.raw.LocalAddr(); addr != nil {
		return addr.String()
	}
	return ""
}

func (c *gwsConnAdapter) RemoteAddr() string {
	if addr := c.raw.RemoteAddr(); addr != nil {
		return addr.String()
	}
	return ""
}

func (c *gwsConnAdapter) SetReadLimit(limit int64) {}

func (c *gwsConnAdapter) SetReadDeadline(t time.Time) error {
	return c.raw.SetReadDeadline(t)
}

func (c *gwsConnAdapter) SetWriteDeadline(t time.Time) error {
	return c.raw.SetWriteDeadline(t)
}

func (c *gwsConnAdapter) SetPingHandler(handler func(appData string) error) {}

func (c *gwsConnAdapter) SetPongHandler(handler func(appData string) error) {}

func (c *gwsConnAdapter) SetCloseHandler(handler func(code int, text string) error) {}

func (c *gwsConnAdapter) Raw() any {
	return c.raw
}
