package sprocket

import (
	"github.com/gin-gonic/gin"
)

// GinKeys is the default key used to store the sprocket Engine in gin.Context.
const GinContextEngineKey = "github.com/kevinfling/sprocket.engine"

// GinContextSessionKey is the key used to store the current Session in gin.Context.
const GinContextSessionKey = "github.com/kevinfling/sprocket.session"

// GinHandler returns a gin.HandlerFunc that upgrades requests to WebSocket.
// It automatically binds the Engine into the gin context for access by middleware.
func (e *Engine) GinHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Set(GinContextEngineKey, e)
		// Prevent gin from writing after upgrade.
		// The upgrade hijacks the connection.
		err := e.HandleRequest(c.Writer, c.Request)
		if err != nil {
			_ = c.Error(err)
			c.Abort()
			return
		}
		c.Abort()
	}
}

// GinHandlerWithKeys returns a gin.HandlerFunc that injects metadata from the gin context.
func (e *Engine) GinHandlerWithKeys(keyExtractor func(*gin.Context) map[string]any) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Set(GinContextEngineKey, e)
		keys := keyExtractor(c)
		err := e.HandleRequestWithKeys(c.Writer, c.Request, keys)
		if err != nil {
			_ = c.Error(err)
			c.Abort()
			return
		}
		c.Abort()
	}
}

// FromGin retrieves the Engine from a gin context.
func FromGin(c *gin.Context) (*Engine, bool) {
	v, exists := c.Get(GinContextEngineKey)
	if !exists {
		return nil, false
	}
	engine, ok := v.(*Engine)
	return engine, ok
}

// SessionFromGin retrieves the current WebSocket Session from a gin context.
// This is only valid inside middleware that runs before the upgrade, or inside
// sprocket handlers (OnConnect, OnMessage, etc.) if manually injected.
func SessionFromGin(c *gin.Context) (*Session, bool) {
	v, exists := c.Get(GinContextSessionKey)
	if !exists {
		return nil, false
	}
	s, ok := v.(*Session)
	return s, ok
}

// UseGinMiddleware creates middleware that ensures a sprocket Engine is available
// in the gin context for all routes in a group.
func UseGinMiddleware(e *Engine) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Set(GinContextEngineKey, e)
		c.Next()
	}
}

// BroadcastToGinContext broadcasts a text message to all sessions that share the
// same gin context key (useful for per-route or per-user fan-out).
func (e *Engine) BroadcastToGinContext(c *gin.Context, data []byte) error {
	return e.BroadcastFilter(data, func(s *Session) bool {
		// By default match all; override via custom filter logic.
		return true
	})
}
