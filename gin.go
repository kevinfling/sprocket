package sprocket

import (
	"github.com/gin-gonic/gin"
	isp "github.com/kevinfling/sprocket/internal/sprocket"
)

const (
	GinContextEngineKey  = isp.GinContextEngineKey
	GinContextSessionKey = isp.GinContextSessionKey
)

// FromGin retrieves the Engine from a gin context.
func FromGin(c *gin.Context) (*Engine, bool) {
	return isp.FromGin(c)
}

// SessionFromGin retrieves the current Session from a gin context.
func SessionFromGin(c *gin.Context) (*Session, bool) {
	return isp.SessionFromGin(c)
}

// UseGinMiddleware creates middleware that injects the Engine into every gin context.
func UseGinMiddleware(e *Engine) gin.HandlerFunc {
	return isp.UseGinMiddleware(e)
}
