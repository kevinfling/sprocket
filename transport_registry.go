package sprocket

import "github.com/kevinfling/sprocket/core"

// RegisterTransport registers a named transport implementation.
// The first registered transport becomes the default.
var RegisterTransport = core.RegisterTransport

// SetDefaultTransport sets the fallback transport.
var SetDefaultTransport = core.SetDefaultTransport
