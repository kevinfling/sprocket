package core

import "sync"

var (
	transportMu      sync.RWMutex
	transports       = make(map[string]Transport)
	defaultTransport Transport
)

// RegisterTransport registers a named transport implementation.
// The first registered transport becomes the default.
func RegisterTransport(name string, t Transport) {
	transportMu.Lock()
	defer transportMu.Unlock()
	transports[name] = t
	if defaultTransport == nil {
		defaultTransport = t
	}
}

// GetTransport retrieves a transport by name.
func GetTransport(name string) Transport {
	transportMu.RLock()
	defer transportMu.RUnlock()
	return transports[name]
}

// SetDefaultTransport sets the fallback transport.
func SetDefaultTransport(t Transport) {
	transportMu.Lock()
	defer transportMu.Unlock()
	defaultTransport = t
}

// DefaultTransport returns the current default transport.
func DefaultTransport() Transport {
	transportMu.RLock()
	defer transportMu.RUnlock()
	return defaultTransport
}
