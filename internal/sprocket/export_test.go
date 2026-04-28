package sprocket

// acquireBuffer and releaseBuffer shims for tests that use the old unexported names.
func acquireBuffer(n int) []byte { return AcquireBuffer(n) }
func releaseBuffer(b []byte)     { ReleaseBuffer(b) }
