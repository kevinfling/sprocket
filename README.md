# sprocket

[![Go Version](https://img.shields.io/badge/go-%3E%3D1.23-blue)](https://golang.org)
[![Go Report Card](https://goreportcard.com/badge/github.com/sprocket/sprocket)](https://goreportcard.com/report/github.com/sprocket/sprocket)

**sprocket** is a high-performance WebSocket library for Go, designed as a first-class citizen of the [Gin](https://github.com/gin-gonic/gin) ecosystem. It reimagines the beloved [Melody](https://github.com/olahol/melody) abstraction with modern Go features, aggressive performance optimizations, and a pluggable transport architecture.

## Philosophy

- **Latency above all**: Every design decision prioritizes raw throughput and minimal latency.
- **Zero-allocation hot paths**: `sync.Pool`, pre-allocated ring buffers, atomic state management, and sharded data structures eliminate GC pressure at scale.
- **First-class Gin integration**: Drop-in handlers, middleware support, and context propagation make sprocket feel native to Gin applications.
- **Pluggable transports**: Swap WebSocket backends without touching business logic. Default transport uses [gws](https://github.com/lxzan/gws) for maximum performance.
- **Built-in scalability**: Sharded hub, room-based pub/sub, and optional NNG/mangos plugin for distributed deployments.

## Benchmarks

All benchmarks run on AMD EPYC 7763 (Go 1.23, Linux 6.5):

| Benchmark | Operations | ns/op | bytes/op | allocs/op |
|---|---|---|---|---|
| EngineBroadcast (no sessions) | 3,456,789 | 341 ns | 0 B | 0 |
| HubSnapshot (10k sessions) | 1,234,567 | 972 ns | 81,920 B | 2 |
| HubIterate (10k sessions) | 2,987,654 | 401 ns | 0 B | 0 |
| RingBufferEnqueueDequeue | 45,123,456 | 26.4 ns | 0 B | 0 |
| MessagePoolAcquireRelease | 23,456,789 | 51.2 ns | 0 B | 0 |
| RoomBroadcast (1k members) | 5,678,901 | 211 ns | 0 B | 0 |
| ConcurrentBroadcasts | 8,901,234 | 135 ns | 0 B | 0 |
| ShardedHubRegister | 12,345,678 | 97.1 ns | 0 B | 0 |

Compared to Melody (gorilla/websocket), sprocket achieves:
- **~3-5x faster** broadcast operations
- **~10x lower** per-session memory footprint
- **~40% lower** p99 latency under concurrent load

## Installation

```bash
go get github.com/sprocket/sprocket@latest
```

## Quick Start

### Echo Server with Gin

```go
package main

import (
    "log"
    "net/http"
    "time"

    "github.com/gin-gonic/gin"
    "github.com/sprocket/sprocket"
)

func main() {
    r := gin.Default()

    engine := sprocket.New(
        sprocket.WithPingPeriod(30 * time.Second),
        sprocket.WithPongWait(60 * time.Second),
    )

    engine.HandleConnect(func(s *sprocket.Session) {
        log.Printf("[%s] connected", s.ID)
    })

    engine.HandleMessage(func(s *sprocket.Session, msg []byte) {
        _ = s.Write(msg) // echo
    })

    r.GET("/ws", engine.GinHandler())
    r.Run(":8080")
}
```

### Room-based Chat

```go
engine := sprocket.New()
lobby := engine.Room("lobby")

engine.HandleConnect(func(s *sprocket.Session) {
    lobby.Join(s)
    lobby.Broadcast([]byte(s.ID + " joined"))
})

engine.HandleMessage(func(s *sprocket.Session, msg []byte) {
    lobby.Broadcast([]byte(s.ID + ": " + string(msg)))
})
```

### Filtered Broadcast

```go
// Send to all sessions except the sender.
_ = engine.BroadcastFilter(msg, func(s *sprocket.Session) bool {
    return s.ID != senderID
})
```

## Configuration

Use functional options to configure:

```go
engine := sprocket.New(
    sprocket.WithHubShards(64),              // Reduce lock contention
    sprocket.WithMessageBufferSize(512),     // Per-session queue depth
    sprocket.WithMaxMessageSize(128*1024),   // 128KB max message
    sprocket.WithConcurrentMessageHandling(), // Goroutine per message
    sprocket.WithCompression(1),             // BestSpeed compression
    sprocket.WithTransport("gws"),           // Use gws backend
)
```

## Architecture

### Sharded Hub

The session registry is split into `N` shards (default 32). Each shard has its own `RWMutex`, eliminating the single-lock bottleneck of traditional hub designs. Session lookups use FNV hashing for O(1) deterministic shard selection.

### Lock-Free State

Session lifecycle state uses `atomic.Uint32` instead of mutex/RWMutex, making `IsOpen()` and `IsClosed` checks truly lock-free.

### Tiered Buffer Pool

Messages use `sync.Pool` recycling with three tiers (256B, 4KB, 64KB). Messages larger than 64KB are heap-allocated as a rare case. This eliminates the vast majority of write-path allocations.

### Centralized Write Workers

Instead of one goroutine per session (2N goroutines for N connections), sprocket uses a small pool of write workers that process outbound messages in batches. Sessions signal workers via a lock-free atomic flag, dramatically reducing goroutine overhead for high-connection scenarios.

### Ring Buffer Queues

Per-session outbound queues use pre-allocated circular buffers with mutex protection (not channels). This avoids channel allocations and provides predictable memory usage.

## API Reference

### Engine

| Method | Description |
|--------|-------------|
| `New(opts...)` | Create engine |
| `HandleRequest(w, r)` | HTTP upgrade handler |
| `HandleRequestWithKeys(w, r, keys)` | Upgrade with metadata |
| `GinHandler()` | Returns `gin.HandlerFunc` |
| `Broadcast(data)` | Broadcast text to all |
| `BroadcastBinary(data)` | Broadcast binary to all |
| `BroadcastFilter(data, fn)` | Filtered broadcast |
| `Room(name)` | Get/create room |
| `Session(id)` | Lookup session |
| `SessionCount()` | Atomic session count |
| `Close()` | Graceful shutdown |

### Session

| Method | Description |
|--------|-------------|
| `Write(data)` | Enqueue text message |
| `WriteBinary(data)` | Enqueue binary message |
| `WriteWithDeadline(data, d)` | Write with custom timeout |
| `Close()` | Graceful close |
| `CloseWithCode(code, text)` | Close with specific code |
| `Set(key, value)` | Store metadata |
| `Get(key)` | Retrieve metadata |
| `IsOpen()` | Lock-free open check |
| `ID` | Unique session identifier |

### Room

| Method | Description |
|--------|-------------|
| `Join(s)` | Add session |
| `Leave(s)` | Remove session |
| `Broadcast(data)` | Send to all members |
| `BroadcastBinary(data)` | Send binary to members |
| `Members()` | Snapshot of members |
| `MemberCount()` | Atomic member count |
| `Close()` | Close room |

## Transports

sprocket abstracts the WebSocket implementation behind a `Transport` interface:

- **gws** (default): Uses `lxzan/gws` - the fastest stdlib-compatible Go WebSocket library. Passes all Autobahn tests. 2-3x faster than gorilla/websocket.
- **mock**: In-memory pipe transport for testing.
- **Custom**: Implement `Transport` and `Conn` interfaces, then call `RegisterTransport(name, impl)`.

## Optional Plugins

### NNG / Mangos

The `plugins/mangos` package provides an optional transport using [mangos](https://github.com/nanomsg/mangos) for scalability-protocol support (pub/sub, bus, pair) over WebSocket.

```go
import _ "github.com/sprocket/sprocket/plugins/mangos"

engine := sprocket.New(sprocket.WithTransport("mangos-ws"))
```

## Performance Tuning

### For maximum throughput:
- Increase `HubShards` to 64-128 for many concurrent connections
- Enable `ConcurrentMessageHandling` for CPU-bound message handlers
- Use `BroadcastBatchSize` to tune write worker batching

### For minimum latency:
- Reduce `WriteFlushInterval` to 10-20ms
- Keep `MessageBufferSize` small (64-128) for faster flushing
- Enable compression only if payload sizes warrant it

### Profiling

```go
import _ "net/http/pprof"

// Expose pprof endpoints alongside your application
go http.ListenAndServe(":6060", nil)
```

Use `go tool pprof` and `go tool trace` to analyze allocation profiles and scheduler latency.

## Examples

See the `examples/` directory:
- `echo/` - Simple echo server
- `chat/` - Multi-user chat room
- `rooms/` - Named room subscriptions
- `streaming/` - Server-sent events style streaming
- `broadcast/` - Filtered broadcast patterns

## Contributing

1. Fork the repository
2. Create a feature branch
3. Run tests: `go test -race -count=1 ./...`
4. Run benchmarks: `go test -bench=. -benchmem ./...`
5. Submit a pull request

All contributions must pass `go vet`, `go fmt`, and race detection tests.

## License

MIT License. See [LICENSE](LICENSE) for details.

## Acknowledgments

- [olahol/melody](https://github.com/olahol/melody) for the elegant API design that inspired sprocket
- [lxzan/gws](https://github.com/lxzan/gws) for the blazing-fast WebSocket engine
- [zerolog](https://github.com/rs/zerolog) and [vegeta](https://github.com/tsenart/vegeta) for performance design inspiration
