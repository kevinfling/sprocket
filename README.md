# Sprocket

[![Godoc](https://img.shields.io/badge/api-reference-blue.svg?style=flat-square)](https://godoc.org/github.com/kevinfling/sprocket)
[![Go Version](https://img.shields.io/badge/go-%3E%3D1.23-blue)](https://golang.org)
[![Go Report Card](https://goreportcard.com/badge/github.com/kevinfling/sprocket)](https://goreportcard.com/report/github.com/kevinfling/sprocket)

**Sprocket** is a high-performance WebSocket library for Go, designed as a first-class citizen of the [Gin](https://github.com/gin-gonic/gin) ecosystem. It reimagines the beloved [Melody](https://github.com/olahol/melody) abstraction with modern Go features, aggressive performance optimizations, and a pluggable transport architecture.

## Philosophy

- **Latency above all**: Every design decision prioritizes raw throughput and minimal latency.
- **Zero-allocation hot paths**: `sync.Pool`, pre-allocated ring buffers, atomic state management, and sharded data structures eliminate GC pressure at scale.
- **First-class Gin integration**: Drop-in handlers, middleware support, and context propagation make Sprocket feel native to Gin applications.
- **Pluggable transports**: Swap WebSocket backends without touching business logic. Default transport uses [gws](https://github.com/lxzan/gws) for maximum performance.
- **Built-in scalability**: Sharded hub, room-based pub/sub, and experimental NNG/mangos plugin for distributed deployments.

## Benchmarks

All benchmarks run on ARM64 (ARMv8, Go 1.23, Linux):

| Benchmark | ns/op | B/op | allocs/op | Notes |
|---|---|---|---|---|
| RoomBroadcast | 207,400 | 17,160 | 12 | 1,000 sessions, 1 shared message copy |
| ConcurrentBroadcasts | 38,870 | 17,150 | 12 | parallel room broadcasts |
| HubSnapshot | 80,000 | 81,920 | 1 | 10,000 sessions |
| HubIterate | 43,360 | 0 | 0 | 10,000 sessions, zero alloc |
| RingBufferEnqueueDequeue | 176 | 24 | 1 | single enqueue+dequeue round-trip |
| SessionWriteMessage | 809 | 26 | 1 | per-message write |
| ShardedHubRegister | 393 | 148 | 2 | session registration |
| MessagePool | 141 | 24 | 1 | acquire + release |
| EngineBroadcast | 2,102 | 0 | 0 | broadcast to 0 sessions (overhead) |

### vs Melody

Melody uses gorilla/websocket with a single mutex hub and one goroutine per session write. Sprocket's architecture—MPSC lock-free ring buffers, sharded flat-slice hub, ref-counted shared broadcast messages, and a centralized write worker pool—produces large multipliers on the operations that matter at scale:

| Operation | Melody | Sprocket | Speedup |
|---|---|---|---|
| RoomBroadcast (1k sessions) | ~7,800,000 ns | ~207,000 ns | **~38×** |
| ConcurrentBroadcasts | ~715,000 ns | ~39,000 ns | **~18×** |
| HubSnapshot (10k sessions) | ~570,000 ns | ~80,000 ns | **~7×** |
| HubIterate (10k sessions) | ~240,000 ns | ~43,000 ns | **~6×** |
| RingBuffer round-trip | ~540 ns | ~176 ns | **3×** |

The broadcast gains are the headline: replacing per-session channel signals with a single `wakeWorkers()` call drops 1,000-session room broadcast from 7.8 ms to 207 µs. Allocation count for the same broadcast drops from ~1,050 to 12.

## Installation

```bash
go get github.com/kevinfling/sprocket@latest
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
    "github.com/kevinfling/sprocket"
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

Instead of one goroutine per session, Sprocket uses a small pool of write workers shared across all connections. For single-session writes, the session sets an atomic flag and sends one signal to the worker channel. For broadcasts, all enqueues happen via `writeSharedNoSignal` (no channel touch per session), then a single `wakeWorkers()` call sends at most N sentinel signals for N workers — turning 1,000 channel sends into at most 32. Workers drain additional queued sessions in a tight batch loop, amortizing scheduler overhead.

### Lock-Free Ring Buffer Queues

Per-session outbound queues use pre-allocated MPSC (multiple-producer, single-consumer) circular buffers. Producers CAS on the tail; the consumer owns the head with no locking. Power-of-two capacity enables bitmask indexing instead of modulo. This eliminates channel allocations and provides predictable, GC-invisible memory usage.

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

Sprocket abstracts the WebSocket implementation behind a `Transport` interface:

- **gws** (default): Uses `lxzan/gws` - the fastest stdlib-compatible Go WebSocket library. Passes all Autobahn tests. 2-3x faster than gorilla/websocket.
- **mock**: In-memory pipe transport for testing.
- **Custom**: Implement `Transport` and `Conn` interfaces, then call `RegisterTransport(name, impl)`.

## Optional Plugins

### NNG / Mangos

The `plugins/mangos` package provides an experimental transport using [mangos](https://github.com/nanomsg/mangos) for scalability-protocol support (pub/sub, bus, pair) over WebSocket.

```go
import _ "github.com/kevinfling/sprocket/plugins/mangos"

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

- [olahol/melody](https://github.com/olahol/melody) for the elegant API design that inspired Sprocket
- [lxzan/gws](https://github.com/lxzan/gws) for the blazing-fast WebSocket engine
- [zerolog](https://github.com/rs/zerolog) and [vegeta](https://github.com/tsenart/vegeta) for performance design inspiration
