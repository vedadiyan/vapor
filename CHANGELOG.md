# Changelog

## 1.1.0 - 2026-12-27

### Changed

- The documents describe version 1.0.0.

## 1.0.0 - 2026-12-27

### Added

- gRPC transport for unary calls.
- WebSocket transport.
- `App`, which handles signals, readiness and graceful shutdown for several servers.
- `Health`, with `/livez` and `/readyz`, and the gRPC health service through `grpc.RegisterHealth`.
- `metrics` for Prometheus and `tracing` for OpenTelemetry.
- WebSocket pings, and `WithPingInterval`.
- A Kubernetes guide and example.
- Middleware: `Use`, `Chain`, `RequestID`, `Logger`, `Timeout` and `Limit`.
- `ShutdownContext` on `Server`.
- `Pattern.Route`, `NewJSONResponse`, `ReadJSON`, `WithRequestContext`, `QueryString.Values` and `QueryString.Get`.
- HTTP: `WithMaxBodyBytes`, and HTTP/2 over TLS.
- NATS: `NewWithQueue` and `NewWithConfig`.

### Changed

- `Wait` returns an error when a server stops by itself.
- `Shutdown` gives up after 20 seconds.
- HTTP servers have default header and idle timeouts.
- Patterns, method prefixes and trailing slashes work the same way on every transport.
- NATS runs only the most specific handler when patterns overlap, and rejects duplicate patterns.
- HTTP patterns can no longer start with a host name.
- HTTP answers publish-only requests immediately with 202.
- HTTP answers 500 when a handler panics, instead of dropping the connection.
- `Shutdown` and `Wait` wait for running handlers.

### Fixed

- A panic in a NATS handler no longer ends the process.
- `Shutdown` before `Listen` no longer blocks a NATS server.
- NATS replies are no longer lost during shutdown.
- NATS `Listen` returns only once its subscriptions are active.
- `Wait` returns when a NATS connection closes permanently.
- `HandleFunc` returns an error for invalid or conflicting patterns instead of panicking.
- Response headers are writable by default, and `KeyValue` finds keys in any casing.
