# Architecture

Vapor lets a Go service expose the same handlers over HTTP, NATS, gRPC and WebSockets.

## Packages

| Package | Responsibility |
|---|---|
| `vapor` | `Server`, `Request`, `Response`, `Pattern`, middleware, `Health` and `App`. Has no external dependencies |
| `vapor/http`, `vapor/nats`, `vapor/grpc`, `vapor/websocket` | Transports. Each implements `Server` |
| `vapor/metrics`, `vapor/tracing` | Optional middleware |
| `vapor/internal/dispatch` | Shared router, panic recovery and shutdown helpers |

Applications compile only the packages they import.

## Request flow

1. The transport receives a request and finds the handler for its method and subject. HTTP uses `http.ServeMux`. The other transports use the shared router.
2. It wraps the request in a `Request`, which reads the body, headers and parameters on demand.
3. The middleware and the handler run. A panic becomes a response with status 500.
4. The transport converts the `Response`. Publish-only requests are not answered with it.

## Routing

`Pattern.Route` parses a pattern into the form shared by all transports. At each segment, a literal is preferred to a parameter, and a parameter to a trailing slash. NATS subscribes to one subject per pattern and handles a message only in the subscription that belongs to the most specific pattern.

## Lifecycle

`Listen` returns once the server accepts requests. `Shutdown` refuses new work, waits for running handlers, and then closes connections. `Wait` returns when that is complete, with an error if the server failed by itself.

`App` combines several servers with signals and readiness, as described in [Running on Kubernetes](kubernetes.md).

## Decisions

- Statuses use HTTP codes on every transport, because they are widely known. gRPC converts them to its own codes.
- Request and response bodies are held in memory. Streaming is not supported, because NATS has no equivalent.
- gRPC messages are passed on as bytes, so the core does not depend on protobuf.

## Related projects

Go kit and go-micro also separate handlers from transports, and offer more, such as service discovery. Vapor covers only the request and response model and leaves the rest to the platform. gRPC-Gateway and Connect expose protobuf services over HTTP. Vapor does not require protobuf.
