# Vapor

Vapor is a lightweight Go server abstraction designed to provide a common request/response API across different transports.

The goal is simple: **write application logic once and expose it through different protocols without coupling the application to a specific transport.**

> **Status: Work in Progress**

## Goals

Vapor is built around a few core goals:

- Keep the server API small and predictable.
- Separate application logic from transport details.
- Provide a common request/response model across protocols.
- Provide consistent routing and parameter handling.
- Support both synchronous request/reply and publish-only messaging.
- Make it possible to add new transports without changing application code.
- Avoid becoming an unnecessarily large or opinionated framework.

The core package provides the common abstractions used by transports:

- `Server`
- `Request`
- `Response`
- `Pattern`
- Parameters
- Headers
- Context
- Request types
- Middleware

## How It Works

Vapor separates the application layer from the transport layer.

At the core is the `Server` interface:

    type Server interface {
        Listen(addr string) error
        Shutdown() error
        ShutdownContext(ctx context.Context) error
        HandleFunc(Pattern, func(Request) Response) error
        Wait() error
    }

Application code registers handlers against patterns:

    server.HandleFunc("/users/:id", func(req vapor.Request) vapor.Response {
        id := req.Params()["id"]

        return vapor.NewResponse(
            200,
            vapor.WithContent([]byte("user: "+id)),
        )
    })

The handler receives a Vapor `Request` and returns a Vapor `Response`.

The handler does not need to know whether the request came from HTTP, NATS, or another transport.

Conceptually:

    Transport Request
          |
          v
    Vapor Request
          |
          v
       Handler
          |
          v
    Vapor Response
          |
          v
    Transport Response

This keeps protocol-specific logic inside the transport implementation.

## Request

A Vapor `Request` provides a common representation of an incoming request.

Depending on the transport, it can expose information such as:

- Context
- Body/content
- Subject
- Request type
- Request ID
- Method
- Parameters
- Route pattern
- Query string
- Headers

Each transport is responsible for translating its native request into this common representation.

## Response

Handlers return a Vapor `Response`.

A response contains information such as:

- Status code
- Content
- Headers
- Context

The transport converts the Vapor response into the appropriate protocol-specific response.

This means application code does not need to construct HTTP responses, NATS messages, or other protocol-specific response objects directly.

## Routing

Routes are represented using `Pattern`.

Patterns can contain named parameters using the `:` prefix:

    /users/:id

The router extracts the parameter and exposes it through the request:

    id := req.Params()["id"]

The same pattern and parameter model can be used regardless of the underlying transport.
These three patterns are equivalent on every transport:

    /users/:id
    users/:id
    users.:id

Dots separate segments only when a pattern contains no slash, so `/robots.txt` is a single segment. Invalid patterns are returned as errors by `HandleFunc`.

A pattern can start with a method. Patterns without one accept every method, and a request whose method is not registered receives status 405:

    GET /users/:id
    DELETE /users/:id

A pattern that ends in a slash, such as `/static/`, matches everything below it. When several patterns match, the most specific one handles the request.

Two patterns depend on the transport:

- `/` matches everything, except on NATS, where it is rejected because it would also capture replies.
- gRPC needs at least two segments, as in `/service/method`.

## Middleware

Middleware wraps handlers and works the same way on every transport. `Use` applies it to every handler registered through the returned server, and the first middleware is the outermost:

    server := vapor.Use(
        http.New(),
        vapor.RequestID(),
        vapor.Logger(slog.Default()),
        vapor.Timeout(10*time.Second),
    )

| Middleware | Purpose |
|---|---|
| `RequestID` | Generates an ID when the request has none, and returns it as `X-ID` |
| `Logger` | Logs ID, method, subject, pattern, status and duration as structured fields |
| `Timeout` | Adds a deadline to the request context. Handlers must observe it |
| `Limit` | Answers 503 when too many handlers are running |
| `metrics` package | Records Prometheus metrics |
| `tracing` package | Starts OpenTelemetry spans and continues the trace of the caller |

Custom middleware is a function. `WithRequestContext` passes values on to the handler:

    func Auth(next vapor.Handler) vapor.Handler {
        return func(r vapor.Request) vapor.Response {
            user, ok := authenticate(r.Headers().Get("Authorization"))
            if !ok {
                return vapor.NewResponse(401)
            }
            ctx := context.WithValue(r.Context(), userKey{}, user)
            return next(vapor.WithRequestContext(r, ctx))
        }
    }

Use `Chain` to wrap a single handler. A handler that panics is logged and answered with status 500 on every transport.

## Helpers

    var in User
    err := vapor.ReadJSON(req, &in)

    vapor.NewJSONResponse(200, out)

    page := req.QueryString().Get("page")

## Transports

Vapor provides four transport implementations:

- HTTP
- NATS
- gRPC
- WebSockets

Each transport reads the common request fields from its own protocol:

| Field | HTTP | NATS | gRPC | WebSockets |
|---|---|---|---|---|
| Subject | Request URI | Subject | Full method name | `subject` |
| Method | Request method | `X-Method` header | `x-method` metadata | `method` |
| ID | `X-ID` header | `X-ID` header | `x-id` metadata | `id` |
| Query string | URL query | `X-Q` header | `x-q` metadata | `query` |
| Publish-only | `X-PublishOnly: true` | No reply subject | `x-publishonly: true` | `publishOnly` |
| Response status | Status code | `X-Status` header | Status code and `x-status` trailer | `status` |

The transport layer is designed so that adding another protocol does not require changing the application-level request/response model.

### HTTP

The HTTP transport converts HTTP requests into Vapor requests.

The flow is:

    HTTP Request
         |
         v
    Vapor Request
         |
         v
      Handler
         |
         v
    Vapor Response
         |
         v
    HTTP Response

HTTP-specific details remain inside the HTTP transport.

A request with the header `X-PublishOnly: true` is answered with `202 Accepted` immediately. Its handler runs in the background and its response is discarded. The request body is held in memory while the handler runs. Use `WithMaxBodyBytes` to limit its size.

### NATS

The NATS transport maps NATS subjects to Vapor patterns.

For example:

    users.:id

A NATS message is converted into a Vapor request, passed to the handler, and converted back into a NATS response when a reply is required.

Vapor supports both publish-only and request/reply semantics:

    TypePublishOnly
    TypeRequiresReply

Every server created with `New` receives every message. To share the work between several instances, give them the same queue group:

    server := nats.NewWithQueue("workers")

To also limit how many handlers run at once, use a `Config`. Messages above the limit wait in the NATS client:

    server := nats.NewWithConfig(nats.Config{
        Queue:       "workers",
        MaxHandlers: 100,
    })

Replies that cannot be sent are reported to the `nats.ErrorHandler` option.

This transport uses core NATS, which delivers a message at most once. JetStream is not supported.

Do not reply on subjects that a JetStream stream captures. A JetStream publisher waits for a confirmation from the stream, and can receive the reply of the handler instead. It then reports an error although the message was stored, and may publish it again. A handler that returns `nil` sends no reply and is safe to use there.

### gRPC

The gRPC transport serves unary calls. Patterns match the full method name:

    server.HandleFunc("/users.UserService/GetUser", getUser)

The content of the request and the response is the encoded protobuf message, so generated clients work unchanged and the core stays free of protobuf:

    func getUser(req vapor.Request) vapor.Response {
        content, _ := io.ReadAll(req.Content())
        in := &pb.GetUserRequest{}
        if err := proto.Unmarshal(content, in); err != nil {
            return vapor.NewResponse(400)
        }
        out, _ := proto.Marshal(&pb.User{Id: in.Id})
        return vapor.NewResponse(200, vapor.WithContent(out))
    }

Response statuses are converted to gRPC codes, for example 404 to `NotFound`. For errors, the response content becomes the error message. Client and server streaming are not supported.

`grpc.New` accepts the usual `grpc.ServerOption` values, such as credentials and message limits.

### WebSockets

Every message is a JSON object. `content` is base64-encoded, because it may be binary:

    {"id": "1", "method": "GET", "subject": "/users/42", "content": "aGVsbG8="}

The response carries the same `id`. Requests on one connection are handled concurrently, so responses may arrive in a different order:

    {"id": "1", "status": 200, "content": "d29ybGQ="}

Headers of the opening handshake, such as `Authorization` and `Cookie`, are part of the request headers. A message can override them with its own `headers`.

Connections from other origins are refused unless `WithOriginPatterns` allows them. Other options are `WithPath`, `WithReadLimit` (1 MiB by default), `WithPingInterval` (30 seconds by default), `WithMaxHandlers`, `WithWriteTimeout`, `WithTLSConfig` and `WithErrorLog`.

## Shutdown

`Shutdown` stops accepting requests and waits up to 20 seconds for running handlers, including publish-only ones. `ShutdownContext` uses the deadline of its context instead. `Wait` returns once the server has stopped, with an error if it stopped by itself, for example because the NATS connection was lost. Neither shutdown method may be called from a handler.

NATS also applies its own drain timeout, 30 seconds by default.

## Applications and Kubernetes

`App` runs several servers together. It handles SIGTERM and interrupts, reports liveness and readiness, and shuts down without dropping requests:

    app := vapor.NewApp(vapor.WithHealthServer(http.New(), ":8081"))
    app.Add(api, ":8080")
    app.Add(events, "nats://nats:4222")
    err := app.Run(context.Background())

[Running on Kubernetes](docs/kubernetes.md) covers probes, shutdown, metrics, tracing, logs and NATS, with a [complete example](examples/kubernetes).

## Architecture

Vapor intentionally keeps the core small.

It does not try to replace HTTP servers, NATS clients, gRPC implementations, or WebSocket libraries.

Instead, Vapor provides a common application layer over them.

    Application
         |
         v
    +-----------+
    |   Vapor   |
    |-----------|
    | Request   |
    | Response  |
    | Pattern   |
    | Server    |
    +-----+-----+
          |
     +----+----+---------+-------------+
     |         |         |             |
     v         v         v             v
    HTTP      NATS      gRPC       WebSockets

The application depends on Vapor's abstractions.

Transport-specific code handles communication with the underlying protocol.

## Why Vapor?

Different protocols solve different problems, but application code often still revolves around the same basic concept:

    Request -> Handler -> Response

HTTP, NATS, gRPC, and WebSockets have very different semantics and capabilities.

Vapor does not attempt to make them identical. Instead, it provides a common abstraction for the parts that can reasonably be shared.

This allows an application to remain focused on its behavior while the transport handles protocol-specific concerns.

The intended separation is:

    Application logic
          |
          v
        Vapor
          |
          v
       Transport
          |
          v
       Protocol

## Installation

    go get github.com/vedadiyan/vapor

## Example

    package main

    import (
        "context"
        "log"
        "log/slog"

        "github.com/vedadiyan/vapor"
        "github.com/vedadiyan/vapor/http"
    )

    func main() {
        server := vapor.Use(http.New(), vapor.RequestID(), vapor.Logger(slog.Default()))

        err := server.HandleFunc("GET /users/:id", func(req vapor.Request) vapor.Response {
            return vapor.NewJSONResponse(200, map[string]string{"id": req.Params()["id"]})
        })
        if err != nil {
            log.Fatal(err)
        }

        app := vapor.NewApp()
        app.Add(server, ":8080")
        if err := app.Run(context.Background()); err != nil {
            log.Fatal(err)
        }
    }

To serve the same handler over another protocol, replace `http.New()` with `nats.New()`, `grpc.New()` or `websocket.New()`.

The application-level handler deals with Vapor's `Request` and `Response` types rather than a transport-specific API.

## Still a Work in Progress

Vapor is **not production-ready**.

This repository is an active design and implementation project. The API and architecture are expected to evolve as the underlying ideas are tested and refined.

Expect:

- Breaking API changes.
- Incomplete features.
- Transport behavior that may change.
- Changes to routing semantics.
- Changes to request and response structures.
- Changes to package organization.
- Performance characteristics that have not yet been fully established.

The current priority is getting the core abstractions and transport model right before committing to long-term API stability.

If you use Vapor at this stage, expect to read the source code and adapt to changes.

## Roadmap

Transports:

- [x] HTTP
- [x] NATS
- [x] gRPC (unary calls)
- [x] WebSockets

The roadmap is intentionally small. More transports may be added in the future if they fit the core abstraction without making Vapor unnecessarily complex. See [ROADMAP.md](ROADMAP.md) for more.

## Contributing

Contributions, ideas, and experimentation are welcome.

Because the project is still evolving, larger architectural changes should be discussed before implementation. See [CONTRIBUTING.md](CONTRIBUTING.md).

Everyone who takes part follows the [Code of Conduct](CODE_OF_CONDUCT.md). See also [governance](GOVERNANCE.md), [maintainers](MAINTAINERS.md), [releases](RELEASE.md), [security](SECURITY.md), [architecture](docs/architecture.md) and [adopters](ADOPTERS.md).

The main goal is to keep Vapor:

- Small
- Simple
- Transport-independent
- Predictable
- Easy to understand

## License

Vapor is licensed under the Apache License 2.0. See [LICENSE](LICENSE).