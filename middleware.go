package vapor

import (
	"context"
	"crypto/rand"
	"log/slog"
	"maps"
	"net/http"
	"time"
)

type (
	// Handler handles a request. A nil response means that the handler has nothing
	// to answer: NATS then sends no reply, and the other transports confirm the
	// request without content.
	Handler = func(Request) Response
	// Middleware wraps a handler to add behavior before or after it.
	Middleware func(Handler) Handler

	// middlewareServer is a server that wraps the handlers registered through it.
	middlewareServer struct {
		Server
		middlewares []Middleware
	}

	// contextRequest is a request with another context.
	contextRequest struct {
		Request
		ctx context.Context
	}

	// idRequest is a request with another ID.
	idRequest struct {
		Request
		id string
	}
)

// Use returns a server that applies the middlewares to every handler registered
// through it. The first middleware is the outermost. Handlers registered
// directly on srv are not affected.
func Use(srv Server, middlewares ...Middleware) Server {
	return &middlewareServer{Server: srv, middlewares: middlewares}
}

// Chain wraps fn in the middlewares. The first one is the outermost.
func Chain(fn Handler, middlewares ...Middleware) Handler {
	for i := len(middlewares) - 1; i >= 0; i-- {
		fn = middlewares[i](fn)
	}
	return fn
}

// WithRequestContext returns r with its context replaced by ctx. Middleware
// uses it to pass values and deadlines to the handler.
func WithRequestContext(r Request, ctx context.Context) Request {
	return &contextRequest{Request: r, ctx: ctx}
}

// HandleFunc wraps fn in the middlewares and registers it on the underlying
// server.
func (srv *middlewareServer) HandleFunc(pattern Pattern, fn func(Request) Response) error {
	return srv.Server.HandleFunc(pattern, Chain(fn, srv.middlewares...))
}

// Check returns the result of the underlying server, or nil if it does not
// implement Checker.
func (srv *middlewareServer) Check(ctx context.Context) error {
	if checker, ok := srv.Server.(Checker); ok {
		return checker.Check(ctx)
	}
	return nil
}

// Context returns the replaced context.
func (r *contextRequest) Context() context.Context {
	return r.ctx
}

// ID returns the replaced ID.
func (r *idRequest) ID() string {
	return r.id
}

// Timeout adds a deadline to the context of each request. It does not stop a
// handler that ignores its context.
func Timeout(timeout time.Duration) Middleware {
	return func(next Handler) Handler {
		return func(r Request) Response {
			ctx, cancel := context.WithTimeout(r.Context(), timeout)
			defer cancel()
			return next(WithRequestContext(r, ctx))
		}
	}
}

// Limit allows n handlers to run at once and answers further requests with
// status 503. The limit is shared by all handlers that use the returned
// middleware.
func Limit(n int) Middleware {
	slots := make(chan struct{}, n)
	return func(next Handler) Handler {
		return func(r Request) Response {
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
				return next(r)
			default:
				return NewResponse(http.StatusServiceUnavailable)
			}
		}
	}
}

// RequestID generates an ID for requests that have none, and returns the ID in
// the X-ID header of the response.
func RequestID() Middleware {
	return func(next Handler) Handler {
		return func(r Request) Response {
			id := r.ID()
			if id == "" {
				id = rand.Text()
			}

			res := next(&idRequest{Request: r, id: id})
			if res == nil {
				return nil
			}

			headers := maps.Clone(res.Headers())
			if headers == nil {
				headers = make(KeyValue)
			}
			headers.Set("X-ID", id)

			return NewResponse(
				res.Status(),
				WithContent(res.Content()),
				WithContext(res.Context()),
				WithHeaders(headers),
			)
		}
	}
}

// Logger logs every request after it was handled. Responses with status 500 and
// above, and panics, are logged as errors. Subjects are logged as received,
// which includes the query string on HTTP.
func Logger(logger *slog.Logger) Middleware {
	return func(next Handler) Handler {
		return func(r Request) Response {
			start := time.Now()
			status := http.StatusInternalServerError

			defer func() {
				level := slog.LevelInfo
				if status >= http.StatusInternalServerError {
					level = slog.LevelError
				}
				logger.LogAttrs(r.Context(), level, "request handled",
					slog.String("id", r.ID()),
					slog.String("method", r.Method()),
					slog.String("subject", r.Subject()),
					slog.String("pattern", string(r.Pattern())),
					slog.Int("status", status),
					slog.Duration("duration", time.Since(start)),
				)
			}()

			res := next(r)
			status = http.StatusAccepted
			if res != nil {
				status = res.Status()
			}
			return res
		}
	}
}
