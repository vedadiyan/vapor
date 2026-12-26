// Package vapor lets one handler serve requests from several protocols.
//
// Handlers receive a Request and return a Response. They are registered on a
// Server, which is implemented by the transports in the http, nats, grpc and
// websocket packages. Middleware wraps handlers in the same way on every
// transport, and App runs servers with health checks and graceful shutdown.
package vapor

import (
	"context"
	"fmt"
	"strings"
)

type (
	// Pattern selects the requests for a handler.
	//
	// It consists of segments separated by slashes. A segment that starts with a
	// colon is a parameter and matches any value. The patterns "/users/:id",
	// "users/:id" and "users.:id" are equivalent; dots separate segments only if
	// there is no slash. A method can be placed in front, as in "GET /users/:id". A
	// slash at the end matches everything below the pattern.
	Pattern string
	// Server receives requests over a protocol and passes them to handlers.
	Server interface {
		// Listen starts the server on addr and returns without waiting for requests.
		// The form of addr depends on the transport. It returns an error if the server
		// is already running.
		Listen(addr string) error
		// Shutdown is ShutdownContext with a limit of DefaultShutdownTimeout.
		Shutdown() error
		// ShutdownContext stops accepting requests and waits for running handlers until
		// ctx is done. It must not be called from a handler. It does nothing if the
		// server is not running.
		ShutdownContext(ctx context.Context) error
		// HandleFunc registers a handler for a pattern. It returns an error if the
		// pattern is invalid, is not supported by the transport, or conflicts with
		// another one.
		HandleFunc(Pattern, func(Request) Response) error
		// Wait blocks until the server has stopped, including its shutdown. It returns
		// an error if the server stopped by itself.
		Wait() error
	}

	// Route is the parsed form of a Pattern, which is the same for every transport.
	Route struct {
		// Method is the method in front of the pattern, or empty if it accepts every
		// method.
		Method string
		// Segments are the parts of the pattern. Parameters keep their colon.
		Segments []string
		// TrailingSlash is set if the pattern matches everything below it.
		TrailingSlash bool
	}
)

// Segments splits the pattern at its slashes without interpreting it.
// Transports use Route instead.
func (p Pattern) Segments() []string {
	trimmedPattern := strings.Trim(string(p), " ")
	return strings.Split(trimmedPattern, "/")
}

// Tokens returns the index of each parameter in the result of Segments.
func (p Pattern) Tokens() map[string]int {
	out := make(map[string]int)
	for i, seg := range p.Segments() {
		if after, ok := strings.CutPrefix(seg, ":"); ok {
			out[after] = i
		}
	}

	return out
}

// Route parses the pattern. It returns an error if the pattern is empty,
// contains an empty segment or whitespace, or has an invalid or repeated
// parameter name.
func (p Pattern) Route() (Route, error) {
	route := Route{}

	path := strings.TrimSpace(string(p))
	if i := strings.IndexAny(path, " \t"); i >= 0 {
		route.Method, path = path[:i], strings.TrimSpace(path[i:])
	}
	if path == "" {
		return Route{}, fmt.Errorf("vapor: pattern %q is empty", p)
	}
	if strings.ContainsAny(path, " \t\r\n") {
		return Route{}, fmt.Errorf("vapor: pattern %q contains whitespace", p)
	}

	separator := "."
	if strings.Contains(path, "/") {
		separator = "/"
		path = strings.TrimPrefix(path, "/")
		if path == "" {
			route.TrailingSlash = true
			return route, nil
		}
		path, route.TrailingSlash = strings.CutSuffix(path, "/")
	}

	route.Segments = strings.Split(path, separator)
	seen := make(map[string]struct{})
	for _, seg := range route.Segments {
		if seg == "" {
			return Route{}, fmt.Errorf("vapor: pattern %q has an empty segment", p)
		}
		name, ok := strings.CutPrefix(seg, ":")
		if !ok {
			continue
		}
		if name == "" || strings.ContainsAny(name, ":.{}*>") {
			return Route{}, fmt.Errorf("vapor: pattern %q has an invalid parameter name %q", p, name)
		}
		if _, dup := seen[name]; dup {
			return Route{}, fmt.Errorf("vapor: pattern %q repeats parameter %q", p, name)
		}
		seen[name] = struct{}{}
	}

	return route, nil
}
