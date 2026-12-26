// Package http is the HTTP transport of Vapor.
//
// The X-ID header provides the ID of a request. A request with the header
// X-PublishOnly set to "true" is answered with status 202 before its handler
// has finished.
package http

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/vedadiyan/vapor"
	"github.com/vedadiyan/vapor/internal/dispatch"
)

type (
	// Option configures the underlying http.Server each time Listen is called.
	Option func(*http.Server)
	// server implements vapor.Server on top of an http.Server.
	server struct {
		mux     http.ServeMux
		server  *http.Server
		mut     sync.Mutex
		wg      sync.WaitGroup
		options []Option
		closing bool
		ctx     context.Context
		cancel  context.CancelFunc
		publish sync.WaitGroup
		err     error
	}

	// request implements vapor.Request for an HTTP request.
	request struct {
		*http.Request
		pattern     vapor.Pattern
		params      map[string]string
		header      vapor.KeyValue
		headersOnce sync.Once
	}
)

const (
	// defaultReadHeaderTimeout limits the time for reading request headers, which
	// protects against clients that send them slowly.
	defaultReadHeaderTimeout = 10 * time.Second
	// defaultIdleTimeout limits how long an unused connection is kept open.
	defaultIdleTimeout = 2 * time.Minute
)

// New returns an HTTP server with the given options.
func New(opts ...Option) vapor.Server {
	ctx, cancel := context.WithCancel(context.Background())
	return &server{options: opts, ctx: ctx, cancel: cancel}
}

// Listen starts serving on the TCP address addr and returns once connections
// are accepted. It serves HTTPS and HTTP/2 if a TLS configuration is set.
func (srv *server) Listen(addr string) error {
	srv.mut.Lock()
	defer srv.mut.Unlock()

	if srv.server != nil {
		return fmt.Errorf("server is already running")
	}

	server := &http.Server{
		Addr:              addr,
		Handler:           &srv.mux,
		ReadHeaderTimeout: defaultReadHeaderTimeout,
		IdleTimeout:       defaultIdleTimeout,
	}

	for _, opt := range srv.options {
		opt(server)
	}

	if server.TLSConfig != nil {
		server.TLSConfig = server.TLSConfig.Clone()
		if c := server.TLSConfig; len(c.Certificates) == 0 && c.GetCertificate == nil && c.GetConfigForClient == nil {
			return errors.New("TLS config has no certificate")
		}
	}

	ln, err := net.Listen("tcp", server.Addr)
	if err != nil {
		return err
	}

	serve := server.Serve
	if server.TLSConfig != nil {
		serve = func(ln net.Listener) error { return server.ServeTLS(ln, "", "") }
	}

	srv.server = server
	srv.err = nil
	srv.ctx, srv.cancel = context.WithCancel(context.Background())
	srv.wg.Add(1)

	go func() {
		defer srv.wg.Done()
		if err := serve(ln); err != nil && err != http.ErrServerClosed {
			srv.logf("server error: %v", err)
			srv.fail(err)
		}
	}()

	return nil
}

// Shutdown stops the server and waits up to vapor.DefaultShutdownTimeout for
// running handlers.
func (srv *server) Shutdown() error {
	ctx, cancel := context.WithTimeout(context.Background(), vapor.DefaultShutdownTimeout)
	defer cancel()
	return srv.ShutdownContext(ctx)
}

// ShutdownContext stops the server and waits for running handlers until ctx is
// done. It then closes the connections and returns the error of ctx.
func (srv *server) ShutdownContext(ctx context.Context) error {
	srv.mut.Lock()
	if srv.server == nil || srv.closing {
		srv.mut.Unlock()
		return nil
	}
	srv.closing = true
	ref, cancel := srv.server, srv.cancel
	srv.wg.Add(1)
	srv.mut.Unlock()

	defer func() {
		cancel()
		srv.mut.Lock()
		srv.server = nil
		srv.closing = false
		srv.mut.Unlock()
		srv.wg.Done()
	}()

	if err := ref.Shutdown(ctx); err != nil {
		_ = ref.Close()
		return err
	}

	return dispatch.Wait(ctx, &srv.publish)
}

// Wait blocks until the server has stopped, and returns an error if it failed.
func (srv *server) Wait() error {
	srv.wg.Wait()
	srv.mut.Lock()
	defer srv.mut.Unlock()
	return srv.err
}

// HandleFunc registers fn for the requests that match pattern. It returns an
// error if the pattern is invalid or conflicts with another one. A nil response
// is sent as status 202.
func (srv *server) HandleFunc(pattern vapor.Pattern, fn func(vapor.Request) vapor.Response) (err error) {
	goPattern, params, err := toGoPattern(pattern)
	if err != nil {
		return err
	}

	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("cannot register %q: %v", pattern, v)
		}
	}()

	srv.mux.HandleFunc(goPattern, func(w http.ResponseWriter, r *http.Request) {
		req := newRequest(r, pattern, params)
		if req.Type() == vapor.TypePublishOnly {
			srv.publishOnly(w, r, func(r *http.Request) {
				dispatch.Call(fn, newRequest(r, pattern, params), srv.logf)
			})
			return
		}

		res := dispatch.Call(fn, req, srv.logf)
		if res == nil {
			w.WriteHeader(http.StatusAccepted)
			return
		}

		status := res.Status()
		if status < 100 || status > 999 {
			srv.logf("invalid status %d from handler for %s", status, req.Subject())
			w.WriteHeader(http.StatusInternalServerError)
			return
		}

		for key, values := range res.Headers() {
			for _, value := range values {
				w.Header().Add(key, value)
			}
		}

		w.WriteHeader(status)
		_, _ = w.Write(res.Content())
	})
	return nil
}

// publishOnly reads the body, runs fn in the background, and answers with
// status 202 without waiting for it. The context of the request passed to fn
// ends with the server instead of the connection.
func (srv *server) publishOnly(w http.ResponseWriter, r *http.Request, fn func(*http.Request)) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		status := http.StatusBadRequest
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			status = http.StatusRequestEntityTooLarge
		}
		w.WriteHeader(status)
		return
	}

	srv.mut.Lock()
	lifetime := srv.ctx
	srv.mut.Unlock()

	ctx, cancel := dispatch.Detach(r.Context(), lifetime)
	req := r.Clone(ctx)
	req.Body = io.NopCloser(bytes.NewReader(body))

	srv.publish.Add(1)
	go func() {
		defer srv.publish.Done()
		defer cancel()
		fn(req)
	}()

	w.WriteHeader(http.StatusAccepted)
}

// fail stores the error that is returned by Wait.
func (srv *server) fail(err error) {
	srv.mut.Lock()
	defer srv.mut.Unlock()
	srv.err = err
}

// logf writes to the error log of the server, or to the standard logger if none
// is set.
func (srv *server) logf(format string, args ...any) {
	srv.mut.Lock()
	server := srv.server
	srv.mut.Unlock()

	if server != nil && server.ErrorLog != nil {
		server.ErrorLog.Printf(format, args...)
		return
	}
	log.Printf(format, args...)
}

// Content returns the request body.
func (r *request) Content() io.ReadCloser {
	return r.Body
}

// Context returns the context of the HTTP request. For publish-only requests it
// ends with the server instead of the connection.
func (r *request) Context() context.Context {
	return r.Request.Context()
}

// Type returns vapor.TypePublishOnly if the X-PublishOnly header is "true".
func (r *request) Type() vapor.Type {
	if r.Request.Header.Get("X-PublishOnly") == "true" {
		return vapor.TypePublishOnly
	}
	return vapor.TypeRequiresReply
}

// Subject returns the request URI, including the query string.
func (r *request) Subject() string {
	return r.RequestURI
}

// Method returns the HTTP method.
func (r *request) Method() string {
	return r.Request.Method
}

// ID returns the X-ID header.
func (r *request) ID() string {
	return r.Header.Get("X-ID")
}

// Params returns the parameters taken from the path.
func (r *request) Params() vapor.ParamStore {
	out := make(vapor.ParamStore)
	for name, wildcard := range r.params {
		out[name] = r.Request.PathValue(wildcard)
	}
	return out
}

// Pattern returns the pattern that matched the request.
func (r *request) Pattern() vapor.Pattern {
	return r.pattern
}

// QueryString returns the encoded query string without the question mark.
func (r *request) QueryString() vapor.QueryString {
	return vapor.QueryString(r.Request.URL.RawQuery)
}

// Headers returns a copy of the request headers with lowercase keys.
func (r *request) Headers() vapor.KeyValue {
	r.headersOnce.Do(func() {
		r.header = make(vapor.KeyValue, len(r.Request.Header))

		for key, values := range r.Request.Header {
			r.header[strings.ToLower(key)] = append([]string(nil), values...)
		}
	})

	return r.header
}

// newRequest wraps r. The params map parameter names to the wildcard names used
// by http.ServeMux.
func newRequest(r *http.Request, pattern vapor.Pattern, params map[string]string) vapor.Request {
	return &request{Request: r, pattern: pattern, params: params}
}

// WithReadTimeout limits the time for reading a whole request.
func WithReadTimeout(timeout time.Duration) Option {
	return func(s *http.Server) {
		s.ReadTimeout = timeout
	}
}

// WithReadHeaderTimeout limits the time for reading request headers. The
// default is 10 seconds.
func WithReadHeaderTimeout(timeout time.Duration) Option {
	return func(s *http.Server) {
		s.ReadHeaderTimeout = timeout
	}
}

// WithWriteTimeout limits the time from the end of the request headers to the
// end of the response.
func WithWriteTimeout(timeout time.Duration) Option {
	return func(s *http.Server) {
		s.WriteTimeout = timeout
	}
}

// WithIdleTimeout limits how long an unused connection is kept open. The
// default is 2 minutes.
func WithIdleTimeout(timeout time.Duration) Option {
	return func(s *http.Server) {
		s.IdleTimeout = timeout
	}
}

// WithMaxHeaderBytes limits the size of the request headers.
func WithMaxHeaderBytes(n int) Option {
	return func(s *http.Server) {
		s.MaxHeaderBytes = n
	}
}

// WithMaxBodyBytes limits the size of request bodies. Reading more returns an
// error, and publish-only requests are answered with status 413. There is no
// limit by default.
func WithMaxBodyBytes(n int64) Option {
	return func(s *http.Server) {
		s.Handler = http.MaxBytesHandler(s.Handler, n)
	}
}

// WithErrorLog sets the logger for errors of the server and panics in handlers.
func WithErrorLog(logger *log.Logger) Option {
	return func(s *http.Server) {
		s.ErrorLog = logger
	}
}

// WithTLSConfig serves HTTPS with a copy of config, which must provide a
// certificate.
func WithTLSConfig(config *tls.Config) Option {
	return func(s *http.Server) {
		s.TLSConfig = config
	}
}

// WithBaseContext sets the function that returns the base context for all
// requests of a listener.
func WithBaseContext(fn func(net.Listener) context.Context) Option {
	return func(s *http.Server) {
		s.BaseContext = fn
	}
}

// WithConnContext sets the function that derives the context of a new
// connection.
func WithConnContext(fn func(ctx context.Context, c net.Conn) context.Context) Option {
	return func(s *http.Server) {
		s.ConnContext = fn
	}
}

// WithConnState sets the function that is called when the state of a connection
// changes.
func WithConnState(fn func(net.Conn, http.ConnState)) Option {
	return func(s *http.Server) {
		s.ConnState = fn
	}
}

// toGoPattern converts pattern to the syntax of http.ServeMux. It also returns
// the wildcard name generated for each parameter, because ServeMux accepts only
// Go identifiers.
func toGoPattern(pattern vapor.Pattern) (string, map[string]string, error) {
	route, err := pattern.Route()
	if err != nil {
		return "", nil, err
	}

	params := make(map[string]string)
	builder := bytes.NewBufferString("")

	if route.Method != "" {
		builder.WriteString(route.Method)
		builder.WriteRune(' ')
	}
	for i, seg := range route.Segments {
		if seg == "*" || seg == ">" {
			return "", nil, fmt.Errorf("pattern %q uses the NATS wildcard %q; use a parameter instead", pattern, seg)
		}
		builder.WriteRune('/')
		if name, ok := strings.CutPrefix(seg, ":"); ok {
			wildcard := fmt.Sprintf("vapor_%d", i)
			params[name] = wildcard
			seg = "{" + wildcard + "}"
		}
		builder.WriteString(seg)
	}
	if route.TrailingSlash {
		builder.WriteRune('/')
	}

	return builder.String(), params, nil
}
