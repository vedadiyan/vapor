// Package websocket is the WebSocket transport of Vapor.
//
// Clients send a Request as a JSON object in each message and receive a
// Response with the same ID. Requests on one connection are handled at the same
// time, so responses can arrive in another order.
package websocket

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/vedadiyan/vapor"
	"github.com/vedadiyan/vapor/internal/dispatch"
)

type (
	// Option configures the server.
	Option func(*options)

	// Request is the message sent by a client.
	Request struct {
		// ID is chosen by the client and returned in the response.
		ID string `json:"id,omitempty"`
		// Subject is the address that is matched with the patterns.
		Subject string `json:"subject"`
		// Method is an optional method, such as "GET".
		Method string `json:"method,omitempty"`
		// Query is an optional encoded query string.
		Query string `json:"query,omitempty"`
		// Headers are added to the headers of the opening handshake, and replace those
		// with the same name.
		Headers map[string][]string `json:"headers,omitempty"`
		// Content is the body. It is encoded as base64 in JSON.
		Content []byte `json:"content,omitempty"`
		// PublishOnly tells the server not to send a response.
		PublishOnly bool `json:"publishOnly,omitempty"`
	}

	// Response is the message sent to a client.
	Response struct {
		// ID is the ID of the request.
		ID string `json:"id,omitempty"`
		// Status is an HTTP status code.
		Status int `json:"status"`
		// Headers are the headers set by the handler.
		Headers map[string][]string `json:"headers,omitempty"`
		// Content is the body. It is encoded as base64 in JSON.
		Content []byte `json:"content,omitempty"`
	}

	// options holds the values set by Option.
	options struct {
		path         string
		origins      []string
		readLimit    int64
		maxHandlers  int
		writeTimeout time.Duration
		pingInterval time.Duration
		tlsConfig    *tls.Config
		errorLog     *log.Logger
	}

	// server implements vapor.Server on top of an http.Server that upgrades its
	// connections.
	server struct {
		server  *http.Server
		options options
		router  dispatch.Router
		session *session
		mut     sync.Mutex
		wg      sync.WaitGroup
		err     error
	}

	// session holds the connections and handlers between a call of Listen and the
	// end of the shutdown.
	session struct {
		ctx      context.Context
		cancel   context.CancelFunc
		closing  bool
		slots    chan struct{}
		conns    map[*connection]struct{}
		mut      sync.Mutex
		handlers sync.WaitGroup
		readers  sync.WaitGroup
	}

	// connection is a WebSocket connection with the locks it needs. The mut
	// serializes writes, and readMut protects the read deadline, which is no longer
	// extended once draining is set.
	connection struct {
		*websocket.Conn
		mut      sync.Mutex
		readMut  sync.Mutex
		draining bool
	}

	// request implements vapor.Request for a message.
	request struct {
		message     *Request
		handshake   http.Header
		pattern     vapor.Pattern
		tokens      map[string]int
		ctx         context.Context
		header      vapor.KeyValue
		headersOnce sync.Once
	}
)

const (
	// handshakeTimeout limits the time for the opening handshake.
	handshakeTimeout = 10 * time.Second
	// closeTimeout limits how long a client can take to answer a close message.
	closeTimeout = 5 * time.Second
)

// New returns a WebSocket server with the given options.
func New(opts ...Option) vapor.Server {
	out := &server{options: options{path: "/", readLimit: 1 << 20, writeTimeout: 10 * time.Second, pingInterval: 30 * time.Second}}
	for _, opt := range opts {
		opt(&out.options)
	}
	return out
}

// Listen starts serving on the TCP address addr and returns once connections
// are accepted.
func (srv *server) Listen(addr string) error {
	srv.mut.Lock()
	defer srv.mut.Unlock()

	if srv.server != nil {
		return fmt.Errorf("server is already running")
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	if srv.options.tlsConfig != nil {
		ln = tls.NewListener(ln, srv.options.tlsConfig)
	}

	ses := &session{conns: make(map[*connection]struct{})}
	ses.ctx, ses.cancel = context.WithCancel(context.Background())
	if srv.options.maxHandlers > 0 {
		ses.slots = make(chan struct{}, srv.options.maxHandlers)
	}

	server := &http.Server{
		ReadHeaderTimeout: handshakeTimeout,
		ErrorLog:          srv.options.errorLog,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != srv.options.path {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			srv.accept(ses, w, r)
		}),
	}

	srv.server = server
	srv.err = nil
	srv.session = ses
	srv.wg.Add(1)

	go func() {
		defer srv.wg.Done()
		if err := server.Serve(ln); err != nil && err != http.ErrServerClosed {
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

// ShutdownContext rejects new requests with status 503 and waits for running
// handlers until ctx is done. It then closes the connections with status 1001,
// which means that the server is going away.
func (srv *server) ShutdownContext(ctx context.Context) error {
	srv.mut.Lock()
	ref, ses := srv.server, srv.session
	if ref == nil || !ses.close() {
		srv.mut.Unlock()
		return nil
	}
	srv.wg.Add(1)
	srv.mut.Unlock()

	defer func() {
		ses.cancel()
		srv.mut.Lock()
		srv.server = nil
		srv.session = nil
		srv.mut.Unlock()
		srv.wg.Done()
	}()

	err := ref.Shutdown(ctx)
	if err == nil {
		err = dispatch.Wait(ctx, &ses.handlers)
	}
	if err != nil {
		_ = ref.Close()
	}
	ses.disconnect(ctx)
	return err
}

// Wait blocks until the server has stopped, and returns an error if it failed.
func (srv *server) Wait() error {
	srv.wg.Wait()
	srv.mut.Lock()
	defer srv.mut.Unlock()
	return srv.err
}

// HandleFunc registers fn for the messages that match pattern. A nil response
// is sent as status 202.
func (srv *server) HandleFunc(pattern vapor.Pattern, fn func(vapor.Request) vapor.Response) error {
	return srv.router.Handle(pattern, fn)
}

// accept upgrades an HTTP request and reads messages until the connection ends.
func (srv *server) accept(ses *session, w http.ResponseWriter, r *http.Request) {
	upgrader := websocket.Upgrader{HandshakeTimeout: handshakeTimeout}
	if len(srv.options.origins) > 0 {
		upgrader.CheckOrigin = srv.checkOrigin
	}

	ref, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer ref.Close()
	ref.SetReadLimit(srv.options.readLimit)

	conn := &connection{Conn: ref}
	if !ses.add(conn) {
		_ = conn.goAway()
		return
	}
	defer ses.remove(conn)

	ctx, cancel := context.WithCancel(ses.ctx)
	defer cancel()

	conn.SetPongHandler(func(string) error {
		return conn.extend(srv.options.pingInterval)
	})
	if srv.options.pingInterval > 0 {
		go conn.ping(ctx, srv.options.pingInterval)
	}

	for {
		if err := conn.extend(srv.options.pingInterval); err != nil {
			return
		}
		_, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		srv.receive(ctx, ses, conn, r.Header, data)
	}
}

// checkOrigin allows requests without an origin, from the same host, or from an
// origin that matches the configured patterns.
func (srv *server) checkOrigin(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}

	u, err := url.Parse(origin)
	if err != nil {
		return false
	}
	if strings.EqualFold(u.Host, r.Host) {
		return true
	}

	for _, pattern := range srv.options.origins {
		target := u.Host
		if strings.Contains(pattern, "://") {
			target = u.Scheme + "://" + u.Host
		}
		if ok, _ := path.Match(strings.ToLower(pattern), strings.ToLower(target)); ok {
			return true
		}
	}
	return false
}

// receive decodes a message and starts its handler. It blocks while the maximum
// number of handlers is running, which stops reading from the connection.
func (srv *server) receive(ctx context.Context, ses *session, conn *connection, handshake http.Header, data []byte) {
	message := &Request{}
	if err := json.Unmarshal(data, message); err != nil {
		srv.respond(ctx, conn, message, vapor.NewResponse(http.StatusBadRequest, vapor.WithContent([]byte("invalid message"))))
		return
	}

	route, status := srv.router.Match(message.Method, dispatch.Segments(message.Subject))
	if status != http.StatusOK {
		srv.respond(ctx, conn, message, vapor.NewResponse(status))
		return
	}

	req := &request{message: message, handshake: handshake, pattern: route.Pattern, tokens: route.Tokens, ctx: ctx}
	if message.PublishOnly {
		req.ctx = ses.ctx
	}

	if !ses.acquire(ctx) {
		srv.respond(ctx, conn, message, vapor.NewResponse(http.StatusServiceUnavailable))
		return
	}

	go func() {
		defer ses.release()
		if res := dispatch.Call(route.Handler, req, srv.logf); res != nil {
			srv.respond(ctx, conn, message, res)
			return
		}
		srv.respond(ctx, conn, message, vapor.NewResponse(http.StatusAccepted))
	}()
}

// respond sends res to the client, unless the message is publish-only. It
// closes the connection if that fails.
func (srv *server) respond(ctx context.Context, conn *connection, message *Request, res vapor.Response) {
	if message.PublishOnly {
		return
	}

	data, err := json.Marshal(&Response{
		ID:      message.ID,
		Status:  res.Status(),
		Headers: res.Headers(),
		Content: res.Content(),
	})
	if err != nil {
		srv.logf("cannot encode response for %s: %v", message.Subject, err)
		return
	}

	err = conn.write(data, srv.options.writeTimeout)
	if err == nil {
		return
	}
	if ctx.Err() == nil && !errors.Is(err, net.ErrClosed) && !errors.Is(err, websocket.ErrCloseSent) {
		srv.logf("cannot respond to %s: %v", message.Subject, err)
	}
	_ = conn.Close()
}

// fail stores the error that is returned by Wait.
func (srv *server) fail(err error) {
	srv.mut.Lock()
	defer srv.mut.Unlock()
	srv.err = err
}

// logf writes to the configured logger, or to the standard logger if none is
// set.
func (srv *server) logf(format string, args ...any) {
	if srv.options.errorLog != nil {
		srv.options.errorLog.Printf(format, args...)
		return
	}
	log.Printf(format, args...)
}

// close stops the session from accepting connections and requests. It returns
// false if that has already happened.
func (ses *session) close() bool {
	ses.mut.Lock()
	defer ses.mut.Unlock()
	if ses.closing {
		return false
	}
	ses.closing = true
	return true
}

// add registers a connection. It returns false if the session is closing.
func (ses *session) add(conn *connection) bool {
	ses.mut.Lock()
	defer ses.mut.Unlock()
	if ses.closing {
		return false
	}
	ses.conns[conn] = struct{}{}
	ses.readers.Add(1)
	return true
}

// remove forgets a connection that has ended.
func (ses *session) remove(conn *connection) {
	ses.mut.Lock()
	defer ses.mut.Unlock()
	delete(ses.conns, conn)
	ses.readers.Done()
}

// acquire waits for permission to run a handler. It returns false if ctx is
// done or the session is closing. Otherwise release must be called after the
// handler.
func (ses *session) acquire(ctx context.Context) bool {
	if ses.slots != nil {
		select {
		case ses.slots <- struct{}{}:
		case <-ctx.Done():
			return false
		}
	}

	ses.mut.Lock()
	defer ses.mut.Unlock()
	if ses.closing {
		if ses.slots != nil {
			<-ses.slots
		}
		return false
	}
	ses.handlers.Add(1)
	return true
}

// release ends a handler that was started after acquire.
func (ses *session) release() {
	if ses.slots != nil {
		<-ses.slots
	}
	ses.handlers.Done()
}

// disconnect sends a close message to all clients and waits until their
// connections have ended. It cuts the remaining ones when ctx is done.
func (ses *session) disconnect(ctx context.Context) {
	ses.mut.Lock()
	conns := make([]*connection, 0, len(ses.conns))
	for conn := range ses.conns {
		conns = append(conns, conn)
	}
	ses.mut.Unlock()

	for _, conn := range conns {
		go func() {
			if err := conn.goAway(); err != nil {
				_ = conn.Close()
			}
		}()
	}
	if err := dispatch.Wait(ctx, &ses.readers); err != nil {
		for _, conn := range conns {
			_ = conn.Close()
		}
	}
}

// write sends a text message. It can be called from several goroutines.
func (conn *connection) write(data []byte, timeout time.Duration) error {
	conn.mut.Lock()
	defer conn.mut.Unlock()

	_ = conn.SetWriteDeadline(time.Now().Add(timeout))
	return conn.WriteMessage(websocket.TextMessage, data)
}

// ping sends a ping at every interval until ctx is done, so that dead clients
// are noticed and proxies keep the connection open.
func (conn *connection) ping(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(interval)); err != nil {
				return
			}
		case <-ctx.Done():
			return
		}
	}
}

// extend allows the client two more intervals to send something. It does
// nothing if pings are disabled or the connection is closing.
func (conn *connection) extend(interval time.Duration) error {
	conn.readMut.Lock()
	defer conn.readMut.Unlock()

	if interval <= 0 || conn.draining {
		return nil
	}
	return conn.NetConn().SetReadDeadline(time.Now().Add(2 * interval))
}

// goAway tells the client that the server is shutting down, and limits the time
// for its answer.
func (conn *connection) goAway() error {
	deadline := time.Now().Add(closeTimeout)
	conn.readMut.Lock()
	conn.draining = true
	err := conn.NetConn().SetReadDeadline(deadline)
	conn.readMut.Unlock()
	if err != nil {
		return err
	}

	data := websocket.FormatCloseMessage(websocket.CloseGoingAway, "server is shutting down")
	return conn.WriteControl(websocket.CloseMessage, data, deadline)
}

// Content returns the content of the message.
func (r *request) Content() io.ReadCloser {
	return io.NopCloser(bytes.NewReader(r.message.Content))
}

// Context returns a context that ends with the connection or, for publish-only
// messages, with the server.
func (r *request) Context() context.Context {
	return r.ctx
}

// Type returns vapor.TypePublishOnly if the message is marked as publish-only.
func (r *request) Type() vapor.Type {
	if r.message.PublishOnly {
		return vapor.TypePublishOnly
	}
	return vapor.TypeRequiresReply
}

// Subject returns the subject of the message.
func (r *request) Subject() string {
	return r.message.Subject
}

// Method returns the method of the message.
func (r *request) Method() string {
	return r.message.Method
}

// ID returns the ID of the message.
func (r *request) ID() string {
	return r.message.ID
}

// Params returns the parameters taken from the subject.
func (r *request) Params() vapor.ParamStore {
	return dispatch.Params(dispatch.Segments(r.message.Subject), r.tokens)
}

// Pattern returns the pattern that matched the message.
func (r *request) Pattern() vapor.Pattern {
	return r.pattern
}

// QueryString returns the query string of the message.
func (r *request) QueryString() vapor.QueryString {
	return vapor.QueryString(r.message.Query)
}

// Headers returns the headers of the handshake and the message with lowercase
// keys. Those of the message take precedence.
func (r *request) Headers() vapor.KeyValue {
	r.headersOnce.Do(func() {
		r.header = make(vapor.KeyValue, len(r.handshake)+len(r.message.Headers))

		for key, values := range r.handshake {
			r.header[strings.ToLower(key)] = append([]string(nil), values...)
		}
		for key, values := range r.message.Headers {
			r.header[strings.ToLower(key)] = append([]string(nil), values...)
		}
	})

	return r.header
}

// WithPath sets the path that accepts connections. The default is "/".
func WithPath(path string) Option {
	return func(o *options) {
		o.path = path
	}
}

// WithOriginPatterns allows browsers to connect from other hosts. A pattern
// such as "*.example.com" is compared with the host of the origin. If it
// contains "://", it is compared with the scheme and the host. By default only
// the same host is allowed.
func WithOriginPatterns(patterns ...string) Option {
	return func(o *options) {
		o.origins = patterns
	}
}

// WithReadLimit limits the size of a message in bytes. The default is 1 MiB.
func WithReadLimit(n int64) Option {
	return func(o *options) {
		o.readLimit = n
	}
}

// WithMaxHandlers limits how many handlers run at once for all connections.
// There is no limit by default.
func WithMaxHandlers(n int) Option {
	return func(o *options) {
		o.maxHandlers = n
	}
}

// WithWriteTimeout limits the time for sending a response. A client that takes
// longer is disconnected. The default is 10 seconds.
func WithWriteTimeout(timeout time.Duration) Option {
	return func(o *options) {
		o.writeTimeout = timeout
	}
}

// WithPingInterval sets how often clients are pinged. A client that is silent
// for two intervals is disconnected. Zero disables pings. The default is 30
// seconds.
func WithPingInterval(interval time.Duration) Option {
	return func(o *options) {
		o.pingInterval = interval
	}
}

// WithTLSConfig serves secure connections with config, which must provide a
// certificate.
func WithTLSConfig(config *tls.Config) Option {
	return func(o *options) {
		o.tlsConfig = config
	}
}

// WithErrorLog sets the logger for errors of the server and panics in handlers.
func WithErrorLog(logger *log.Logger) Option {
	return func(o *options) {
		o.errorLog = logger
	}
}
