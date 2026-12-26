// Package nats is the NATS transport of Vapor. It uses core NATS, which
// delivers a message at most once.
//
// Patterns are converted to subjects: "/users/:id" subscribes to "users.*". The
// headers X-Method, X-ID and X-Q provide the method, ID and query string of a
// request, and replies carry their status in X-Status. A message without a
// reply subject is a publish-only request.
package nats

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/nats-io/nats.go"
	"github.com/vedadiyan/vapor"
	"github.com/vedadiyan/vapor/internal/dispatch"
)

type (
	// Config holds the settings that are not part of the NATS client options.
	Config struct {
		// Queue is the queue group of all subscriptions. Each message goes to one
		// server of the group. If it is empty, every server receives every message.
		Queue string
		// MaxHandlers limits how many handlers run at once. Further messages wait in
		// the NATS client. There is no limit if it is zero.
		MaxHandlers int
	}

	// server implements vapor.Server and vapor.Checker on top of a NATS connection.
	server struct {
		server   *nats.Conn
		options  []nats.Option
		config   Config
		router   dispatch.Router
		subjects []string
		session  *session
		mut      sync.Mutex
		wg       sync.WaitGroup
		err      error
	}

	// session holds the state between a call of Listen and the end of the shutdown.
	session struct {
		ctx           context.Context
		cancel        context.CancelFunc
		closing       bool
		slots         chan struct{}
		subscriptions []subscription
		handlers      sync.WaitGroup
	}

	// subscription is a NATS subscription whose done channel is closed after its
	// last message was passed on.
	subscription struct {
		*nats.Subscription
		done chan struct{}
	}

	// request implements vapor.Request for a NATS message.
	request struct {
		*nats.Msg
		tokens      map[string]int
		pattern     vapor.Pattern
		ctx         context.Context
		header      vapor.KeyValue
		headersOnce sync.Once
	}
)

// New returns a NATS server with the given client options. Every server
// receives every message; use NewWithQueue to share them between servers.
func New(opts ...nats.Option) vapor.Server {
	return NewWithConfig(Config{}, opts...)
}

// NewWithQueue returns a NATS server that shares its messages with the other
// servers of the queue group.
func NewWithQueue(queue string, opts ...nats.Option) vapor.Server {
	return NewWithConfig(Config{Queue: queue}, opts...)
}

// NewWithConfig returns a NATS server with the given configuration and client
// options.
func NewWithConfig(config Config, opts ...nats.Option) vapor.Server {
	return &server{config: config, options: opts}
}

// Listen connects to the NATS URL addr and subscribes to all patterns. It
// returns once the subscriptions are active. With the option
// nats.RetryOnFailedConnect it also returns if NATS is not available yet, and
// connects later.
func (srv *server) Listen(addr string) error {
	srv.mut.Lock()
	defer srv.mut.Unlock()
	if srv.server != nil {
		return fmt.Errorf("server is already running")
	}
	conn, err := nats.Connect(addr, srv.options...)
	if err != nil {
		return err
	}

	ses := &session{}
	ses.ctx, ses.cancel = context.WithCancel(context.Background())
	if srv.config.MaxHandlers > 0 {
		ses.slots = make(chan struct{}, srv.config.MaxHandlers)
	}

	for _, subject := range srv.subjects {
		if err := srv.subscribe(conn, ses, subject); err != nil {
			ses.cancel()
			conn.Close()
			return err
		}
	}
	if err := flush(conn); err != nil {
		ses.cancel()
		conn.Close()
		return err
	}

	closed := conn.ClosedHandler()
	conn.SetClosedHandler(func(conn *nats.Conn) {
		if closed != nil {
			closed(conn)
		}
		go func() {
			srv.fail(ses, conn.LastError())
			_ = srv.shutdown(context.Background(), ses)
		}()
	})

	srv.server = conn
	srv.session = ses
	srv.err = nil
	srv.wg.Add(1)
	return nil
}

// Shutdown stops the server and waits up to vapor.DefaultShutdownTimeout for
// running handlers.
func (srv *server) Shutdown() error {
	ctx, cancel := context.WithTimeout(context.Background(), vapor.DefaultShutdownTimeout)
	defer cancel()
	return srv.ShutdownContext(ctx)
}

// ShutdownContext stops receiving messages and waits for running handlers until
// ctx is done or the drain timeout of the connection has passed. It then closes
// the connection.
func (srv *server) ShutdownContext(ctx context.Context) error {
	srv.mut.Lock()
	ses := srv.session
	srv.mut.Unlock()
	return srv.shutdown(ctx, ses)
}

// shutdown ends ses, unless it has already ended or is being shut down.
func (srv *server) shutdown(ctx context.Context, ses *session) error {
	srv.mut.Lock()
	if ses == nil || srv.session != ses || ses.closing {
		srv.mut.Unlock()
		return nil
	}
	ses.closing = true
	conn := srv.server
	srv.mut.Unlock()

	defer func() {
		ses.cancel()
		conn.Close()
		srv.mut.Lock()
		srv.server = nil
		srv.session = nil
		srv.mut.Unlock()
		srv.wg.Done()
	}()

	timeout := conn.Opts.DrainTimeout
	if timeout <= 0 {
		timeout = nats.DefaultDrainTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	connected := conn.IsConnected()
	for _, sub := range ses.subscriptions {
		if connected {
			_ = sub.Drain()
			continue
		}
		_ = sub.Unsubscribe()
	}
	for _, sub := range ses.subscriptions {
		select {
		case <-sub.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	if err := dispatch.Wait(ctx, &ses.handlers); err != nil {
		return err
	}
	if conn.IsReconnecting() {
		return nats.ErrConnectionReconnecting
	}
	return conn.FlushWithContext(ctx)
}

// Wait blocks until the server has stopped, and returns an error if the
// connection was lost for good.
func (srv *server) Wait() error {
	srv.wg.Wait()
	srv.mut.Lock()
	defer srv.mut.Unlock()
	return srv.err
}

// Check returns an error if the server is not connected.
func (srv *server) Check(context.Context) error {
	srv.mut.Lock()
	conn := srv.server
	srv.mut.Unlock()

	if conn == nil {
		return errors.New("server is not running")
	}
	if !conn.IsConnected() {
		return fmt.Errorf("connection is %s", strings.ToLower(conn.Status().String()))
	}
	return nil
}

// fail stores the error that is returned by Wait, unless ses has already ended
// or is being shut down.
func (srv *server) fail(ses *session, err error) {
	srv.mut.Lock()
	defer srv.mut.Unlock()
	if srv.session != ses || ses.closing {
		return
	}
	if err == nil {
		err = nats.ErrConnectionClosed
	}
	srv.err = fmt.Errorf("connection lost: %w", err)
}

// HandleFunc registers fn for the messages that match pattern. It can also be
// called after Listen. If several patterns match a message, only the most
// specific one handles it. A nil response sends no reply.
func (srv *server) HandleFunc(pattern vapor.Pattern, fn func(vapor.Request) vapor.Response) error {
	subject, route, err := toSubject(pattern)
	if err != nil {
		return err
	}

	srv.mut.Lock()
	defer srv.mut.Unlock()

	if err := srv.router.Add(route, &dispatch.Route{
		Pattern: pattern,
		Subject: subject,
		Tokens:  dispatch.Tokens(route.Segments),
		Handler: fn,
	}); err != nil {
		return err
	}

	if slices.Contains(srv.subjects, subject) {
		return nil
	}
	srv.subjects = append(srv.subjects, subject)

	if srv.session != nil && !srv.session.closing {
		if err := srv.subscribe(srv.server, srv.session, subject); err != nil {
			return err
		}
		return flush(srv.server)
	}
	return nil
}

// subscribe adds a subscription for subject to ses. Its callback ignores
// messages that belong to a more specific pattern with another subject.
func (srv *server) subscribe(conn *nats.Conn, ses *session, subject string) error {
	sub, err := conn.QueueSubscribe(subject, srv.config.Queue, func(msg *nats.Msg) {
		route, status := srv.router.Match(msg.Header.Get("X-Method"), strings.Split(msg.Subject, "."))
		if route == nil || route.Subject != subject {
			return
		}
		if status != http.StatusOK {
			respond(conn, msg, vapor.NewResponse(status))
			return
		}

		if ses.slots != nil {
			select {
			case ses.slots <- struct{}{}:
			case <-ses.ctx.Done():
				return
			}
		}

		ses.handlers.Add(1)
		go func() {
			defer ses.handlers.Done()
			if ses.slots != nil {
				defer func() { <-ses.slots }()
			}

			req := newRequest(msg, route.Pattern, route.Tokens).(*request)
			req.ctx = ses.ctx
			if res := dispatch.Call(route.Handler, req, log.Printf); res != nil {
				respond(conn, msg, res)
			}
		}()
	})
	if err != nil {
		return err
	}

	done := make(chan struct{})
	sub.SetClosedHandler(func(string) { close(done) })
	ses.subscriptions = append(ses.subscriptions, subscription{Subscription: sub, done: done})
	return nil
}

// flush waits until the NATS server has processed all subscriptions. It does
// nothing without a connection.
func flush(conn *nats.Conn) error {
	if !conn.IsConnected() {
		return nil
	}
	return conn.Flush()
}

// respond sends res to the reply subject of msg, if it has one. Errors are
// passed to the error handler of the connection.
func respond(conn *nats.Conn, msg *nats.Msg, res vapor.Response) {
	if len(msg.Reply) == 0 {
		return
	}

	out := &nats.Msg{
		Header: make(nats.Header),
	}

	for key, values := range res.Headers() {
		for _, value := range values {
			out.Header.Add(key, value)
		}
	}

	out.Header.Add("X-Status", strconv.Itoa(res.Status()))

	out.Data = res.Content()
	if err := msg.RespondMsg(out); err != nil {
		if fn := conn.ErrorHandler(); fn != nil {
			fn(conn, msg.Sub, err)
		}
	}
}

// Content returns the message data.
func (r *request) Content() io.ReadCloser {
	return io.NopCloser(bytes.NewReader(r.Data))
}

// Context returns a context that ends with the server.
func (r *request) Context() context.Context {
	return r.ctx
}

// Type returns vapor.TypeRequiresReply if the message has a reply subject.
func (r *request) Type() vapor.Type {
	if len(r.Msg.Reply) != 0 {
		return vapor.TypeRequiresReply
	}
	return vapor.TypePublishOnly
}

// Subject returns the subject of the message.
func (r *request) Subject() string {
	return r.Msg.Subject
}

// Method returns the X-Method header.
func (r *request) Method() string {
	return r.Msg.Header.Get("X-Method")
}

// Params returns the parameters taken from the subject.
func (r *request) Params() vapor.ParamStore {
	return getParams(r.Msg.Subject, r.tokens)
}

// Pattern returns the pattern that matched the message.
func (r *request) Pattern() vapor.Pattern {
	return r.pattern
}

// QueryString returns the X-Q header.
func (r *request) QueryString() vapor.QueryString {
	return vapor.QueryString(r.Msg.Header.Get("X-Q"))
}

// ID returns the X-ID header.
func (r *request) ID() string {
	return r.Header.Get("X-ID")
}

// Headers returns a copy of the message headers with lowercase keys.
func (r *request) Headers() vapor.KeyValue {
	r.headersOnce.Do(func() {
		r.header = make(vapor.KeyValue, len(r.Msg.Header))

		for key, values := range r.Msg.Header {
			r.header[strings.ToLower(key)] = append([]string(nil), values...)
		}
	})

	return r.header
}

// newRequest wraps r. The tokens map parameter names to their position in the
// subject.
func newRequest(r *nats.Msg, patten vapor.Pattern, tokens map[string]int) vapor.Request {
	return &request{Msg: r, tokens: tokens, pattern: patten, ctx: context.Background()}
}

// toSubject converts pattern to a NATS subject. It also returns the parsed
// pattern with one segment for each token of the subject, because a segment
// such as "v1.2" becomes two tokens.
func toSubject(pattern vapor.Pattern) (string, vapor.Route, error) {
	route, err := pattern.Route()
	if err != nil {
		return "", vapor.Route{}, err
	}
	if len(route.Segments) == 0 {
		return "", vapor.Route{}, fmt.Errorf("pattern %q would match every subject, including replies", pattern)
	}

	parts := make([]string, 0, len(route.Segments))
	segments := make([]string, 0, len(route.Segments))
	for i, seg := range route.Segments {
		if strings.HasPrefix(seg, ":") {
			parts = append(parts, "*")
			segments = append(segments, seg)
			continue
		}
		if strings.ContainsAny(seg, "{}") {
			return "", vapor.Route{}, fmt.Errorf("pattern %q uses a ServeMux wildcard %q; use a parameter instead", pattern, seg)
		}
		if seg == ">" && i > 0 && i == len(route.Segments)-1 && !route.TrailingSlash {
			route.TrailingSlash = true
			continue
		}
		for _, part := range strings.Split(seg, ".") {
			if part == "" || part == ">" {
				return "", vapor.Route{}, fmt.Errorf("pattern %q is not a valid NATS subject", pattern)
			}
			parts = append(parts, part)
			segments = append(segments, part)
		}
	}
	if route.TrailingSlash {
		parts = append(parts, ">")
	}

	route.Segments = segments
	return strings.Join(parts, "."), route, nil
}

// getParams returns the parameter values found in subject.
func getParams(subject string, tokens map[string]int) vapor.ParamStore {
	return dispatch.Params(strings.Split(subject, "."), tokens)
}
