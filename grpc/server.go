// Package grpc is the gRPC transport of Vapor. It serves unary calls.
//
// Patterns match the full method name, such as "/users.UserService/GetUser".
// The content of requests and responses is the encoded protobuf message.
//
// The metadata x-method, x-id and x-q provide the method, ID and query string
// of a request. A call with x-publishonly set to "true" is answered before its
// handler has finished.
package grpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/vedadiyan/vapor"
	"github.com/vedadiyan/vapor/internal/dispatch"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type (
	// server implements vapor.Server on top of a grpc.Server.
	server struct {
		server  *grpc.Server
		options []grpc.ServerOption
		router  dispatch.Router
		mut     sync.Mutex
		wg      sync.WaitGroup
		publish sync.WaitGroup
		closing bool
		ctx     context.Context
		cancel  context.CancelFunc
		err     error
	}

	// request implements vapor.Request for a unary call.
	request struct {
		subject     string
		content     []byte
		ctx         context.Context
		metadata    metadata.MD
		pattern     vapor.Pattern
		tokens      map[string]int
		header      vapor.KeyValue
		headersOnce sync.Once
	}

	// frame holds an encoded protobuf message.
	frame struct {
		data []byte
	}

	// codec passes encoded messages through unchanged.
	codec struct{}
)

// New returns a gRPC server with the given options, such as credentials and
// message limits. The codec and the handler for unknown services are always set
// by Vapor.
func New(opts ...grpc.ServerOption) vapor.Server {
	return &server{options: opts}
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

	opts := append([]grpc.ServerOption{}, srv.options...)
	opts = append(opts, grpc.ForceServerCodec(codec{}), grpc.UnknownServiceHandler(srv.handle))

	server := grpc.NewServer(opts...)
	srv.server = server
	srv.err = nil
	srv.ctx, srv.cancel = context.WithCancel(context.Background())
	srv.wg.Add(1)

	go func() {
		defer srv.wg.Done()
		if err := server.Serve(ln); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			log.Printf("server error: %v", err)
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

	done := make(chan struct{})
	go func() {
		ref.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
		return dispatch.Wait(ctx, &srv.publish)
	case <-ctx.Done():
		go ref.Stop()
		return ctx.Err()
	}
}

// Wait blocks until the server has stopped, and returns an error if it failed.
func (srv *server) Wait() error {
	srv.wg.Wait()
	srv.mut.Lock()
	defer srv.mut.Unlock()
	return srv.err
}

// HandleFunc registers fn for the calls that match pattern. The pattern needs
// at least two segments, because a gRPC method name consists of a service and a
// method.
func (srv *server) HandleFunc(pattern vapor.Pattern, fn func(vapor.Request) vapor.Response) error {
	route, err := pattern.Route()
	if err != nil {
		return err
	}
	if len(route.Segments) == 1 && !route.TrailingSlash {
		return fmt.Errorf("pattern %q needs a service and a method, as in /service/method", pattern)
	}
	return srv.router.Handle(pattern, fn)
}

// fail stores the error that is returned by Wait.
func (srv *server) fail(err error) {
	srv.mut.Lock()
	defer srv.mut.Unlock()
	srv.err = err
}

// handle serves every call. It finds the handler, reads the single request
// message, and sends the response or the matching gRPC status.
func (srv *server) handle(_ any, stream grpc.ServerStream) error {
	subject, _ := grpc.MethodFromServerStream(stream)
	md, _ := metadata.FromIncomingContext(stream.Context())

	req := &request{subject: subject, metadata: md, ctx: stream.Context()}
	route, code := srv.router.Match(req.Method(), dispatch.Segments(subject))
	if code != http.StatusOK {
		return status.Errorf(codes.Unimplemented, "%s: %s", subject, strings.ToLower(http.StatusText(code)))
	}
	req.pattern = route.Pattern
	req.tokens = route.Tokens

	in := &frame{}
	if err := stream.RecvMsg(in); err != nil {
		return err
	}
	if err := stream.RecvMsg(&frame{}); err != io.EOF {
		if err != nil {
			return err
		}
		return status.Error(codes.Unimplemented, "client streaming is not supported")
	}
	req.content = in.data

	if req.Type() == vapor.TypePublishOnly {
		srv.mut.Lock()
		lifetime := srv.ctx
		srv.mut.Unlock()

		ctx, cancel := dispatch.Detach(req.ctx, lifetime)
		req.ctx = ctx
		srv.publish.Add(1)
		go func() {
			defer srv.publish.Done()
			defer cancel()
			dispatch.Call(route.Handler, req, log.Printf)
		}()
		return stream.SendMsg(&frame{})
	}

	res := dispatch.Call(route.Handler, req, log.Printf)
	if res == nil {
		return stream.SendMsg(&frame{})
	}

	out := make(metadata.MD)
	for key, values := range res.Headers() {
		out.Append(key, values...)
	}
	if err := stream.SetHeader(out); err != nil {
		return err
	}
	stream.SetTrailer(metadata.Pairs("x-status", strconv.Itoa(res.Status())))

	if code := toCode(res.Status()); code != codes.OK {
		return status.Error(code, string(res.Content()))
	}
	return stream.SendMsg(&frame{data: res.Content()})
}

// Content returns the encoded request message.
func (r *request) Content() io.ReadCloser {
	return io.NopCloser(bytes.NewReader(r.content))
}

// Context returns the context of the call. For publish-only calls it ends with
// the server instead of the call.
func (r *request) Context() context.Context {
	return r.ctx
}

// Type returns vapor.TypePublishOnly if the x-publishonly metadata is "true".
func (r *request) Type() vapor.Type {
	if r.get("x-publishonly") == "true" {
		return vapor.TypePublishOnly
	}
	return vapor.TypeRequiresReply
}

// Subject returns the full method name.
func (r *request) Subject() string {
	return r.subject
}

// Method returns the x-method metadata.
func (r *request) Method() string {
	return r.get("x-method")
}

// ID returns the x-id metadata.
func (r *request) ID() string {
	return r.get("x-id")
}

// Params returns the parameters taken from the method name.
func (r *request) Params() vapor.ParamStore {
	return dispatch.Params(dispatch.Segments(r.subject), r.tokens)
}

// Pattern returns the pattern that matched the call.
func (r *request) Pattern() vapor.Pattern {
	return r.pattern
}

// QueryString returns the x-q metadata.
func (r *request) QueryString() vapor.QueryString {
	return vapor.QueryString(r.get("x-q"))
}

// Headers returns the metadata of the call with lowercase keys.
func (r *request) Headers() vapor.KeyValue {
	r.headersOnce.Do(func() {
		r.header = make(vapor.KeyValue, len(r.metadata))

		for key, values := range r.metadata {
			r.header[strings.ToLower(key)] = append([]string(nil), values...)
		}
	})

	return r.header
}

// get returns the first metadata value for key, or an empty string.
func (r *request) get(key string) string {
	if values := r.metadata.Get(key); len(values) > 0 {
		return values[0]
	}
	return ""
}

// Marshal returns the content of a frame.
func (codec) Marshal(v any) ([]byte, error) {
	out, ok := v.(*frame)
	if !ok {
		return nil, fmt.Errorf("cannot marshal %T", v)
	}
	return out.data, nil
}

// Unmarshal stores a copy of data in a frame.
func (codec) Unmarshal(data []byte, v any) error {
	out, ok := v.(*frame)
	if !ok {
		return fmt.Errorf("cannot unmarshal into %T", v)
	}
	out.data = append([]byte(nil), data...)
	return nil
}

// Name returns the name of the protobuf codec, which clients use by default.
func (codec) Name() string {
	return "proto"
}

// toCode converts an HTTP status to the closest gRPC code.
func toCode(code int) codes.Code {
	switch code {
	case http.StatusUnauthorized:
		return codes.Unauthenticated
	case http.StatusForbidden:
		return codes.PermissionDenied
	case http.StatusNotFound:
		return codes.NotFound
	case http.StatusConflict:
		return codes.AlreadyExists
	case http.StatusPreconditionFailed:
		return codes.FailedPrecondition
	case http.StatusTooManyRequests, http.StatusRequestEntityTooLarge:
		return codes.ResourceExhausted
	case http.StatusRequestTimeout, http.StatusGatewayTimeout:
		return codes.DeadlineExceeded
	case http.StatusMethodNotAllowed, http.StatusNotImplemented:
		return codes.Unimplemented
	case http.StatusServiceUnavailable:
		return codes.Unavailable
	}

	switch {
	case code >= 200 && code < 400:
		return codes.OK
	case code >= 400 && code < 500:
		return codes.InvalidArgument
	case code >= 500 && code < 600:
		return codes.Internal
	}
	return codes.Unknown
}
