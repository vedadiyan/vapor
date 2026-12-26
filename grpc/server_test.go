package grpc

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/vedadiyan/vapor"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func listen(t *testing.T, srv vapor.Server) *grpc.ClientConn {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	if err := srv.Listen(addr); err != nil {
		t.Fatal(err)
	}
	client, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

func timeout(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestUnaryCall(t *testing.T) {
	srv := New()
	if err := srv.HandleFunc("/test.Greeter/:method", func(r vapor.Request) vapor.Response {
		content, err := io.ReadAll(r.Content())
		if err != nil {
			t.Error(err)
		}
		in := &wrapperspb.StringValue{}
		if err := proto.Unmarshal(content, in); err != nil {
			t.Error(err)
		}
		if r.Subject() != "/test.Greeter/Hello" || r.Params()["method"] != "Hello" || r.Pattern() != "/test.Greeter/:method" {
			t.Errorf("subject = %q, params = %v, pattern = %q", r.Subject(), r.Params(), r.Pattern())
		}
		if r.ID() != "abc" || r.Method() != "" || r.QueryString() != "a=1" || r.Headers().Get("X-ID") != "abc" {
			t.Errorf("id = %q, method = %q, query = %q", r.ID(), r.Method(), r.QueryString())
		}
		if r.Type() != vapor.TypeRequiresReply {
			t.Errorf("type = %v", r.Type())
		}

		out, err := proto.Marshal(wrapperspb.String("hello " + in.Value))
		if err != nil {
			t.Error(err)
		}
		return vapor.NewResponse(200, vapor.WithContent(out), vapor.WithHeaders(vapor.KeyValue{"X-Test": {"one", "two"}}))
	}); err != nil {
		t.Fatal(err)
	}
	client := listen(t, srv)
	defer srv.Shutdown()

	ctx := metadata.AppendToOutgoingContext(timeout(t), "x-id", "abc", "x-q", "a=1")
	out := &wrapperspb.StringValue{}
	header, trailer := metadata.MD{}, metadata.MD{}
	if err := client.Invoke(ctx, "/test.Greeter/Hello", wrapperspb.String("vapor"), out, grpc.Header(&header), grpc.Trailer(&trailer)); err != nil {
		t.Fatal(err)
	}
	if out.Value != "hello vapor" {
		t.Fatalf("out = %q", out.Value)
	}
	if got := header.Get("x-test"); len(got) != 2 {
		t.Fatalf("x-test = %v", got)
	}
	if got := trailer.Get("x-status"); len(got) != 1 || got[0] != "200" {
		t.Fatalf("x-status = %v", got)
	}
}

func TestErrors(t *testing.T) {
	srv := New()
	for pattern, fn := range map[vapor.Pattern]func(vapor.Request) vapor.Response{
		"/a/missing": func(vapor.Request) vapor.Response {
			return vapor.NewResponse(404, vapor.WithContent([]byte("no such user")))
		},
		"/a/panic":     func(vapor.Request) vapor.Response { panic("boom") },
		"/a/nil":       func(vapor.Request) vapor.Response { return nil },
		"POST /a/post": func(vapor.Request) vapor.Response { return nil },
	} {
		if err := srv.HandleFunc(pattern, fn); err != nil {
			t.Fatal(err)
		}
	}
	client := listen(t, srv)
	defer srv.Shutdown()

	tests := []struct {
		method string
		want   codes.Code
	}{
		{"/a/missing", codes.NotFound},
		{"/a/panic", codes.Internal},
		{"/a/nil", codes.OK},
		{"/a/post", codes.Unimplemented},
		{"/a/unknown", codes.Unimplemented},
	}
	for _, tt := range tests {
		err := client.Invoke(timeout(t), tt.method, &wrapperspb.StringValue{}, &wrapperspb.StringValue{})
		if got := status.Code(err); got != tt.want {
			t.Errorf("%s: %v, want %v", tt.method, err, tt.want)
		}
	}

	err := client.Invoke(timeout(t), "/a/missing", &wrapperspb.StringValue{}, &wrapperspb.StringValue{})
	if got := status.Convert(err).Message(); got != "no such user" {
		t.Fatalf("message = %q", got)
	}
}

func TestClientStreamingIsRejected(t *testing.T) {
	srv := New()
	if err := srv.HandleFunc("/a/b", func(vapor.Request) vapor.Response {
		t.Error("handler was called")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	client := listen(t, srv)
	defer srv.Shutdown()

	stream, err := client.NewStream(timeout(t), &grpc.StreamDesc{ClientStreams: true}, "/a/b")
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := stream.SendMsg(wrapperspb.String("a")); err != nil {
			t.Fatal(err)
		}
	}
	if err := stream.RecvMsg(&wrapperspb.StringValue{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("error = %v", err)
	}
}

func TestPublishOnly(t *testing.T) {
	srv := New()
	release := make(chan struct{})
	finished := false
	if err := srv.HandleFunc("/a/b", func(r vapor.Request) vapor.Response {
		<-release
		if r.Type() != vapor.TypePublishOnly {
			t.Errorf("type = %v", r.Type())
		}
		if err := r.Context().Err(); err != nil {
			t.Errorf("context = %v", err)
		}
		finished = true
		return vapor.NewResponse(500)
	}); err != nil {
		t.Fatal(err)
	}
	client := listen(t, srv)

	ctx := metadata.AppendToOutgoingContext(timeout(t), "x-publishonly", "true")
	if err := client.Invoke(ctx, "/a/b", &wrapperspb.StringValue{}, &wrapperspb.StringValue{}); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := srv.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if !finished {
		t.Fatal("Shutdown() did not wait for the handler")
	}
}

func TestLifecycle(t *testing.T) {
	srv := New()
	if err := srv.Shutdown(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		client := listen(t, srv)
		if err := srv.Listen("127.0.0.1:0"); err == nil {
			t.Fatal("expected already-running error")
		}
		if err := New().Listen(client.Target()); err == nil {
			t.Fatal("expected address error")
		}
		if err := srv.Shutdown(); err != nil {
			t.Fatal(err)
		}
		srv.Wait()
	}
	for _, pattern := range []vapor.Pattern{"", "/single"} {
		if err := srv.HandleFunc(pattern, nil); err == nil {
			t.Errorf("HandleFunc(%q) returned no error", pattern)
		}
	}
}

func TestShutdownContextDeadline(t *testing.T) {
	srv := New()
	entered := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	if err := srv.HandleFunc("/a/b", func(r vapor.Request) vapor.Response {
		close(entered)
		<-release
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	client := listen(t, srv)
	ctx := timeout(t)
	go client.Invoke(ctx, "/a/b", &wrapperspb.StringValue{}, &wrapperspb.StringValue{})
	<-entered

	short, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := srv.ShutdownContext(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ShutdownContext() = %v", err)
	}

	done := make(chan struct{})
	go func() {
		srv.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Wait() did not return")
	}
}

func TestCodec(t *testing.T) {
	if _, err := (codec{}).Marshal("a"); err == nil {
		t.Error("Marshal() returned no error")
	}
	if err := (codec{}).Unmarshal(nil, "a"); err == nil {
		t.Error("Unmarshal() returned no error")
	}
	if got := (codec{}).Name(); got != "proto" {
		t.Errorf("Name() = %q", got)
	}
}

func TestToCode(t *testing.T) {
	tests := map[int]codes.Code{
		200: codes.OK,
		302: codes.OK,
		400: codes.InvalidArgument,
		401: codes.Unauthenticated,
		403: codes.PermissionDenied,
		404: codes.NotFound,
		405: codes.Unimplemented,
		409: codes.AlreadyExists,
		412: codes.FailedPrecondition,
		413: codes.ResourceExhausted,
		429: codes.ResourceExhausted,
		500: codes.Internal,
		503: codes.Unavailable,
		504: codes.DeadlineExceeded,
		0:   codes.Unknown,
	}
	for code, want := range tests {
		if got := toCode(code); got != want {
			t.Errorf("toCode(%d) = %v, want %v", code, got, want)
		}
	}
}
