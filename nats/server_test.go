package nats

import (
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/vedadiyan/vapor"
)

func startTestServer(t *testing.T) *natsserver.Server {
	t.Helper()

	opts := &natsserver.Options{
		Host:   "127.0.0.1",
		Port:   -1,
		NoLog:  true,
		NoSigs: true,
	}

	ns, err := natsserver.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}

	go ns.Start()

	if !ns.ReadyForConnections(5 * time.Second) {
		ns.Shutdown()
		t.Fatal("NATS server did not become ready")
	}

	t.Cleanup(ns.Shutdown)

	return ns
}

func TestServerHandleFunc(t *testing.T) {
	ns := startTestServer(t)

	srv := New().(*server)

	err := srv.HandleFunc(vapor.Pattern("users/:id"), func(r vapor.Request) vapor.Response {
		if r.Subject() != "users.42" {
			t.Errorf("subject = %q", r.Subject())
		}

		if r.Params()["id"] != "42" {
			t.Errorf("id = %q", r.Params()["id"])
		}

		if r.Method() != "GET" {
			t.Errorf("method = %q", r.Method())
		}

		if r.QueryString() != "foo=bar" {
			t.Errorf("query = %q", r.QueryString())
		}

		return vapor.NewResponse(
			200,
			vapor.WithHeaders(vapor.KeyValue{
				"Content-Type": {"text/plain"},
			}),
			vapor.WithContent([]byte("hello")),
		)
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := srv.Listen(ns.ClientURL()); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()

	client, err := nats.Connect(ns.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	msg := &nats.Msg{
		Subject: "users.42",
		Data:    []byte("request"),
		Header:  nats.Header{},
	}

	msg.Header.Set("X-Method", "GET")
	msg.Header.Set("X-Q", "foo=bar")

	reply, err := client.RequestMsg(msg, time.Second)
	if err != nil {
		t.Fatal(err)
	}

	if string(reply.Data) != "hello" {
		t.Fatalf("body = %q", reply.Data)
	}

	if reply.Header.Get("Content-Type") != "text/plain" {
		t.Fatalf("content-type = %q", reply.Header.Get("Content-Type"))
	}

	if reply.Header.Get("X-Status") != "200" {
		t.Fatalf("status = %q", reply.Header.Get("X-Status"))
	}
}

func TestServerListenAndShutdown(t *testing.T) {
	ns := startTestServer(t)

	srv := New().(*server)

	if err := srv.Listen(ns.ClientURL()); err != nil {
		t.Fatal(err)
	}

	srv.mut.Lock()
	if srv.server == nil {
		srv.mut.Unlock()
		t.Fatal("server should not be nil")
	}
	srv.mut.Unlock()

	if err := srv.Shutdown(); err != nil {
		t.Fatal(err)
	}

	srv.Wait()

	srv.mut.Lock()
	defer srv.mut.Unlock()

	if srv.server != nil {
		t.Fatal("server should be nil after shutdown")
	}
}

func TestServerAlreadyRunning(t *testing.T) {
	ns := startTestServer(t)

	srv := New().(*server)

	if err := srv.Listen(ns.ClientURL()); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()

	if err := srv.Listen(ns.ClientURL()); err == nil {
		t.Fatal("expected already-running error")
	}
}

func TestServerHandleFuncAfterListen(t *testing.T) {
	ns := startTestServer(t)

	srv := New().(*server)

	if err := srv.Listen(ns.ClientURL()); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()

	if err := srv.HandleFunc(vapor.Pattern("hello"), func(r vapor.Request) vapor.Response {
		return vapor.NewResponse(
			200,
			vapor.WithContent([]byte("hello")),
		)
	}); err != nil {
		t.Fatal(err)
	}

	client, err := nats.Connect(ns.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	msg, err := client.Request("hello", nil, time.Second)
	if err != nil {
		t.Fatal(err)
	}

	if string(msg.Data) != "hello" {
		t.Fatalf("body = %q", msg.Data)
	}
}

func TestRequestHeaders(t *testing.T) {
	ns := startTestServer(t)

	srv := New().(*server)

	var got vapor.Request
	done := make(chan struct{})

	err := srv.HandleFunc(vapor.Pattern("test"), func(r vapor.Request) vapor.Response {
		got = r
		close(done)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := srv.Listen(ns.ClientURL()); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()

	client, err := nats.Connect(ns.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	msg := &nats.Msg{
		Subject: "test",
		Data:    []byte("hello"),
		Header:  nats.Header{},
	}

	msg.Header.Set("X-ID", "abc")
	msg.Header.Set("X-Method", "GET")
	msg.Header.Set("X-Q", "foo=bar")

	if err := client.PublishMsg(msg); err != nil {
		t.Fatal(err)
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for handler")
	}

	if got == nil {
		t.Fatal("request was not received")
	}

	if got.ID() != "abc" {
		t.Errorf("ID = %q", got.ID())
	}

	if got.Method() != "GET" {
		t.Errorf("Method = %q", got.Method())
	}

	if got.QueryString() != "foo=bar" {
		t.Errorf("QueryString = %q", got.QueryString())
	}

	if got.Headers().Get("X-ID") != "abc" {
		t.Errorf("X-ID = %q", got.Headers().Get("X-ID"))
	}
}

func TestPublishOnly(t *testing.T) {
	ns := startTestServer(t)

	srv := New().(*server)

	done := make(chan struct{})

	err := srv.HandleFunc(vapor.Pattern("events"), func(r vapor.Request) vapor.Response {
		if r.Type() != vapor.TypePublishOnly {
			t.Errorf("type = %v", r.Type())
		}

		close(done)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := srv.Listen(ns.ClientURL()); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()

	client, err := nats.Connect(ns.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	if err := client.Publish("events", []byte("hello")); err != nil {
		t.Fatal(err)
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for handler")
	}
}

func TestRequestRequiresReply(t *testing.T) {
	ns := startTestServer(t)

	srv := New().(*server)

	err := srv.HandleFunc(vapor.Pattern("request"), func(r vapor.Request) vapor.Response {
		if r.Type() != vapor.TypeRequiresReply {
			t.Errorf("type = %v", r.Type())
		}

		return vapor.NewResponse(
			200,
			vapor.WithContent([]byte("ok")),
		)
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := srv.Listen(ns.ClientURL()); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()

	client, err := nats.Connect(ns.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	msg, err := client.Request("request", nil, time.Second)
	if err != nil {
		t.Fatal(err)
	}

	if string(msg.Data) != "ok" {
		t.Fatalf("body = %q", msg.Data)
	}
}

func TestRequestContent(t *testing.T) {
	ns := startTestServer(t)

	srv := New().(*server)

	var body string
	done := make(chan struct{})

	err := srv.HandleFunc(vapor.Pattern("echo"), func(r vapor.Request) vapor.Response {
		data, err := io.ReadAll(r.Content())
		if err != nil {
			t.Errorf("read body: %v", err)
		}

		body = string(data)
		close(done)

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := srv.Listen(ns.ClientURL()); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()

	client, err := nats.Connect(ns.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	if err := client.Publish("echo", []byte("hello")); err != nil {
		t.Fatal(err)
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for handler")
	}

	if body != "hello" {
		t.Fatalf("body = %q", body)
	}
}

func TestRequestContext(t *testing.T) {
	ns := startTestServer(t)

	srv := New().(*server)

	var got context.Context
	done := make(chan struct{})

	err := srv.HandleFunc(vapor.Pattern("context"), func(r vapor.Request) vapor.Response {
		got = r.Context()
		close(done)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := srv.Listen(ns.ClientURL()); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()

	client, err := nats.Connect(ns.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	if err := client.Publish("context", nil); err != nil {
		t.Fatal(err)
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for handler")
	}

	if got == nil {
		t.Fatal("context should not be nil")
	}
}

func TestRequestSubject(t *testing.T) {
	ns := startTestServer(t)

	srv := New().(*server)

	var subject string
	done := make(chan struct{})

	err := srv.HandleFunc(vapor.Pattern("hello"), func(r vapor.Request) vapor.Response {
		subject = r.Subject()
		close(done)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := srv.Listen(ns.ClientURL()); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()

	client, err := nats.Connect(ns.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	if err := client.Publish("hello", nil); err != nil {
		t.Fatal(err)
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for handler")
	}

	if subject != "hello" {
		t.Fatalf("subject = %q", subject)
	}
}

func TestRequestPattern(t *testing.T) {
	ns := startTestServer(t)

	pattern := vapor.Pattern("users/:id")

	srv := New().(*server)

	var got vapor.Pattern
	done := make(chan struct{})

	err := srv.HandleFunc(pattern, func(r vapor.Request) vapor.Response {
		got = r.Pattern()
		close(done)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := srv.Listen(ns.ClientURL()); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()

	client, err := nats.Connect(ns.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	if err := client.Publish("users.42", nil); err != nil {
		t.Fatal(err)
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for handler")
	}

	if got != pattern {
		t.Fatalf("pattern = %q", got)
	}
}

func TestRequestQueryString(t *testing.T) {
	ns := startTestServer(t)

	srv := New().(*server)

	var query vapor.QueryString
	done := make(chan struct{})

	err := srv.HandleFunc(vapor.Pattern("query"), func(r vapor.Request) vapor.Response {
		query = r.QueryString()
		close(done)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := srv.Listen(ns.ClientURL()); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()

	client, err := nats.Connect(ns.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	msg := &nats.Msg{
		Subject: "query",
		Header:  nats.Header{},
	}

	msg.Header.Set("X-Q", "foo=bar&baz=qux")

	if err := client.PublishMsg(msg); err != nil {
		t.Fatal(err)
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for handler")
	}

	if query != "foo=bar&baz=qux" {
		t.Fatalf("query = %q", query)
	}
}

func TestRequestID(t *testing.T) {
	ns := startTestServer(t)

	srv := New().(*server)

	var id string
	done := make(chan struct{})

	err := srv.HandleFunc(vapor.Pattern("request"), func(r vapor.Request) vapor.Response {
		id = r.ID()
		close(done)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := srv.Listen(ns.ClientURL()); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()

	client, err := nats.Connect(ns.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	msg := &nats.Msg{
		Subject: "request",
		Header:  nats.Header{},
	}

	msg.Header.Set("X-ID", "abc")

	if err := client.PublishMsg(msg); err != nil {
		t.Fatal(err)
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for handler")
	}

	if id != "abc" {
		t.Fatalf("ID = %q", id)
	}
}

func listen(t *testing.T, srv vapor.Server, url string) *nats.Conn {
	t.Helper()
	if err := srv.Listen(url); err != nil {
		t.Fatal(err)
	}
	client, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

func TestShutdownBeforeListen(t *testing.T) {
	srv := New()
	if err := srv.Shutdown(); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		done <- srv.HandleFunc("a", func(vapor.Request) vapor.Response { return nil })
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("HandleFunc() hangs after Shutdown()")
	}
}

func TestHandlerPanicIsRecovered(t *testing.T) {
	ns := startTestServer(t)
	srv := New()
	if err := srv.HandleFunc("boom", func(vapor.Request) vapor.Response { panic("boom") }); err != nil {
		t.Fatal(err)
	}
	client := listen(t, srv, ns.ClientURL())
	defer srv.Shutdown()

	msg, err := client.Request("boom", nil, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := msg.Header.Get("X-Status"); got != "500" {
		t.Fatalf("status = %q", got)
	}
}

func TestShutdownWaitsForReplies(t *testing.T) {
	ns := startTestServer(t)
	srv := New()
	entered := make(chan struct{})
	var ctx context.Context
	if err := srv.HandleFunc("slow", func(r vapor.Request) vapor.Response {
		ctx = r.Context()
		close(entered)
		time.Sleep(300 * time.Millisecond)
		if err := ctx.Err(); err != nil {
			t.Errorf("context ended early: %v", err)
		}
		return vapor.NewResponse(200, vapor.WithContent([]byte("done")))
	}); err != nil {
		t.Fatal(err)
	}
	client := listen(t, srv, ns.ClientURL())

	type result struct {
		msg *nats.Msg
		err error
	}
	replies := make(chan result, 1)
	go func() {
		msg, err := client.Request("slow", nil, 5*time.Second)
		replies <- result{msg, err}
	}()
	<-entered
	if err := srv.Shutdown(); err != nil {
		t.Fatal(err)
	}
	srv.Wait()

	got := <-replies
	if got.err != nil {
		t.Fatal(got.err)
	}
	if string(got.msg.Data) != "done" {
		t.Fatalf("body = %q", got.msg.Data)
	}
	if ctx.Err() == nil {
		t.Fatal("request context was not canceled after shutdown")
	}
}

func TestShutdownContextDeadline(t *testing.T) {
	ns := startTestServer(t)
	srv := New()
	entered := make(chan struct{})
	exited := make(chan struct{})
	if err := srv.HandleFunc("stuck", func(r vapor.Request) vapor.Response {
		close(entered)
		<-r.Context().Done()
		close(exited)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	client := listen(t, srv, ns.ClientURL())
	if err := client.Publish("stuck", nil); err != nil {
		t.Fatal(err)
	}
	<-entered

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := srv.ShutdownContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ShutdownContext() = %v", err)
	}
	srv.Wait()
	select {
	case <-exited:
	case <-time.After(2 * time.Second):
		t.Fatal("handler context was not canceled")
	}

	if err := srv.Listen(ns.ClientURL()); err != nil {
		t.Fatal(err)
	}
	if err := srv.Shutdown(); err != nil {
		t.Fatal(err)
	}
}

func TestQueueGroupDeliversOnce(t *testing.T) {
	ns := startTestServer(t)
	var calls atomic.Int32
	var client *nats.Conn
	servers := make([]vapor.Server, 3)
	for i := range servers {
		servers[i] = NewWithQueue("workers")
		if err := servers[i].HandleFunc("job", func(vapor.Request) vapor.Response {
			calls.Add(1)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		client = listen(t, servers[i], ns.ClientURL())
	}

	for range 10 {
		if err := client.Publish("job", nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.Flush(); err != nil {
		t.Fatal(err)
	}
	for _, srv := range servers {
		if err := srv.Shutdown(); err != nil {
			t.Fatal(err)
		}
	}
	if got := calls.Load(); got != 10 {
		t.Fatalf("10 messages ran the handler %d times", got)
	}
}

func TestHandleFuncRejectsInexpressiblePatterns(t *testing.T) {
	for _, pattern := range []vapor.Pattern{"/", ">", "/users/{id}", "/a../b", "/a/>/b", ""} {
		if err := New().HandleFunc(pattern, func(vapor.Request) vapor.Response { return nil }); err == nil {
			t.Errorf("HandleFunc(%q) returned no error", pattern)
		}
	}
}

func reply(content string) func(vapor.Request) vapor.Response {
	return func(vapor.Request) vapor.Response {
		return vapor.NewResponse(200, vapor.WithContent([]byte(content)))
	}
}

func TestRouting(t *testing.T) {
	ns := startTestServer(t)
	srv := New()

	for pattern, content := range map[vapor.Pattern]string{
		"GET /users/:id":    "get",
		"DELETE /users/:id": "delete",
		"/users/me":         "me",
		"/static/":          "static",
		"events.>":          "events",
		"items.*":           "items",
	} {
		if err := srv.HandleFunc(pattern, reply(content)); err != nil {
			t.Fatal(err)
		}
	}
	if err := srv.HandleFunc("GET /users/:name", reply("")); err == nil {
		t.Fatal("expected conflict")
	}
	client := listen(t, srv, ns.ClientURL())
	defer srv.Shutdown()

	tests := []struct {
		subject string
		method  string
		status  string
		want    string
	}{
		{"users.42", "GET", "200", "get"},
		{"users.42", "DELETE", "200", "delete"},
		{"users.42", "PUT", "405", ""},
		{"users.me", "GET", "200", "me"},
		{"static.css.main", "", "200", "static"},
		{"events.a.b", "", "200", "events"},
		{"items.1", "", "200", "items"},
	}

	for _, tt := range tests {
		t.Run(tt.method+" "+tt.subject, func(t *testing.T) {
			msg := &nats.Msg{Subject: tt.subject, Header: nats.Header{}}
			msg.Header.Set("X-Method", tt.method)

			got, err := client.RequestMsg(msg, 2*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if status := got.Header.Get("X-Status"); status != tt.status || string(got.Data) != tt.want {
				t.Fatalf("status = %q, body = %q", status, got.Data)
			}
		})
	}
}

func TestOverlappingPatternsRunOnce(t *testing.T) {
	ns := startTestServer(t)
	srv := New()
	var mut sync.Mutex
	var calls []string

	for _, pattern := range []vapor.Pattern{"/users/:id", "/users/me", "/users/"} {
		if err := srv.HandleFunc(pattern, func(r vapor.Request) vapor.Response {
			mut.Lock()
			defer mut.Unlock()
			calls = append(calls, string(r.Pattern()))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	client := listen(t, srv, ns.ClientURL())
	if err := client.Publish("users.me", nil); err != nil {
		t.Fatal(err)
	}
	if err := client.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := srv.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(calls, []string{"/users/me"}) {
		t.Fatalf("calls = %v", calls)
	}
}

func TestMaxHandlers(t *testing.T) {
	ns := startTestServer(t)
	srv := NewWithConfig(Config{MaxHandlers: 2})
	var running, peak, total atomic.Int32

	if err := srv.HandleFunc("job", func(vapor.Request) vapor.Response {
		n := running.Add(1)
		defer running.Add(-1)
		for {
			old := peak.Load()
			if n <= old || peak.CompareAndSwap(old, n) {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
		total.Add(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	client := listen(t, srv, ns.ClientURL())
	for range 10 {
		if err := client.Publish("job", nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := srv.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if peak.Load() != 2 || total.Load() != 10 {
		t.Fatalf("peak = %d, total = %d", peak.Load(), total.Load())
	}
}

func TestReplyErrorsAreReported(t *testing.T) {
	ns := startTestServer(t)
	errs := make(chan error, 1)
	srv := New(nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
		errs <- err
	}))
	if err := srv.HandleFunc("large", func(vapor.Request) vapor.Response {
		return vapor.NewResponse(200, vapor.WithContent(make([]byte, 2<<20)))
	}); err != nil {
		t.Fatal(err)
	}
	client := listen(t, srv, ns.ClientURL())
	defer srv.Shutdown()
	if err := client.PublishRequest("large", "inbox", nil); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-errs:
		if !errors.Is(err, nats.ErrMaxPayload) {
			t.Fatalf("error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("reply error was not reported")
	}
}

func TestWaitReturnsWhenConnectionIsLost(t *testing.T) {
	ns := startTestServer(t)
	closed := make(chan struct{})
	srv := New(nats.NoReconnect(), nats.ClosedHandler(func(*nats.Conn) { close(closed) }))
	if err := srv.HandleFunc("a", reply("")); err != nil {
		t.Fatal(err)
	}
	listen(t, srv, ns.ClientURL())
	ns.Shutdown()

	done := make(chan error, 1)
	go func() { done <- srv.Wait() }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Wait() returned no error")
		}
		<-closed
	case <-time.After(5 * time.Second):
		t.Fatal("Wait() did not return")
	}
}

func TestShutdownWhileReconnecting(t *testing.T) {
	ns := startTestServer(t)
	disconnected := make(chan struct{})
	srv := New(nats.DisconnectErrHandler(func(*nats.Conn, error) { close(disconnected) }), nats.DrainTimeout(0))
	if err := srv.HandleFunc("a", reply("")); err != nil {
		t.Fatal(err)
	}
	listen(t, srv, ns.ClientURL())
	ns.Shutdown()
	<-disconnected

	if err := srv.Shutdown(); err == nil {
		t.Fatal("expected an error")
	}
	srv.Wait()
}

func TestListenErrors(t *testing.T) {
	ns := startTestServer(t)
	if err := New().Listen("nats://127.0.0.1:1"); err == nil {
		t.Fatal("expected a connection error")
	}

	srv := NewWithQueue("bad queue")
	if err := srv.HandleFunc("a", reply("")); err != nil {
		t.Fatal(err)
	}
	if err := srv.Listen(ns.ClientURL()); !errors.Is(err, nats.ErrBadQueueName) {
		t.Fatalf("Listen() = %v", err)
	}
}

func TestCheck(t *testing.T) {
	ns := startTestServer(t)
	disconnected := make(chan struct{})
	srv := New(nats.DisconnectErrHandler(func(*nats.Conn, error) { close(disconnected) }))
	check := srv.(vapor.Checker).Check

	if err := check(context.Background()); err == nil {
		t.Fatal("expected an error before Listen()")
	}
	listen(t, srv, ns.ClientURL())
	defer srv.Shutdown()
	if err := check(context.Background()); err != nil {
		t.Fatal(err)
	}
	ns.Shutdown()
	<-disconnected
	if err := check(context.Background()); err == nil {
		t.Fatal("expected an error after losing the connection")
	}
}

func TestListenBeforeNATSIsAvailable(t *testing.T) {
	first := startTestServer(t)
	port := first.Addr().(*net.TCPAddr).Port
	url := first.ClientURL()
	first.Shutdown()
	first.WaitForShutdown()

	srv := New(nats.RetryOnFailedConnect(true), nats.MaxReconnects(-1), nats.ReconnectWait(50*time.Millisecond))
	if err := srv.HandleFunc("hello", reply("hello")); err != nil {
		t.Fatal(err)
	}
	if err := srv.Listen(url); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()
	if err := srv.(vapor.Checker).Check(context.Background()); err == nil {
		t.Fatal("expected an error while NATS is unavailable")
	}

	ns, err := natsserver.NewServer(&natsserver.Options{Host: "127.0.0.1", Port: port, NoLog: true, NoSigs: true})
	if err != nil {
		t.Fatal(err)
	}
	go ns.Start()
	t.Cleanup(ns.Shutdown)
	if !ns.ReadyForConnections(5 * time.Second) {
		t.Fatal("NATS server did not become ready")
	}

	client, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for range 100 {
		if msg, err := client.Request("hello", nil, time.Second); err == nil {
			if string(msg.Data) != "hello" {
				t.Fatalf("body = %q", msg.Data)
			}
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("server did not connect")
}
