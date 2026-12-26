package http

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vedadiyan/vapor"
)

func TestServerHandleFunc(t *testing.T) {
	srv := New()

	err := srv.HandleFunc(vapor.Pattern("GET /users/:id"), func(r vapor.Request) vapor.Response {
		if r.Method() != "GET" {
			t.Errorf("method = %q", r.Method())
		}

		if r.Params()["id"] != "42" {
			t.Errorf("id = %q", r.Params()["id"])
		}

		if r.QueryString() != "foo=bar" {
			t.Errorf("query = %q", r.QueryString())
		}

		return vapor.NewResponse(
			http.StatusOK,
			vapor.WithHeaders(vapor.KeyValue{
				"Content-Type": {"text/plain"},
			}),
			vapor.WithContent([]byte("hello")),
		)
	})
	if err != nil {
		t.Fatal(err)
	}

	s := srv.(*server)

	req := httptest.NewRequest(
		http.MethodGet,
		"/users/42?foo=bar",
		nil,
	)

	rec := httptest.NewRecorder()

	s.mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}

	body, err := io.ReadAll(rec.Body)
	if err != nil {
		t.Fatal(err)
	}

	if string(body) != "hello" {
		t.Fatalf("body = %q", body)
	}

	if rec.Header().Get("Content-Type") != "text/plain" {
		t.Fatalf("content-type = %q", rec.Header().Get("Content-Type"))
	}
}

func TestServerListenAndShutdown(t *testing.T) {
	srv := New()

	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}

	s := srv.(*server)

	s.mut.Lock()
	if s.server == nil {
		s.mut.Unlock()
		t.Fatal("server should not be nil")
	}
	s.mut.Unlock()

	if err := srv.Shutdown(); err != nil {
		t.Fatal(err)
	}

	srv.Wait()

	s.mut.Lock()
	defer s.mut.Unlock()

	if s.server != nil {
		t.Fatal("server should be nil after shutdown")
	}
}

func TestServerAlreadyRunning(t *testing.T) {
	srv := New()

	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()

	if err := srv.Listen("127.0.0.1:0"); err == nil {
		t.Fatal("expected already-running error")
	}
}

func TestServerOptions(t *testing.T) {
	logger := log.New(io.Discard, "", 0)

	srv := New(
		WithReadTimeout(time.Second),
		WithReadHeaderTimeout(2*time.Second),
		WithWriteTimeout(3*time.Second),
		WithIdleTimeout(4*time.Second),
		WithMaxHeaderBytes(8192),
		WithErrorLog(logger),
		WithBaseContext(func(net.Listener) context.Context {
			return context.Background()
		}),
		WithConnContext(func(ctx context.Context, _ net.Conn) context.Context {
			return ctx
		}),
		WithConnState(func(net.Conn, http.ConnState) {}),
	)

	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()

	s := srv.(*server)

	s.mut.Lock()
	h := s.server
	s.mut.Unlock()

	if h == nil {
		t.Fatal("server should not be nil")
	}

	if h.ReadTimeout != time.Second {
		t.Errorf("ReadTimeout = %v", h.ReadTimeout)
	}

	if h.ReadHeaderTimeout != 2*time.Second {
		t.Errorf("ReadHeaderTimeout = %v", h.ReadHeaderTimeout)
	}

	if h.WriteTimeout != 3*time.Second {
		t.Errorf("WriteTimeout = %v", h.WriteTimeout)
	}

	if h.IdleTimeout != 4*time.Second {
		t.Errorf("IdleTimeout = %v", h.IdleTimeout)
	}

	if h.MaxHeaderBytes != 8192 {
		t.Errorf("MaxHeaderBytes = %d", h.MaxHeaderBytes)
	}

	if h.ErrorLog != logger {
		t.Error("ErrorLog not applied")
	}

	if h.BaseContext == nil {
		t.Error("BaseContext not applied")
	}

	if h.ConnContext == nil {
		t.Error("ConnContext not applied")
	}

	if h.ConnState == nil {
		t.Error("ConnState not applied")
	}
}

func TestRequestHeaders(t *testing.T) {
	srv := New()

	var got vapor.Request

	err := srv.HandleFunc(vapor.Pattern("GET /"), func(r vapor.Request) vapor.Response {
		got = r
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	s := srv.(*server)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-ID", "abc")

	rec := httptest.NewRecorder()

	s.mux.ServeHTTP(rec, req)

	if got == nil {
		t.Fatal("request was not received")
	}

	if got.ID() != "abc" {
		t.Errorf("ID = %q", got.ID())
	}

	if got.Method() != "GET" {
		t.Errorf("Method = %q", got.Method())
	}

	if got.Headers().Get("X-ID") != "abc" {
		t.Errorf("X-ID = %q", got.Headers().Get("X-ID"))
	}
}

func TestPublishOnly(t *testing.T) {
	srv := New()

	err := srv.HandleFunc(vapor.Pattern("POST /"), func(r vapor.Request) vapor.Response {
		if r.Type() != vapor.TypePublishOnly {
			t.Errorf("type = %v", r.Type())
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	s := srv.(*server)

	req := httptest.NewRequest(http.MethodPost, "/", nil)
	req.Header.Set("X-PublishOnly", "true")

	rec := httptest.NewRecorder()

	s.mux.ServeHTTP(rec, req)
}

func TestRequestRequiresReply(t *testing.T) {
	srv := New()

	err := srv.HandleFunc(vapor.Pattern("POST /"), func(r vapor.Request) vapor.Response {
		if r.Type() != vapor.TypeRequiresReply {
			t.Errorf("type = %v", r.Type())
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	s := srv.(*server)

	req := httptest.NewRequest(http.MethodPost, "/", nil)
	rec := httptest.NewRecorder()

	s.mux.ServeHTTP(rec, req)
}

func TestRequestContent(t *testing.T) {
	srv := New()

	var body string

	err := srv.HandleFunc(vapor.Pattern("POST /"), func(r vapor.Request) vapor.Response {
		data, err := io.ReadAll(r.Content())
		if err != nil {
			t.Errorf("read body: %v", err)
		}

		body = string(data)

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	s := srv.(*server)

	req := httptest.NewRequest(
		http.MethodPost,
		"/",
		strings.NewReader("hello"),
	)

	rec := httptest.NewRecorder()

	s.mux.ServeHTTP(rec, req)

	if body != "hello" {
		t.Fatalf("body = %q", body)
	}
}

func TestRequestContext(t *testing.T) {
	srv := New()

	var got context.Context

	err := srv.HandleFunc(vapor.Pattern("GET /"), func(r vapor.Request) vapor.Response {
		got = r.Context()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	s := srv.(*server)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	s.mux.ServeHTTP(rec, req)

	if got == nil {
		t.Fatal("context should not be nil")
	}
}

func TestRequestSubject(t *testing.T) {
	srv := New()

	var subject string

	err := srv.HandleFunc(vapor.Pattern("GET /hello"), func(r vapor.Request) vapor.Response {
		subject = r.Subject()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	s := srv.(*server)

	req := httptest.NewRequest(http.MethodGet, "/hello", nil)
	rec := httptest.NewRecorder()

	s.mux.ServeHTTP(rec, req)

	if subject != "/hello" {
		t.Fatalf("subject = %q", subject)
	}
}

func TestRequestPattern(t *testing.T) {
	pattern := vapor.Pattern("GET /users/:id")

	srv := New()

	var got vapor.Pattern

	err := srv.HandleFunc(pattern, func(r vapor.Request) vapor.Response {
		got = r.Pattern()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	s := srv.(*server)

	req := httptest.NewRequest(
		http.MethodGet,
		"/users/42",
		nil,
	)

	rec := httptest.NewRecorder()

	s.mux.ServeHTTP(rec, req)

	if got != pattern {
		t.Fatalf("pattern = %q", got)
	}
}

func TestRequestQueryString(t *testing.T) {
	srv := New()

	var query vapor.QueryString

	err := srv.HandleFunc(vapor.Pattern("GET /"), func(r vapor.Request) vapor.Response {
		query = r.QueryString()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	s := srv.(*server)

	req := httptest.NewRequest(
		http.MethodGet,
		"/?foo=bar&baz=qux",
		nil,
	)

	rec := httptest.NewRecorder()

	s.mux.ServeHTTP(rec, req)

	if query != "foo=bar&baz=qux" {
		t.Fatalf("query = %q", query)
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func TestHandleFuncReturnsRegistrationErrors(t *testing.T) {
	srv := New()
	handler := func(vapor.Request) vapor.Response { return nil }

	if err := srv.HandleFunc("/users/:id", handler); err != nil {
		t.Fatal(err)
	}
	for _, pattern := range []vapor.Pattern{"/users/:id", "users/:name", "/a/{", "/a/*"} {
		if err := srv.HandleFunc(pattern, handler); err == nil {
			t.Errorf("HandleFunc(%q) returned no error", pattern)
		}
	}
}

func TestWaitBlocksUntilHandlersFinish(t *testing.T) {
	srv := New()
	entered := make(chan struct{})
	var finished atomic.Bool

	if err := srv.HandleFunc("/slow", func(vapor.Request) vapor.Response {
		close(entered)
		time.Sleep(200 * time.Millisecond)
		finished.Store(true)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	addr := freeAddr(t)
	if err := srv.Listen(addr); err != nil {
		t.Fatal(err)
	}

	go func() {
		if res, err := http.Get("http://" + addr + "/slow"); err == nil {
			res.Body.Close()
		}
	}()
	<-entered
	go srv.Shutdown()
	srv.Wait()

	if !finished.Load() {
		t.Fatal("Wait() returned while a handler was running")
	}
}

func TestShutdownContextDeadline(t *testing.T) {
	srv := New()
	entered := make(chan struct{})
	release := make(chan struct{})
	defer close(release)

	if err := srv.HandleFunc("/stuck", func(vapor.Request) vapor.Response {
		close(entered)
		<-release
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	addr := freeAddr(t)
	if err := srv.Listen(addr); err != nil {
		t.Fatal(err)
	}
	go func() {
		if res, err := http.Get("http://" + addr + "/stuck"); err == nil {
			res.Body.Close()
		}
	}()
	<-entered

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := srv.ShutdownContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ShutdownContext() = %v", err)
	}
	srv.Wait()
}

func TestPublishOnlyRepliesImmediately(t *testing.T) {
	logger := log.New(io.Discard, "", 0)
	srv := New(WithErrorLog(logger))
	release := make(chan struct{})
	var got atomic.Value

	if err := srv.HandleFunc("/events/:id", func(r vapor.Request) vapor.Response {
		<-release
		body, _ := io.ReadAll(r.Content())
		if err := r.Context().Err(); err != nil {
			t.Errorf("context = %v", err)
		}
		got.Store(r.Params()["id"] + ":" + string(body))
		panic("must be recovered")
	}); err != nil {
		t.Fatal(err)
	}
	addr := freeAddr(t)
	if err := srv.Listen(addr); err != nil {
		t.Fatal(err)
	}

	req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/events/42", strings.NewReader("hello"))
	req.Header.Set("X-PublishOnly", "true")
	client := &http.Client{Timeout: 5 * time.Second}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d", res.StatusCode)
	}

	close(release)
	if err := srv.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if got.Load() != "42:hello" {
		t.Fatalf("handler saw %v", got.Load())
	}
}

func TestMaxBodyBytes(t *testing.T) {
	srv := New(WithMaxBodyBytes(4))
	if err := srv.HandleFunc("/", func(r vapor.Request) vapor.Response {
		if _, err := io.ReadAll(r.Content()); err != nil {
			return vapor.NewResponse(http.StatusRequestEntityTooLarge)
		}
		return vapor.NewResponse(200)
	}); err != nil {
		t.Fatal(err)
	}
	addr := freeAddr(t)
	if err := srv.Listen(addr); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()

	tests := []struct {
		body        string
		publishOnly string
		want        int
	}{
		{"1234", "", 200},
		{"12345", "", 413},
		{"1234", "true", 202},
		{"12345", "true", 413},
	}
	for _, tt := range tests {
		req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/", strings.NewReader(tt.body))
		req.Header.Set("X-PublishOnly", tt.publishOnly)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != tt.want {
			t.Errorf("body %q, publish only %q: status = %d, want %d", tt.body, tt.publishOnly, res.StatusCode, tt.want)
		}
	}
}

func TestHandlerFailures(t *testing.T) {
	buffer := &bytes.Buffer{}
	srv := New()
	log.SetOutput(buffer)
	defer log.SetOutput(os.Stderr)

	for pattern, fn := range map[vapor.Pattern]func(vapor.Request) vapor.Response{
		"/panic":  func(vapor.Request) vapor.Response { panic("boom") },
		"/status": func(vapor.Request) vapor.Response { return vapor.NewResponse(0) },
	} {
		if err := srv.HandleFunc(pattern, fn); err != nil {
			t.Fatal(err)
		}
		rec := httptest.NewRecorder()
		srv.(*server).mux.ServeHTTP(rec, httptest.NewRequest("GET", string(pattern), nil))
		if rec.Code != 500 {
			t.Errorf("%s: status = %d", pattern, rec.Code)
		}
	}
	if got := buffer.String(); !strings.Contains(got, "boom") || !strings.Contains(got, "invalid status 0") {
		t.Fatalf("log = %q", got)
	}
}

func TestListenErrors(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if err := New().Listen(ln.Addr().String()); err == nil {
		t.Fatal("expected address error")
	}
}

func TestTLSNegotiatesHTTP2(t *testing.T) {
	ts := httptest.NewTLSServer(nil)
	certs := ts.TLS.Certificates
	ts.Close()

	srv := New(WithTLSConfig(&tls.Config{Certificates: certs}))
	addr := freeAddr(t)
	if err := srv.Listen(addr); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()

	conn, err := tls.Dial("tcp", addr, &tls.Config{InsecureSkipVerify: true, NextProtos: []string{"h2", "http/1.1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if got := conn.ConnectionState().NegotiatedProtocol; got != "h2" {
		t.Fatalf("protocol = %q", got)
	}

	if err := New(WithTLSConfig(&tls.Config{})).Listen("127.0.0.1:0"); err == nil {
		t.Fatal("expected an error for a TLS config without a certificate")
	}
}

func TestDefaultTimeouts(t *testing.T) {
	srv := New()
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()
	if got := srv.(*server).server; got.ReadHeaderTimeout != 10*time.Second || got.IdleTimeout != 2*time.Minute {
		t.Fatalf("ReadHeaderTimeout = %v, IdleTimeout = %v", got.ReadHeaderTimeout, got.IdleTimeout)
	}
}

func TestWaitReportsServeErrors(t *testing.T) {
	srv := New(WithErrorLog(log.New(io.Discard, "", 0)), WithTLSConfig(&tls.Config{
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { return nil, nil },
	}), func(s *http.Server) {
		s.BaseContext = func(ln net.Listener) context.Context {
			ln.Close()
			return context.Background()
		}
	})
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	if err := srv.Wait(); err == nil {
		t.Fatal("Wait() returned no error")
	}
	if err := srv.Shutdown(); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
}
