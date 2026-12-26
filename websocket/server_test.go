package websocket

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/vedadiyan/vapor"
)

func listen(t *testing.T, srv vapor.Server) string {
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
	return addr
}

func dial(t *testing.T, url string, header http.Header) *websocket.Conn {
	t.Helper()
	conn, _, err := websocket.DefaultDialer.Dial(url, header)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return conn
}

func send(t *testing.T, conn *websocket.Conn, message Request) {
	t.Helper()
	data, err := json.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
		t.Fatal(err)
	}
}

func receive(t *testing.T, conn *websocket.Conn) Response {
	t.Helper()
	_, data, err := conn.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	out := Response{}
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestRequestReply(t *testing.T) {
	srv := New(WithPath("/ws"))
	if err := srv.HandleFunc("POST /users/:id", func(r vapor.Request) vapor.Response {
		content, _ := io.ReadAll(r.Content())
		if r.ID() != "1" || r.Method() != "POST" || r.Subject() != "/users/42" || r.QueryString() != "a=1" {
			t.Errorf("id = %q, method = %q, subject = %q, query = %q", r.ID(), r.Method(), r.Subject(), r.QueryString())
		}
		if r.Pattern() != "POST /users/:id" || r.Type() != vapor.TypeRequiresReply {
			t.Errorf("pattern = %q, type = %v", r.Pattern(), r.Type())
		}
		if r.Headers().Get("Authorization") != "secret" || r.Headers().Get("X-Test") != "message" {
			t.Errorf("headers = %v", r.Headers())
		}
		return vapor.NewResponse(
			201,
			vapor.WithContent([]byte(r.Params()["id"]+":"+string(content))),
			vapor.WithHeaders(vapor.KeyValue{"x-test": {"one"}}),
		)
	}); err != nil {
		t.Fatal(err)
	}
	addr := listen(t, srv)

	defer srv.Shutdown()
	conn := dial(t, "ws://"+addr+"/ws", http.Header{
		"Authorization": {"secret"},
		"X-Test":        {"handshake"},
	})
	defer conn.Close()
	send(t, conn, Request{
		ID:      "1",
		Subject: "/users/42",
		Method:  "POST",
		Query:   "a=1",
		Headers: map[string][]string{"X-Test": {"message"}},
		Content: []byte("hello"),
	})
	got := receive(t, conn)
	if got.ID != "1" || got.Status != 201 || string(got.Content) != "42:hello" || got.Headers["x-test"][0] != "one" {
		t.Fatalf("response = %+v", got)
	}

	res, err := http.Get("http://" + addr + "/other")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 404 {
		t.Fatalf("status = %d", res.StatusCode)
	}
	res, err = http.Get("http://" + addr + "/ws")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d", res.StatusCode)
	}
}

func TestErrorResponses(t *testing.T) {
	srv := New(WithErrorLog(log.New(io.Discard, "", 0)))
	for pattern, fn := range map[vapor.Pattern]func(vapor.Request) vapor.Response{
		"/panic":   func(vapor.Request) vapor.Response { panic("boom") },
		"/nil":     func(vapor.Request) vapor.Response { return nil },
		"GET /get": func(vapor.Request) vapor.Response { return nil },
	} {
		if err := srv.HandleFunc(pattern, fn); err != nil {
			t.Fatal(err)
		}
	}
	defer srv.Shutdown()
	conn := dial(t, "ws://"+listen(t, srv), nil)
	defer conn.Close()

	for subject, want := range map[string]int{"/panic": 500, "/nil": 202, "/get": 405, "/unknown": 404} {
		send(t, conn, Request{ID: subject, Subject: subject})
		if got := receive(t, conn); got.Status != want || got.ID != subject {
			t.Errorf("%s: response = %+v, want %d", subject, got, want)
		}
	}
	if err := conn.WriteMessage(websocket.TextMessage, []byte("{")); err != nil {
		t.Fatal(err)
	}
	if got := receive(t, conn); got.Status != 400 {
		t.Errorf("response = %+v, want 400", got)
	}
}

func TestPublishOnly(t *testing.T) {
	srv := New()
	entered := make(chan struct{})
	release := make(chan struct{})
	var finished atomic.Bool
	if err := srv.HandleFunc("/events", func(r vapor.Request) vapor.Response {
		close(entered)
		<-release
		if r.Type() != vapor.TypePublishOnly || r.Context().Err() != nil {
			t.Errorf("type = %v, context = %v", r.Type(), r.Context().Err())
		}
		finished.Store(true)
		return vapor.NewResponse(200)
	}); err != nil {
		t.Fatal(err)
	}
	conn := dial(t, "ws://"+listen(t, srv), nil)
	send(t, conn, Request{Subject: "/events", PublishOnly: true})
	<-entered
	send(t, conn, Request{Subject: "/unknown", ID: "next"})
	if got := receive(t, conn); got.ID != "next" {
		t.Fatalf("response = %+v", got)
	}
	conn.Close()

	close(release)
	if err := srv.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if !finished.Load() {
		t.Fatal("Shutdown() did not wait for the handler")
	}
}

func TestShutdownWaitsForReplies(t *testing.T) {
	srv := New(WithMaxHandlers(2))
	entered := make(chan struct{})
	release := make(chan struct{})
	if err := srv.HandleFunc("/slow", func(vapor.Request) vapor.Response {
		close(entered)
		<-release
		return vapor.NewResponse(200)
	}); err != nil {
		t.Fatal(err)
	}
	conn := dial(t, "ws://"+listen(t, srv), nil)
	send(t, conn, Request{ID: "1", Subject: "/slow"})
	<-entered

	ses := srv.(*server).session
	done := make(chan error, 1)
	go func() { done <- srv.Shutdown() }()
	for {
		ses.mut.Lock()
		closing := ses.closing
		ses.mut.Unlock()
		if closing {
			break
		}
		time.Sleep(time.Millisecond)
	}

	send(t, conn, Request{ID: "2", Subject: "/slow"})
	if got := receive(t, conn); got.ID != "2" || got.Status != 503 {
		t.Fatalf("response = %+v", got)
	}
	close(release)
	if got := receive(t, conn); got.ID != "1" || got.Status != 200 {
		t.Fatalf("response = %+v", got)
	}
	if _, _, err := conn.ReadMessage(); !websocket.IsCloseError(err, websocket.CloseGoingAway) {
		t.Fatalf("error = %v", err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	srv.Wait()
}

func TestShutdownContextDeadline(t *testing.T) {
	srv := New()
	entered := make(chan struct{})
	exited := make(chan struct{})
	if err := srv.HandleFunc("/stuck", func(r vapor.Request) vapor.Response {
		close(entered)
		<-r.Context().Done()
		close(exited)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	conn := dial(t, "ws://"+listen(t, srv), nil)
	send(t, conn, Request{Subject: "/stuck"})
	<-entered

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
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
}

func TestMaxHandlers(t *testing.T) {
	srv := New(WithMaxHandlers(1))
	var running, peak atomic.Int32
	if err := srv.HandleFunc("/job", func(vapor.Request) vapor.Response {
		if n := running.Add(1); n > peak.Load() {
			peak.Store(n)
		}
		defer running.Add(-1)
		time.Sleep(5 * time.Millisecond)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()
	conn := dial(t, "ws://"+listen(t, srv), nil)
	defer conn.Close()
	for range 5 {
		send(t, conn, Request{Subject: "/job"})
	}
	for range 5 {
		receive(t, conn)
	}
	if peak.Load() != 1 {
		t.Fatalf("peak = %d", peak.Load())
	}
}

func TestReadLimit(t *testing.T) {
	srv := New(WithReadLimit(64), WithWriteTimeout(time.Second))
	defer srv.Shutdown()
	conn := dial(t, "ws://"+listen(t, srv), nil)
	defer conn.Close()
	send(t, conn, Request{Subject: "/", Content: bytes.Repeat([]byte("a"), 128)})
	if _, _, err := conn.ReadMessage(); !websocket.IsCloseError(err, websocket.CloseMessageTooBig) {
		t.Fatalf("error = %v", err)
	}
}

func TestOrigins(t *testing.T) {
	strict := listen(t, New())
	open := listen(t, New(WithOriginPatterns("app.example.com", "https://*.example.org")))

	tests := []struct {
		addr   string
		origin string
		ok     bool
	}{
		{strict, "", true},
		{strict, "http://" + strict, true},
		{strict, "https://app.example.com", false},
		{open, "", true},
		{open, "http://" + open, true},
		{open, "https://App.example.com", true},
		{open, "https://a.example.org", true},
		{open, "http://a.example.org", false},
		{open, "https://evil.example", false},
		{open, "https://app.example.com.evil.example", false},
		{open, "://", false},
	}
	for _, tt := range tests {
		header := http.Header{}
		if tt.origin != "" {
			header.Set("Origin", tt.origin)
		}
		conn, _, err := websocket.DefaultDialer.Dial("ws://"+tt.addr, header)
		if (err == nil) != tt.ok {
			t.Errorf("%q: error = %v, want ok = %v", tt.origin, err, tt.ok)
		}
		if conn != nil {
			conn.Close()
		}
	}
}

func TestConcurrentReplies(t *testing.T) {
	srv := New()
	if err := srv.HandleFunc("/echo", func(r vapor.Request) vapor.Response {
		return vapor.NewResponse(200, vapor.WithContent(bytes.Repeat([]byte(r.ID()), 1000)))
	}); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()
	conn := dial(t, "ws://"+listen(t, srv), nil)
	defer conn.Close()

	for i := range 100 {
		send(t, conn, Request{ID: strconv.Itoa(i), Subject: "/echo"})
	}
	seen := make(map[string]bool)
	for range 100 {
		got := receive(t, conn)
		if !bytes.Equal(got.Content, bytes.Repeat([]byte(got.ID), 1000)) {
			t.Fatalf("response %s is corrupt", got.ID)
		}
		seen[got.ID] = true
	}
	if len(seen) != 100 {
		t.Fatalf("received %d distinct replies", len(seen))
	}
}

func TestStalledClientIsDisconnected(t *testing.T) {
	buffer := &bytes.Buffer{}
	srv := New(WithWriteTimeout(100*time.Millisecond), WithErrorLog(log.New(buffer, "", 0)))
	canceled := make(chan struct{})
	if err := srv.HandleFunc("/watch", func(r vapor.Request) vapor.Response {
		<-r.Context().Done()
		close(canceled)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := srv.HandleFunc("/large", func(vapor.Request) vapor.Response {
		return vapor.NewResponse(200, vapor.WithContent(make([]byte, 32<<20)))
	}); err != nil {
		t.Fatal(err)
	}
	conn := dial(t, "ws://"+listen(t, srv), nil)
	send(t, conn, Request{Subject: "/watch"})
	send(t, conn, Request{Subject: "/large"})

	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("stalled client was not disconnected")
	}
	if err := srv.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(buffer.Bytes(), []byte("cannot respond to /large")) {
		t.Fatalf("log = %q", buffer.String())
	}
}

func TestShutdownWithUnresponsiveClient(t *testing.T) {
	srv := New()
	dial(t, "ws://"+listen(t, srv), nil)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := srv.ShutdownContext(ctx); err != nil {
		t.Fatal(err)
	}
	srv.Wait()
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("shutdown took %v", elapsed)
	}
}

func TestTLS(t *testing.T) {
	ts := httptest.NewTLSServer(nil)
	certs := ts.TLS.Certificates
	ts.Close()

	srv := New(WithTLSConfig(&tls.Config{Certificates: certs}))
	if err := srv.HandleFunc("/a", func(vapor.Request) vapor.Response { return nil }); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()
	dialer := websocket.Dialer{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}
	conn, _, err := dialer.Dial("wss://"+listen(t, srv), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	send(t, conn, Request{Subject: "/a"})
	if got := receive(t, conn); got.Status != 202 {
		t.Fatalf("response = %+v", got)
	}
}

func TestLifecycle(t *testing.T) {
	srv := New()
	if err := srv.Shutdown(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		addr := listen(t, srv)
		if err := srv.Listen("127.0.0.1:0"); err == nil {
			t.Fatal("expected already-running error")
		}
		if err := New().Listen(addr); err == nil {
			t.Fatal("expected address error")
		}
		if err := srv.Shutdown(); err != nil {
			t.Fatal(err)
		}
		srv.Wait()
	}
}

func TestPingKeepsConnectionOpen(t *testing.T) {
	srv := New(WithPingInterval(50 * time.Millisecond))
	if err := srv.HandleFunc("/a", func(vapor.Request) vapor.Response { return nil }); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()
	conn := dial(t, "ws://"+listen(t, srv), nil)
	defer conn.Close()

	time.AfterFunc(500*time.Millisecond, func() {
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"id":"1","subject":"/a"}`))
	})
	if got := receive(t, conn); got.Status != 202 {
		t.Fatalf("response = %+v", got)
	}
}

func TestDeadClientIsDisconnected(t *testing.T) {
	srv := New(WithPingInterval(50 * time.Millisecond))
	canceled := make(chan struct{})
	if err := srv.HandleFunc("/watch", func(r vapor.Request) vapor.Response {
		<-r.Context().Done()
		close(canceled)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()
	conn := dial(t, "ws://"+listen(t, srv), nil)
	send(t, conn, Request{Subject: "/watch"})

	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("dead client was not disconnected")
	}
}

func TestBusyConnectionStaysOpen(t *testing.T) {
	srv := New(WithPingInterval(50*time.Millisecond), WithMaxHandlers(1))
	if err := srv.HandleFunc("/slow", func(vapor.Request) vapor.Response {
		time.Sleep(300 * time.Millisecond)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()
	conn := dial(t, "ws://"+listen(t, srv), nil)
	defer conn.Close()
	for range 3 {
		send(t, conn, Request{Subject: "/slow"})
	}
	for range 3 {
		if got := receive(t, conn); got.Status != 202 {
			t.Fatalf("response = %+v", got)
		}
	}
}
