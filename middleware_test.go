package vapor

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"
)

type (
	fakeServer struct {
		Server
		handler Handler
	}

	fakeRequest struct {
		Request
		id      string
		content string
	}
)

func (srv *fakeServer) HandleFunc(_ Pattern, fn func(Request) Response) error {
	srv.handler = fn
	return nil
}

func (r fakeRequest) Context() context.Context { return context.Background() }
func (r fakeRequest) ID() string               { return r.id }
func (r fakeRequest) Method() string           { return "GET" }
func (r fakeRequest) Subject() string          { return "/test" }
func (r fakeRequest) Pattern() Pattern         { return "/test" }
func (r fakeRequest) Content() io.ReadCloser {
	return io.NopCloser(strings.NewReader(r.content))
}

func TestUseRunsMiddlewaresInOrder(t *testing.T) {
	var calls []string
	middleware := func(name string) Middleware {
		return func(next Handler) Handler {
			return func(r Request) Response {
				calls = append(calls, name)
				return next(r)
			}
		}
	}

	fake := &fakeServer{}
	srv := Use(fake, middleware("first"), middleware("second"))
	if err := srv.HandleFunc("/", func(Request) Response {
		calls = append(calls, "handler")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	fake.handler(fakeRequest{})

	if want := []string{"first", "second", "handler"}; !slices.Equal(calls, want) {
		t.Fatalf("calls = %v, want %v", calls, want)
	}
}

func TestTimeout(t *testing.T) {
	Timeout(time.Minute)(func(r Request) Response {
		if _, ok := r.Context().Deadline(); !ok {
			t.Error("context has no deadline")
		}
		return nil
	})(fakeRequest{})
}

func TestLimit(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan Response)
	fn := Limit(1)(func(Request) Response {
		entered <- struct{}{}
		<-release
		return NewResponse(200)
	})

	go func() { done <- fn(fakeRequest{}) }()
	<-entered
	if got := fn(fakeRequest{}).Status(); got != 503 {
		t.Fatalf("status = %d, want 503", got)
	}
	close(release)
	if got := (<-done).Status(); got != 200 {
		t.Fatalf("status = %d, want 200", got)
	}
}

func TestRequestID(t *testing.T) {
	shared := NewResponse(200, WithContent([]byte("hello")))
	fn := RequestID()(func(r Request) Response {
		if r.ID() == "" {
			t.Error("ID is empty")
		}
		return shared
	})

	if got := fn(fakeRequest{id: "abc"}); got.Headers().Get("X-ID") != "abc" || string(got.Content()) != "hello" {
		t.Fatalf("headers = %v, content = %q", got.Headers(), got.Content())
	}
	if first, second := fn(fakeRequest{}), fn(fakeRequest{}); first.Headers().Get("X-ID") == second.Headers().Get("X-ID") {
		t.Fatal("generated IDs are not unique")
	}
	if len(shared.Headers()) != 0 {
		t.Fatal("handler response was modified")
	}

	empty := RequestID()(func(Request) Response { return response{status: 200} })(fakeRequest{})
	if empty.Headers().Get("X-ID") == "" {
		t.Fatal("X-ID is missing")
	}
	if got := RequestID()(func(Request) Response { return nil })(fakeRequest{}); got != nil {
		t.Fatalf("response = %v, want nil", got)
	}
}

func TestLogger(t *testing.T) {
	buffer := &bytes.Buffer{}
	logger := Logger(slog.New(slog.NewJSONHandler(buffer, nil)))

	logger(func(Request) Response { return NewResponse(404) })(fakeRequest{id: "abc"})
	logger(func(Request) Response { return nil })(fakeRequest{})
	func() {
		defer func() { _ = recover() }()
		logger(func(Request) Response { panic("boom") })(fakeRequest{})
	}()

	got := buffer.String()
	for _, want := range []string{
		`"level":"INFO","msg":"request handled","id":"abc","method":"GET","subject":"/test","pattern":"/test","status":404`,
		`"status":202`,
		`"level":"ERROR"`,
		`"status":500`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("log = %q, want %q", got, want)
		}
	}
}

func TestJSON(t *testing.T) {
	type user struct {
		Name string `json:"name"`
	}

	res := NewJSONResponse(201, user{Name: "vapor"})
	if res.Status() != 201 || string(res.Content()) != `{"name":"vapor"}` || res.Headers().Get("Content-Type") != "application/json" {
		t.Fatalf("response = %v", res)
	}
	custom := NewJSONResponse(200, 1, WithHeaders(KeyValue{"Content-Type": {"application/problem+json"}}))
	if got := custom.Headers().Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("content-type = %q", got)
	}
	shared := KeyValue{"x-test": {"one"}}
	if got := NewJSONResponse(200, 1, WithHeaders(shared)).Headers(); len(got) != 2 || len(shared) != 1 {
		t.Fatalf("headers = %v, shared = %v", got, shared)
	}
	if got := NewJSONResponse(200, make(chan int)).Status(); got != 500 {
		t.Fatalf("status = %d, want 500", got)
	}

	var out user
	if err := ReadJSON(fakeRequest{content: `{"name":"vapor"}`}, &out); err != nil || out.Name != "vapor" {
		t.Fatalf("out = %v, err = %v", out, err)
	}
	if err := ReadJSON(fakeRequest{content: "{"}, &out); err == nil {
		t.Fatal("expected an error")
	}
}

func TestQueryString(t *testing.T) {
	q := QueryString("a=1&a=2&b=x%20y")
	if q.Get("a") != "1" || q.Get("b") != "x y" || q.Get("c") != "" || len(q.Values()["a"]) != 2 {
		t.Fatalf("values = %v", q.Values())
	}
}
