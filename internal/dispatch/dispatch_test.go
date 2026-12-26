package dispatch

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/vedadiyan/vapor"
)

type fakeRequest struct {
	vapor.Request
}

func (fakeRequest) Subject() string { return "/test" }

func TestCall(t *testing.T) {
	logged := false
	logf := func(string, ...any) { logged = true }

	if got := Call(func(vapor.Request) vapor.Response { return vapor.NewResponse(200) }, fakeRequest{}, logf); got.Status() != 200 || logged {
		t.Fatalf("status = %d, logged = %v", got.Status(), logged)
	}
	if got := Call(func(vapor.Request) vapor.Response { panic("boom") }, fakeRequest{}, logf); got.Status() != 500 || !logged {
		t.Fatalf("status = %d, logged = %v", got.Status(), logged)
	}
}

func TestWait(t *testing.T) {
	wg := &sync.WaitGroup{}
	if err := Wait(context.Background(), wg); err != nil {
		t.Fatal(err)
	}

	wg.Add(1)
	defer wg.Done()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := Wait(ctx, wg); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Wait() = %v", err)
	}
}

func TestDetach(t *testing.T) {
	parent, cancelParent := context.WithCancel(context.Background())
	lifetime, cancelLifetime := context.WithCancel(context.Background())
	ctx, cancel := Detach(parent, lifetime)
	defer cancel()

	cancelParent()
	if ctx.Err() != nil {
		t.Fatal("context followed its parent")
	}
	cancelLifetime()
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("context did not follow its lifetime")
	}
}

func TestRouter(t *testing.T) {
	r := &Router{}
	for _, pattern := range []vapor.Pattern{
		"/users/:id",
		"/users/me",
		"POST /users/me",
		"/users/:id/orders/:order",
		"/users/me/orders/latest",
		"/static/",
		"GET /books/:id",
		"POST /books/:id",
	} {
		if err := r.Handle(pattern, nil); err != nil {
			t.Fatal(err)
		}
	}
	for _, pattern := range []vapor.Pattern{"", "/users/:name", "/static/"} {
		if err := r.Handle(pattern, nil); err == nil {
			t.Errorf("Handle(%q) returned no error", pattern)
		}
	}

	tests := []struct {
		method  string
		subject string
		status  int
		pattern vapor.Pattern
		params  vapor.ParamStore
	}{
		{"GET", "/users/42", 200, "/users/:id", vapor.ParamStore{"id": "42"}},
		{"GET", "users.42", 200, "/users/:id", vapor.ParamStore{"id": "42"}},
		{"GET", "/users/me", 200, "/users/me", vapor.ParamStore{}},
		{"POST", "/users/me", 200, "POST /users/me", vapor.ParamStore{}},
		{"GET", "/users/me/orders/7", 200, "/users/:id/orders/:order", vapor.ParamStore{"id": "me", "order": "7"}},
		{"GET", "/static/a/b", 200, "/static/", vapor.ParamStore{}},
		{"GET", "/static/", 200, "/static/", vapor.ParamStore{}},
		{"GET", "/books/1", 200, "GET /books/:id", vapor.ParamStore{"id": "1"}},
		{"PUT", "/books/1", 405, "", nil},
		{"GET", "/users/", 404, "", nil},
		{"GET", "/", 404, "", nil},
	}
	for _, tt := range tests {
		route, status := r.Match(tt.method, Segments(tt.subject))
		if status != tt.status {
			t.Errorf("%s %s: status = %d, want %d", tt.method, tt.subject, status, tt.status)
			continue
		}
		if status != 200 {
			continue
		}
		if route.Pattern != tt.pattern {
			t.Errorf("%s %s: pattern = %q, want %q", tt.method, tt.subject, route.Pattern, tt.pattern)
		}
		if got := Params(Segments(tt.subject), route.Tokens); !reflect.DeepEqual(got, tt.params) {
			t.Errorf("%s %s: params = %v, want %v", tt.method, tt.subject, got, tt.params)
		}
	}
}
