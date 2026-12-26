package vapor

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

type routeServer struct {
	Server
	handlers map[Pattern]Handler
	err      error
}

func (srv *routeServer) HandleFunc(pattern Pattern, fn func(Request) Response) error {
	srv.handlers[pattern] = fn
	return srv.err
}

func TestHealthReady(t *testing.T) {
	failure := errors.New("failure")
	h := NewHealth()

	if err := h.Ready(context.Background()); err == nil {
		t.Fatal("expected an error before SetReady()")
	}
	h.SetReady(true)
	h.AddCheck("ok", func(context.Context) error { return nil })
	if err := h.Ready(context.Background()); err != nil {
		t.Fatal(err)
	}

	h.AddCheck("database", func(context.Context) error { return failure })
	if err := h.Ready(context.Background()); !errors.Is(err, failure) || err.Error() != "database: failure" {
		t.Fatalf("Ready() = %v", err)
	}
	h.AddCheck("database", func(context.Context) error { panic("boom") })
	if err := h.Ready(context.Background()); err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("Ready() = %v", err)
	}
}

func TestHealthReadyDoesNotHang(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	h := NewHealth()
	h.SetReady(true)
	h.AddCheck("stuck", func(context.Context) error {
		<-release
		return nil
	})

	start := time.Now()
	if err := h.Ready(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Ready() = %v", err)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("Ready() took %v", elapsed)
	}
}

func TestHealthRegister(t *testing.T) {
	h := NewHealth()
	srv := &routeServer{handlers: make(map[Pattern]Handler)}
	if err := h.Register(srv); err != nil {
		t.Fatal(err)
	}
	call := func(pattern Pattern) (int, string) {
		res := srv.handlers[pattern](fakeRequest{})
		return res.Status(), string(res.Content())
	}

	if status, _ := call("GET /livez"); status != 200 {
		t.Fatalf("livez = %d", status)
	}
	if status, content := call("GET /readyz"); status != 503 || content != "not ready" {
		t.Fatalf("readyz = %d %q", status, content)
	}
	h.SetReady(true)
	if status, _ := call("GET /readyz"); status != 200 {
		t.Fatalf("readyz = %d", status)
	}
	h.AddCheck("nats", func(context.Context) error { return errors.New("secret") })
	if status, content := call("GET /readyz"); status != 503 || content != "not ready: nats" {
		t.Fatalf("readyz = %d %q", status, content)
	}

	srv.err = errors.New("conflict")
	if err := h.Register(srv); err == nil {
		t.Fatal("expected an error")
	}
}
