package vapor

import (
	"context"
	"errors"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"
)

type (
	events struct {
		values []string
		mut    sync.Mutex
	}

	lifecycleServer struct {
		Server
		name        string
		events      *events
		listenErr   error
		registerErr error
		checkErr    error
		shutdownErr error
		done        chan error
	}
)

func (e *events) add(value string) {
	e.mut.Lock()
	defer e.mut.Unlock()
	e.values = append(e.values, value)
}

func (e *events) index(value string) int {
	e.mut.Lock()
	defer e.mut.Unlock()
	for i, v := range e.values {
		if v == value {
			return i
		}
	}
	return -1
}

func (srv *lifecycleServer) Listen(string) error {
	srv.events.add("listen " + srv.name)
	return srv.listenErr
}

func (srv *lifecycleServer) Wait() error {
	return <-srv.done
}

func (srv *lifecycleServer) ShutdownContext(ctx context.Context) error {
	srv.events.add("shutdown " + srv.name)
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("no deadline")
	}
	select {
	case srv.done <- nil:
	default:
	}
	return srv.shutdownErr
}

func (srv *lifecycleServer) HandleFunc(Pattern, func(Request) Response) error {
	return srv.registerErr
}

func (srv *lifecycleServer) Check(context.Context) error {
	return srv.checkErr
}

func newLifecycleServer(name string, log *events) *lifecycleServer {
	return &lifecycleServer{name: name, events: log, done: make(chan error, 1)}
}

func waitReady(t *testing.T, app *App) {
	t.Helper()
	for range 500 {
		if app.Health().Ready(context.Background()) == nil {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("application did not become ready")
}

func sendSignal(t *testing.T, sig os.Signal) {
	t.Helper()
	process, err := os.FindProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	if err := process.Signal(sig); err != nil {
		t.Fatal(err)
	}
}

func TestAppDrainsOnSIGTERM(t *testing.T) {
	log := &events{}
	app := NewApp(
		WithHealthServer(newLifecycleServer("health", log), ""),
		WithShutdownDelay(200*time.Millisecond),
		WithShutdownTimeout(time.Second),
	)
	app.Add(newLifecycleServer("api", log), "")

	done := make(chan error, 1)
	go func() { done <- app.Run(context.Background()) }()
	waitReady(t, app)

	start := time.Now()
	sendSignal(t, syscall.SIGTERM)
	time.Sleep(80 * time.Millisecond)
	if err := app.Health().Ready(context.Background()); err == nil {
		t.Fatal("application is still ready after SIGTERM")
	}
	if log.index("shutdown api") >= 0 {
		t.Fatal("server was stopped before the delay")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed < 200*time.Millisecond {
		t.Fatalf("shutdown took %v", elapsed)
	}
	if log.index("listen health") > log.index("listen api") || log.index("shutdown health") < log.index("shutdown api") {
		t.Fatalf("events = %v", log.values)
	}
}

func TestAppStopsWithoutDelay(t *testing.T) {
	for name, stop := range map[string]func(*testing.T, context.CancelFunc){
		"interrupt": func(t *testing.T, _ context.CancelFunc) { sendSignal(t, os.Interrupt) },
		"context":   func(_ *testing.T, cancel context.CancelFunc) { cancel() },
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			app := NewApp(WithShutdownDelay(time.Minute))
			app.Add(newLifecycleServer("api", &events{}), "")
			done := make(chan error, 1)
			go func() { done <- app.Run(ctx) }()
			waitReady(t, app)
			stop(t, cancel)

			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Run() did not return")
			}
		})
	}
}

func TestAppReturnsServerFailures(t *testing.T) {
	failure := errors.New("failure")
	for _, tt := range []struct{ err, want error }{{failure, failure}, {nil, ErrServerStopped}} {
		log := &events{}
		app := NewApp()
		failing := newLifecycleServer("failing", log)
		app.Add(failing, "")
		app.Add(newLifecycleServer("other", log), "")
		failing.done <- tt.err

		if err := app.Run(context.Background()); !errors.Is(err, tt.want) {
			t.Fatalf("Run() = %v, want %v", err, tt.want)
		}
		if log.index("shutdown other") < 0 {
			t.Fatal("other server was not stopped")
		}
	}
}

func TestAppFailureDuringDelay(t *testing.T) {
	failure := errors.New("failure")
	app := NewApp(WithShutdownDelay(time.Minute))
	srv := newLifecycleServer("api", &events{})
	app.Add(srv, "")
	done := make(chan error, 1)
	go func() { done <- app.Run(context.Background()) }()
	waitReady(t, app)
	sendSignal(t, syscall.SIGTERM)
	for app.Health().Ready(context.Background()) == nil {
		time.Sleep(time.Millisecond)
	}
	srv.done <- failure
	if err := <-done; !errors.Is(err, failure) {
		t.Fatalf("Run() = %v", err)
	}
}

func TestAppCancelDuringDelay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	app := NewApp(WithShutdownDelay(time.Minute))
	app.Add(newLifecycleServer("api", &events{}), "")
	done := make(chan error, 1)
	go func() { done <- app.Run(ctx) }()
	waitReady(t, app)
	sendSignal(t, syscall.SIGTERM)
	for app.Health().Ready(context.Background()) == nil {
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestAppStartupErrors(t *testing.T) {
	failure := errors.New("failure")

	log := &events{}
	broken := newLifecycleServer("broken", log)
	broken.listenErr = failure
	app := NewApp()
	app.Add(newLifecycleServer("first", log), "")
	app.Add(broken, "")
	if err := app.Run(context.Background()); !errors.Is(err, failure) || log.index("shutdown first") < 0 {
		t.Fatalf("Run() = %v, events = %v", err, log.values)
	}

	if err := NewApp(WithHealthServer(broken, "")).Run(context.Background()); !errors.Is(err, failure) {
		t.Fatalf("Run() = %v", err)
	}
	conflict := newLifecycleServer("conflict", log)
	conflict.registerErr = failure
	if err := NewApp(WithHealthServer(conflict, "")).Run(context.Background()); !errors.Is(err, failure) {
		t.Fatalf("Run() = %v", err)
	}
}

func TestAppReportsShutdownErrors(t *testing.T) {
	failure := errors.New("failure")
	srv := newLifecycleServer("api", &events{})
	srv.shutdownErr = failure
	app := NewApp()
	app.Add(srv, "")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := app.Run(ctx); !errors.Is(err, failure) {
		t.Fatalf("Run() = %v", err)
	}
}

func TestAppChecksServers(t *testing.T) {
	failure := errors.New("failure")
	srv := newLifecycleServer("api", &events{})
	srv.checkErr = failure
	app := NewApp()
	app.Add(Use(srv), "")
	app.Add(Use(&fakeServer{}), "")
	app.Health().SetReady(true)
	if err := app.Health().Ready(context.Background()); !errors.Is(err, failure) {
		t.Fatalf("Ready() = %v", err)
	}
}
