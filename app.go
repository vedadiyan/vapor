package vapor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

type (
	// AppOption configures an App.
	AppOption func(*App)

	// App runs one or more servers as a single application. It handles signals,
	// reports health, and shuts the servers down gracefully. Create it with NewApp.
	App struct {
		servers         []appServer
		healthServer    *appServer
		health          *Health
		shutdownDelay   time.Duration
		shutdownTimeout time.Duration
	}

	// appServer is a server together with the address it listens on.
	appServer struct {
		server Server
		addr   string
	}
)

const (
	// DefaultShutdownDelay is how long an App keeps serving after SIGTERM, so that
	// load balancers can stop sending it traffic.
	DefaultShutdownDelay = 5 * time.Second
	// DefaultShutdownTimeout is how long an App, and Server.Shutdown, wait for
	// running handlers.
	DefaultShutdownTimeout = 20 * time.Second
)

// ErrServerStopped is returned by App.Run when a server stops without an error
// although nobody asked it to.
var ErrServerStopped = errors.New("server stopped unexpectedly")

// NewApp returns an App with the default shutdown delay and timeout, changed by
// the given options.
func NewApp(opts ...AppOption) *App {
	out := &App{
		health:          NewHealth(),
		shutdownDelay:   DefaultShutdownDelay,
		shutdownTimeout: DefaultShutdownTimeout,
	}
	for _, opt := range opts {
		opt(out)
	}
	return out
}

// WithHealthServer serves the health endpoints of the App on srv. It starts
// before the other servers and stops after them. Use an HTTP server on a port
// of its own.
func WithHealthServer(srv Server, addr string) AppOption {
	return func(app *App) {
		app.healthServer = &appServer{server: srv, addr: addr}
	}
}

// WithShutdownDelay sets how long the App keeps serving after SIGTERM while it
// already reports that it is not ready.
func WithShutdownDelay(delay time.Duration) AppOption {
	return func(app *App) {
		app.shutdownDelay = delay
	}
}

// WithShutdownTimeout sets how long the App waits for running handlers when it
// stops.
func WithShutdownTimeout(timeout time.Duration) AppOption {
	return func(app *App) {
		app.shutdownTimeout = timeout
	}
}

// Add registers a server to be started on addr by Run. If the server implements
// Checker, its check becomes part of the readiness of the App. Add must not be
// called after Run.
func (app *App) Add(srv Server, addr string) {
	app.servers = append(app.servers, appServer{server: srv, addr: addr})
	if checker, ok := srv.(Checker); ok {
		app.health.AddCheck(fmt.Sprintf("server-%d", len(app.servers)), checker.Check)
	}
}

// Health returns the health state of the App, for example to add checks.
func (app *App) Health() *Health {
	return app.health
}

// Run starts all servers and blocks until the App stops.
//
// It stops on SIGTERM, on an interrupt, when ctx is done, or when a server
// stops by itself. Only SIGTERM is followed by the shutdown delay. A second
// signal ends the process immediately.
//
// Run returns nil after a clean shutdown. Otherwise it returns the errors that
// made a server fail, or that occurred while starting or stopping.
func (app *App) Run(ctx context.Context) error {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)

	stopped := make(chan error, len(app.servers)+1)
	started := make([]Server, 0, len(app.servers))

	if app.healthServer != nil {
		if err := app.health.Register(app.healthServer.server); err != nil {
			return err
		}
		if err := app.healthServer.listen(stopped); err != nil {
			return err
		}
		defer app.stop([]Server{app.healthServer.server})
	}

	for _, srv := range app.servers {
		if err := srv.listen(stopped); err != nil {
			return errors.Join(err, app.stop(started))
		}
		started = append(started, srv.server)
	}

	app.health.SetReady(true)

	var err error
	select {
	case sig := <-signals:
		signal.Stop(signals)
		app.health.SetReady(false)
		if sig == syscall.SIGTERM {
			err = app.drain(ctx, stopped)
		}
	case err = <-stopped:
		app.health.SetReady(false)
	case <-ctx.Done():
		app.health.SetReady(false)
	}

	return errors.Join(err, app.stop(started))
}

// drain waits for the shutdown delay. It returns early when ctx is done, or
// with an error when a server stops.
func (app *App) drain(ctx context.Context, stopped <-chan error) error {
	select {
	case <-time.After(app.shutdownDelay):
		return nil
	case <-ctx.Done():
		return nil
	case err := <-stopped:
		return err
	}
}

// stop shuts the servers down at the same time, within the shutdown timeout,
// and returns their errors.
func (app *App) stop(servers []Server) error {
	ctx, cancel := context.WithTimeout(context.Background(), app.shutdownTimeout)
	defer cancel()

	errs := make([]error, len(servers))
	wg := &sync.WaitGroup{}
	for i, srv := range servers {
		wg.Go(func() {
			errs[i] = srv.ShutdownContext(ctx)
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// listen starts the server and reports to stopped once it has ended.
func (srv *appServer) listen(stopped chan<- error) error {
	if err := srv.server.Listen(srv.addr); err != nil {
		return fmt.Errorf("cannot start server: %w", err)
	}

	go func() {
		err := srv.server.Wait()
		if err == nil {
			err = ErrServerStopped
		}
		stopped <- err
	}()
	return nil
}
