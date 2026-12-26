package vapor

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

type (
	// Checker is implemented by servers that can report whether they work, such as
	// the NATS server.
	Checker interface {
		// Check returns an error if the server cannot handle requests.
		Check(ctx context.Context) error
	}

	// Health holds the readiness of an application. It is safe for concurrent use.
	// Create it with NewHealth.
	Health struct {
		ready  bool
		checks map[string]func(context.Context) error
		mut    sync.RWMutex
	}

	// checkError is the failure of a named check.
	checkError struct {
		name string
		err  error
	}
)

// checkTimeout limits the time for all checks. It is shorter than the default
// timeout of a Kubernetes probe, which is one second.
const checkTimeout = 800 * time.Millisecond

// NewHealth returns a Health that is not ready and has no checks.
func NewHealth() *Health {
	return &Health{checks: make(map[string]func(context.Context) error)}
}

// SetReady sets whether the application accepts traffic. App calls it when
// starting and stopping.
func (h *Health) SetReady(ready bool) {
	h.mut.Lock()
	defer h.mut.Unlock()
	h.ready = ready
}

// AddCheck adds a check that must pass for the application to be ready. It
// replaces an existing check with the same name. The name is visible in the
// readiness response, but the error is not.
func (h *Health) AddCheck(name string, fn func(context.Context) error) {
	h.mut.Lock()
	defer h.mut.Unlock()
	h.checks[name] = fn
}

// Ready returns nil if the application is ready and all checks pass. The checks
// run at the same time and share a limit of 800 milliseconds. Ready does not
// wait for a check that ignores its context.
func (h *Health) Ready(ctx context.Context) error {
	h.mut.RLock()
	ready := h.ready
	checks := maps.Clone(h.checks)
	h.mut.RUnlock()

	if !ready {
		return errors.New("application is not ready")
	}

	ctx, cancel := context.WithTimeout(ctx, checkTimeout)
	defer cancel()

	results := make(chan checkError, len(checks))
	for name, fn := range checks {
		go func() {
			results <- checkError{name: name, err: check(ctx, fn)}
		}()
	}

	errs := make([]error, 0)
	for len(checks) > 0 {
		select {
		case res := <-results:
			delete(checks, res.name)
			if res.err != nil {
				errs = append(errs, &res)
			}
		case <-ctx.Done():
			for _, name := range slices.Sorted(maps.Keys(checks)) {
				errs = append(errs, &checkError{name: name, err: ctx.Err()})
			}
			clear(checks)
		}
	}
	return errors.Join(errs...)
}

// Register adds the health endpoints to srv. GET /livez always answers 200. GET
// /readyz answers 200 if the application is ready, and otherwise 503 with the
// names of the failed checks.
func (h *Health) Register(srv Server) error {
	if err := srv.HandleFunc("GET /livez", func(Request) Response {
		return NewResponse(http.StatusOK, WithContent([]byte("ok")))
	}); err != nil {
		return err
	}

	return srv.HandleFunc("GET /readyz", func(r Request) Response {
		err := h.Ready(r.Context())
		if err == nil {
			return NewResponse(http.StatusOK, WithContent([]byte("ok")))
		}

		content := "not ready"
		if names := failedChecks(err); len(names) > 0 {
			content += ": " + strings.Join(names, ", ")
		}
		return NewResponse(http.StatusServiceUnavailable, WithContent([]byte(content)))
	})
}

// Error returns the name of the check and its error.
func (e *checkError) Error() string {
	return fmt.Sprintf("%s: %v", e.name, e.err)
}

// Unwrap returns the error of the check.
func (e *checkError) Unwrap() error {
	return e.err
}

// check runs fn and turns a panic into an error.
func check(ctx context.Context, fn func(context.Context) error) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("panic in health check: %v", v)
		}
	}()
	return fn(ctx)
}

// failedChecks returns the sorted names of the failed checks in an error
// returned by Health.Ready.
func failedChecks(err error) []string {
	out := make([]string, 0)
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, err := range joined.Unwrap() {
			if failed, ok := errors.AsType[*checkError](err); ok {
				out = append(out, failed.name)
			}
		}
	}
	slices.Sort(out)
	return out
}
