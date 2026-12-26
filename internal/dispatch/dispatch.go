// Package dispatch contains the code shared by the transports: routing, panic
// recovery and shutdown helpers.
package dispatch

import (
	"context"
	"net/http"
	"runtime/debug"
	"sync"

	"github.com/vedadiyan/vapor"
)

// Call runs fn. If fn panics, Call logs the panic and returns a response with
// status 500.
func Call(fn vapor.Handler, r vapor.Request, logf func(string, ...any)) (out vapor.Response) {
	defer func() {
		if v := recover(); v != nil {
			logf("panic in handler for %s: %v\n%s", r.Subject(), v, debug.Stack())
			out = vapor.NewResponse(http.StatusInternalServerError)
		}
	}()
	return fn(r)
}

// Wait blocks until wg is done, or returns the error of ctx once ctx is done.
func Wait(ctx context.Context, wg *sync.WaitGroup) error {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Detach returns a context with the values of ctx that is canceled with
// lifetime instead of ctx. The returned function releases it and must be
// called.
func Detach(ctx context.Context, lifetime context.Context) (context.Context, context.CancelFunc) {
	out, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(lifetime, cancel)
	return out, func() {
		stop()
		cancel()
	}
}
