// Package tracing creates OpenTelemetry spans for Vapor handlers.
package tracing

import (
	"context"
	"net/http"

	"github.com/vedadiyan/vapor"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type (
	// Option configures the functions of this package.
	Option func(*options)

	// options holds the values set by Option.
	options struct {
		provider   trace.TracerProvider
		propagator propagation.TextMapPropagator
	}

	// carrier lets propagators read and write headers.
	carrier vapor.KeyValue
)

// name identifies this package as the source of its spans.
const name = "github.com/vedadiyan/vapor/tracing"

// New returns middleware that starts a span for each request and continues the
// trace found in its headers. The transport is recorded as an attribute.
//
// It uses the global provider and propagator unless options replace them. Set
// the global ones before calling New.
func New(transport string, opts ...Option) vapor.Middleware {
	config := &options{provider: otel.GetTracerProvider(), propagator: otel.GetTextMapPropagator()}
	for _, opt := range opts {
		opt(config)
	}
	tracer := config.provider.Tracer(name)

	return func(next vapor.Handler) vapor.Handler {
		return func(r vapor.Request) vapor.Response {
			ctx := config.propagator.Extract(r.Context(), carrier(r.Headers()))
			ctx, span := tracer.Start(ctx, string(r.Pattern()),
				trace.WithSpanKind(toKind(r.Type())),
				trace.WithAttributes(
					attribute.String("vapor.transport", transport),
					attribute.String("vapor.pattern", string(r.Pattern())),
					attribute.String("vapor.method", r.Method()),
				),
			)
			status := http.StatusInternalServerError

			defer func() {
				span.SetAttributes(attribute.Int("vapor.status", status))
				if status >= http.StatusInternalServerError {
					span.SetStatus(codes.Error, http.StatusText(status))
				}
				span.End()
			}()

			res := next(vapor.WithRequestContext(r, ctx))
			status = http.StatusAccepted
			if res != nil {
				status = res.Status()
			}
			return res
		}
	}
}

// Inject writes the trace in ctx to headers, so that the receiver of a message
// can continue it. WithTracerProvider has no effect here.
func Inject(ctx context.Context, headers vapor.KeyValue, opts ...Option) {
	config := &options{propagator: otel.GetTextMapPropagator()}
	for _, opt := range opts {
		opt(config)
	}
	config.propagator.Inject(ctx, carrier(headers))
}

// WithTracerProvider sets the provider that creates the spans.
func WithTracerProvider(provider trace.TracerProvider) Option {
	return func(o *options) {
		o.provider = provider
	}
}

// WithPropagator sets the propagator that reads and writes traces in headers.
func WithPropagator(propagator propagation.TextMapPropagator) Option {
	return func(o *options) {
		o.propagator = propagator
	}
}

// Get returns the value of key.
func (c carrier) Get(key string) string {
	return vapor.KeyValue(c).Get(key)
}

// Set replaces the value of key.
func (c carrier) Set(key string, value string) {
	vapor.KeyValue(c).Set(key, value)
}

// Keys returns all keys.
func (c carrier) Keys() []string {
	out := make([]string, 0, len(c))
	for key := range c {
		out = append(out, key)
	}
	return out
}

// toKind returns the kind of span for a request.
func toKind(kind vapor.Type) trace.SpanKind {
	if kind == vapor.TypePublishOnly {
		return trace.SpanKindConsumer
	}
	return trace.SpanKindServer
}
