package tracing

import (
	"context"
	"testing"

	"github.com/vedadiyan/vapor"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

const (
	traceID     = "4bf92f3577b34da6a3ce929d0e0e4736"
	traceparent = "00-" + traceID + "-00f067aa0ba902b7-01"
)

type fakeRequest struct {
	vapor.Request
	kind    vapor.Type
	headers vapor.KeyValue
}

func (r fakeRequest) Context() context.Context { return context.Background() }
func (r fakeRequest) Headers() vapor.KeyValue  { return r.headers }
func (r fakeRequest) Method() string           { return "GET" }
func (r fakeRequest) Pattern() vapor.Pattern   { return "/users/:id" }
func (r fakeRequest) Type() vapor.Type         { return r.kind }

func TestMiddleware(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	propagator := WithPropagator(propagation.TraceContext{})
	middleware := New("nats", WithTracerProvider(provider), propagator)

	outgoing := make(vapor.KeyValue)
	middleware(func(r vapor.Request) vapor.Response {
		Inject(r.Context(), outgoing, propagator)
		return vapor.NewResponse(200)
	})(fakeRequest{kind: vapor.TypeRequiresReply, headers: vapor.KeyValue{"traceparent": {traceparent}}})
	middleware(func(vapor.Request) vapor.Response { return nil })(fakeRequest{})
	middleware(func(vapor.Request) vapor.Response { return vapor.NewResponse(503) })(fakeRequest{})
	func() {
		defer func() { _ = recover() }()
		middleware(func(vapor.Request) vapor.Response { panic("boom") })(fakeRequest{})
	}()

	spans := recorder.Ended()
	if len(spans) != 4 {
		t.Fatalf("spans = %d, want 4", len(spans))
	}
	if got := spans[0].SpanContext().TraceID().String(); got != traceID || spans[0].Name() != "/users/:id" {
		t.Fatalf("trace = %s, name = %q", got, spans[0].Name())
	}
	sent := propagation.TraceContext{}.Extract(context.Background(), carrier(outgoing))
	if got := trace.SpanContextFromContext(sent); got.TraceID().String() != traceID || got.SpanID() != spans[0].SpanContext().SpanID() {
		t.Fatalf("outgoing headers = %v", outgoing)
	}
	if spans[0].SpanKind() != trace.SpanKindServer || spans[1].SpanKind() != trace.SpanKindConsumer {
		t.Fatalf("kinds = %v, %v", spans[0].SpanKind(), spans[1].SpanKind())
	}
	for i, want := range []codes.Code{codes.Unset, codes.Unset, codes.Error, codes.Error} {
		if got := spans[i].Status().Code; got != want {
			t.Errorf("span %d: status = %v, want %v", i, got, want)
		}
	}
}

func TestCarrierKeys(t *testing.T) {
	if got := (carrier{"a": nil}).Keys(); len(got) != 1 || got[0] != "a" {
		t.Fatalf("Keys() = %v", got)
	}
}
