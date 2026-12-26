package metrics

import (
	"errors"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/vedadiyan/vapor"
)

type fakeRequest struct {
	vapor.Request
	method string
}

func (r fakeRequest) Pattern() vapor.Pattern { return "/users/:id" }
func (r fakeRequest) Method() string         { return r.method }

func TestMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	m, err := New(reg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := New(reg); err != nil {
		t.Fatalf("second New() = %v", err)
	}

	handler := Handler(reg)
	middleware := m.Middleware("http")
	middleware(func(vapor.Request) vapor.Response {
		if got := string(handler(nil).Content()); !strings.Contains(got, `vapor_requests_in_progress{transport="http"} 1`) {
			t.Errorf("metrics = %s", got)
		}
		return vapor.NewResponse(404)
	})(fakeRequest{method: "GET"})
	middleware(func(vapor.Request) vapor.Response { return nil })(fakeRequest{method: "RANDOM-1"})
	middleware(func(vapor.Request) vapor.Response { return nil })(fakeRequest{})
	func() {
		defer func() { _ = recover() }()
		middleware(func(vapor.Request) vapor.Response { panic("boom") })(fakeRequest{method: "POST"})
	}()

	res := handler(nil)
	if res.Status() != 200 || !strings.HasPrefix(res.Headers().Get("Content-Type"), "text/plain") {
		t.Fatalf("status = %d, headers = %v", res.Status(), res.Headers())
	}
	for _, want := range []string{
		`vapor_requests_total{method="GET",pattern="/users/:id",status="404",transport="http"} 1`,
		`vapor_requests_total{method="other",pattern="/users/:id",status="202",transport="http"} 1`,
		`vapor_requests_total{method="",pattern="/users/:id",status="202",transport="http"} 1`,
		`vapor_requests_total{method="POST",pattern="/users/:id",status="500",transport="http"} 1`,
		`vapor_request_duration_seconds_count{method="GET",pattern="/users/:id",transport="http"} 1`,
		`vapor_requests_in_progress{transport="http"} 0`,
	} {
		if !strings.Contains(string(res.Content()), want) {
			t.Errorf("missing %s in:\n%s", want, res.Content())
		}
	}
}

func TestNewReturnsConflicts(t *testing.T) {
	for _, name := range []string{"vapor_requests_total", "vapor_request_duration_seconds", "vapor_requests_in_progress"} {
		reg := prometheus.NewRegistry()
		reg.MustRegister(prometheus.NewCounter(prometheus.CounterOpts{Name: name, Help: "conflict"}))
		if _, err := New(reg); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestHandlerErrors(t *testing.T) {
	for _, gather := range []prometheus.GathererFunc{
		func() ([]*dto.MetricFamily, error) { return nil, errors.New("failure") },
		func() ([]*dto.MetricFamily, error) { return []*dto.MetricFamily{{}}, nil },
	} {
		if got := Handler(gather)(nil).Status(); got != 500 {
			t.Errorf("status = %d, want 500", got)
		}
	}
}
