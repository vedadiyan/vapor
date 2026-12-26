// Package metrics records Prometheus metrics for Vapor handlers.
package metrics

import (
	"bytes"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/expfmt"
	"github.com/vedadiyan/vapor"
)

type (
	// Metrics holds the collectors for requests. Create it with New.
	Metrics struct {
		requests *prometheus.CounterVec
		duration *prometheus.HistogramVec
		active   *prometheus.GaugeVec
	}
)

// methods lists the methods used as label values. Others are grouped, because
// clients can send any method.
var methods = []string{
	http.MethodGet,
	http.MethodHead,
	http.MethodPost,
	http.MethodPut,
	http.MethodPatch,
	http.MethodDelete,
	http.MethodOptions,
}

// New registers the collectors with reg. Calling it again with the same
// registerer returns the existing collectors.
func New(reg prometheus.Registerer) (*Metrics, error) {
	requests, err := register(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "vapor_requests_total",
		Help: "Number of handled requests.",
	}, []string{"transport", "pattern", "method", "status"}))
	if err != nil {
		return nil, err
	}

	duration, err := register(reg, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "vapor_request_duration_seconds",
		Help:    "Time spent in handlers.",
		Buckets: prometheus.DefBuckets,
	}, []string{"transport", "pattern", "method"}))
	if err != nil {
		return nil, err
	}

	active, err := register(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "vapor_requests_in_progress",
		Help: "Number of requests being handled.",
	}, []string{"transport"}))
	if err != nil {
		return nil, err
	}

	return &Metrics{requests: requests, duration: duration, active: active}, nil
}

// Middleware counts requests, measures their duration, and tracks the requests
// in progress. The transport is used as a label. Requests are labeled with
// their pattern rather than their subject, which keeps the number of series
// small.
func (m *Metrics) Middleware(transport string) vapor.Middleware {
	return func(next vapor.Handler) vapor.Handler {
		return func(r vapor.Request) vapor.Response {
			start := time.Now()
			status := http.StatusInternalServerError
			active := m.active.WithLabelValues(transport)
			active.Inc()

			defer func() {
				active.Dec()
				pattern, method := string(r.Pattern()), toMethod(r.Method())
				m.requests.WithLabelValues(transport, pattern, method, strconv.Itoa(status)).Inc()
				m.duration.WithLabelValues(transport, pattern, method).Observe(time.Since(start).Seconds())
			}()

			res := next(r)
			status = http.StatusAccepted
			if res != nil {
				status = res.Status()
			}
			return res
		}
	}
}

// Handler returns a handler that writes the metrics of gatherer in the
// Prometheus text format.
func Handler(gatherer prometheus.Gatherer) vapor.Handler {
	return func(vapor.Request) vapor.Response {
		families, err := gatherer.Gather()
		if err != nil {
			return vapor.NewResponse(http.StatusInternalServerError, vapor.WithContent([]byte("cannot gather metrics")))
		}

		format := expfmt.NewFormat(expfmt.TypeTextPlain)
		buffer := bytes.NewBuffer(nil)
		encoder := expfmt.NewEncoder(buffer, format)
		for _, family := range families {
			if err := encoder.Encode(family); err != nil {
				return vapor.NewResponse(http.StatusInternalServerError, vapor.WithContent([]byte("cannot encode metrics")))
			}
		}

		return vapor.NewResponse(
			http.StatusOK,
			vapor.WithContent(buffer.Bytes()),
			vapor.WithHeaders(vapor.KeyValue{"content-type": {string(format)}}),
		)
	}
}

// register adds collector to reg, or returns the collector that is already
// registered in its place.
func register[T prometheus.Collector](reg prometheus.Registerer, collector T) (T, error) {
	err := reg.Register(collector)
	if err == nil {
		return collector, nil
	}
	if registered, ok := errors.AsType[prometheus.AlreadyRegisteredError](err); ok {
		if existing, ok := registered.ExistingCollector.(T); ok {
			return existing, nil
		}
	}
	return collector, err
}

// toMethod returns the label for a method. Unknown methods become "other".
func toMethod(method string) string {
	if method == "" || slices.Contains(methods, method) {
		return method
	}
	return "other"
}
