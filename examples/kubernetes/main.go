// Command kubernetes is an example of a Vapor application for Kubernetes. It
// serves the same handler over HTTP, gRPC and, if NATS_URL is set, NATS.
package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	natsio "github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/vedadiyan/vapor"
	"github.com/vedadiyan/vapor/grpc"
	"github.com/vedadiyan/vapor/http"
	"github.com/vedadiyan/vapor/metrics"
	"github.com/vedadiyan/vapor/nats"
	"github.com/vedadiyan/vapor/tracing"
)

// main runs the application and logs in JSON, as log collectors expect.
func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if err := run(); err != nil {
		slog.Error("application failed", "error", err)
		os.Exit(1)
	}
}

// run configures the servers and blocks until the application stops.
func run() error {
	collector, err := metrics.New(prometheus.DefaultRegisterer)
	if err != nil {
		return err
	}

	use := func(transport string, srv vapor.Server) vapor.Server {
		return vapor.Use(
			srv,
			vapor.RequestID(),
			tracing.New(transport),
			collector.Middleware(transport),
			vapor.Logger(slog.Default()),
			vapor.Timeout(10*time.Second),
		)
	}

	admin := http.New()
	if err := admin.HandleFunc("GET /metrics", metrics.Handler(prometheus.DefaultGatherer)); err != nil {
		return err
	}
	app := vapor.NewApp(vapor.WithHealthServer(admin, ":8081"))

	api := use("http", http.New(http.WithMaxBodyBytes(1<<20)))
	if err := api.HandleFunc("GET /users/:id", getUser); err != nil {
		return err
	}
	app.Add(api, ":8080")

	rpc := grpc.New()
	if err := grpc.RegisterHealth(rpc, app.Health()); err != nil {
		return err
	}
	if err := use("grpc", rpc).HandleFunc("/users/:id", getUser); err != nil {
		return err
	}
	app.Add(rpc, ":9090")

	if url := os.Getenv("NATS_URL"); url != "" {
		events := nats.NewWithConfig(
			nats.Config{Queue: "vapor-example", MaxHandlers: 100},
			natsio.RetryOnFailedConnect(true),
			natsio.MaxReconnects(-1),
		)
		if err := use("nats", events).HandleFunc("/users/:id", getUser); err != nil {
			return err
		}
		app.Add(events, url)
	}

	return app.Run(context.Background())
}

// getUser answers with the ID taken from the pattern.
func getUser(r vapor.Request) vapor.Response {
	return vapor.NewJSONResponse(200, map[string]string{"id": r.Params()["id"]})
}
