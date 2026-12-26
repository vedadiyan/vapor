# Running on Kubernetes

A complete application, `Dockerfile` and manifests are in [examples/kubernetes](../examples/kubernetes). Build the image from the repository root:

    docker build -f examples/kubernetes/Dockerfile -t vapor-example .
    kubectl apply -f examples/kubernetes/deployment.yaml

## Lifecycle

`App` starts every server and stops them in the right order:

    app := vapor.NewApp(vapor.WithHealthServer(http.New(), ":8081"))
    app.Add(api, ":8080")
    app.Add(events, os.Getenv("NATS_URL"))

    if err := app.Run(context.Background()); err != nil {
        log.Fatal(err)
    }

On SIGTERM it does the following:

1. Readiness starts to fail, but requests are still served.
2. It waits for the shutdown delay, 5 seconds by default. Kubernetes uses this time to stop routing traffic to the pod.
3. It stops accepting requests and waits for running handlers, up to the shutdown timeout, 20 seconds by default.
4. It stops the health server.

Keep `terminationGracePeriodSeconds` above the delay and the timeout together. The defaults take up to 25 seconds, which fits the Kubernetes default of 30. Change them with `WithShutdownDelay` and `WithShutdownTimeout`.

An interrupt from the keyboard skips the delay. `Run` returns an error when a server stops by itself, so that the process can exit and Kubernetes can restart it.

## Probes

The health server answers on two paths:

| Path | Meaning |
|---|---|
| `/livez` | The process is able to respond |
| `/readyz` | The application is started, not shutting down, and every check passes |

NATS servers added to the `App` are checked automatically: the pod is not ready while its NATS connection is down. Add other checks with `AddCheck`:

    app.Health().AddCheck("database", db.PingContext)

Checks share a limit of 800 milliseconds, below the default probe timeout of one second. A check that depends on a shared service makes every pod unready when that service fails, so add only what the pod cannot work without.

Do not put dependency checks in a liveness probe. Restarting the pod does not repair them.

### gRPC

`grpc.RegisterHealth` adds the standard gRPC health service:

    livenessProbe:
      grpc:
        port: 9090
        service: liveness
    readinessProbe:
      grpc:
        port: 9090
        service: readiness

Kubernetes gRPC probes do not support TLS. Use the HTTP health server when the gRPC port uses TLS. Only `Check` is available; `Watch` is a streaming call.

## NATS

- Use a queue group. Otherwise every replica handles every message.
- Pass `nats.RetryOnFailedConnect(true)` to start before NATS is available. The pod stays unready until the connection is made.
- Pass `nats.MaxReconnects(-1)` to keep trying after a connection is lost. By default the client gives up in time, `Run` returns an error, and the pod is restarted.
- Core NATS delivers at most once. Messages can be lost when a pod is killed. For work that must not be lost, such as payments or jobs, use the JetStream API of the NATS client directly.
- Do not reply on subjects that a JetStream stream captures. See [NATS](../README.md#nats).

## Metrics

`metrics` records request counts, durations and requests in progress for Prometheus:

    collector, err := metrics.New(prometheus.DefaultRegisterer)
    api := vapor.Use(http.New(), collector.Middleware("http"))
    admin.HandleFunc("GET /metrics", metrics.Handler(prometheus.DefaultGatherer))

Metrics are labeled with the pattern rather than the subject, so parameters do not create new series. Requests that match no pattern are not counted.

## Tracing

`tracing` starts an OpenTelemetry span for each request and continues the trace of the caller on every transport. Configure the provider and the propagator before creating the middleware:

    otel.SetTracerProvider(provider)
    otel.SetTextMapPropagator(propagation.TraceContext{})
    api := vapor.Use(http.New(), tracing.New("http"))

Use `tracing.Inject` to pass the trace on in the headers of outgoing messages.

## Logs

`Logger` takes an `slog.Logger`. Setting a JSON logger as the default also formats the errors logged by the transports:

    slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

Subjects are logged as received. On HTTP they include the query string, so do not pass secrets in it.

## Networking

- **gRPC:** a client keeps one connection, so a normal `Service` sends all of its calls to one pod. Use a service mesh, or a headless `Service` with client-side load balancing. `keepalive.ServerParameters{MaxConnectionAge: ...}` makes clients reconnect and find new pods.
- **WebSockets:** connections stay on one pod and are closed with status 1001 during a rollout, so clients must reconnect. Pings are sent every 30 seconds; the idle timeout of the ingress must be longer.
- **Certificates:** set `GetCertificate` in the `tls.Config` to load renewed certificates without a restart.

## Security

The example runs as a non-root user with a read-only file system, no capabilities and no service account token. The health port also serves metrics, so do not expose it outside the cluster.
