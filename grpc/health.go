package grpc

import (
	"io"
	"net/http"

	"github.com/vedadiyan/vapor"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/proto"
)

// RegisterHealth serves the Check method of the standard gRPC health service on
// srv, which must be a gRPC server.
//
// The service names "" and "readiness" report whether health is ready. The name
// "liveness" always reports that the server is serving. Other names are
// answered with NotFound. The streaming Watch method is not supported.
func RegisterHealth(srv vapor.Server, health *vapor.Health) error {
	return srv.HandleFunc("/grpc.health.v1.Health/Check", func(r vapor.Request) vapor.Response {
		content, err := io.ReadAll(r.Content())
		if err != nil {
			return vapor.NewResponse(http.StatusBadRequest)
		}
		in := &grpc_health_v1.HealthCheckRequest{}
		if err := proto.Unmarshal(content, in); err != nil {
			return vapor.NewResponse(http.StatusBadRequest)
		}

		status := grpc_health_v1.HealthCheckResponse_SERVING
		switch in.GetService() {
		case "", "readiness":
			if err := health.Ready(r.Context()); err != nil {
				status = grpc_health_v1.HealthCheckResponse_NOT_SERVING
			}
		case "liveness":
		default:
			return vapor.NewResponse(http.StatusNotFound, vapor.WithContent([]byte("unknown service")))
		}

		out, err := proto.Marshal(&grpc_health_v1.HealthCheckResponse{Status: status})
		if err != nil {
			return vapor.NewResponse(http.StatusInternalServerError)
		}
		return vapor.NewResponse(http.StatusOK, vapor.WithContent(out))
	})
}
