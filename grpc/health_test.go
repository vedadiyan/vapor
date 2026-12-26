package grpc

import (
	"testing"

	"github.com/vedadiyan/vapor"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func TestRegisterHealth(t *testing.T) {
	const (
		serving    = grpc_health_v1.HealthCheckResponse_SERVING
		notServing = grpc_health_v1.HealthCheckResponse_NOT_SERVING
	)

	srv := New()
	health := vapor.NewHealth()
	if err := RegisterHealth(srv, health); err != nil {
		t.Fatal(err)
	}
	client := grpc_health_v1.NewHealthClient(listen(t, srv))
	defer srv.Shutdown()

	tests := []struct {
		ready   bool
		service string
		want    grpc_health_v1.HealthCheckResponse_ServingStatus
	}{
		{false, "", notServing},
		{false, "readiness", notServing},
		{false, "liveness", serving},
		{true, "", serving},
		{true, "readiness", serving},
	}
	for _, tt := range tests {
		health.SetReady(tt.ready)
		got, err := client.Check(timeout(t), &grpc_health_v1.HealthCheckRequest{Service: tt.service})
		if err != nil {
			t.Fatal(err)
		}
		if got.Status != tt.want {
			t.Errorf("ready = %v, service = %q: status = %v, want %v", tt.ready, tt.service, got.Status, tt.want)
		}
	}
	if _, err := client.Check(timeout(t), &grpc_health_v1.HealthCheckRequest{Service: "other"}); status.Code(err) != codes.NotFound {
		t.Fatalf("error = %v", err)
	}
}
