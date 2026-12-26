package vapor_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	ws "github.com/gorilla/websocket"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/vedadiyan/vapor"
	vaporgrpc "github.com/vedadiyan/vapor/grpc"
	vaporhttp "github.com/vedadiyan/vapor/http"
	vapornats "github.com/vedadiyan/vapor/nats"
	vaporws "github.com/vedadiyan/vapor/websocket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type transport struct {
	name   string
	server vapor.Server
	addr   string
	call   func(method string, path string) (string, error)
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func transports(t *testing.T) []transport {
	t.Helper()

	ns, err := natsserver.NewServer(&natsserver.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true})
	if err != nil {
		t.Fatal(err)
	}
	go ns.Start()
	t.Cleanup(ns.Shutdown)
	if !ns.ReadyForConnections(5 * time.Second) {
		t.Fatal("NATS server did not become ready")
	}

	httpAddr, grpcAddr, wsAddr := freeAddr(t), freeAddr(t), freeAddr(t)

	return []transport{
		{"http", vaporhttp.New(), httpAddr, func(method string, path string) (string, error) {
			req, err := http.NewRequest(method, "http://"+httpAddr+path, nil)
			if err != nil {
				return "", err
			}
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				return "", err
			}
			defer res.Body.Close()
			body, err := io.ReadAll(res.Body)
			if res.StatusCode != 200 {
				return "", fmt.Errorf("status = %d", res.StatusCode)
			}
			return string(body), err
		}},
		{"nats", vapornats.New(), ns.ClientURL(), func(method string, path string) (string, error) {
			client, err := nats.Connect(ns.ClientURL())
			if err != nil {
				return "", err
			}
			defer client.Close()

			msg := nats.NewMsg(strings.ReplaceAll(strings.Trim(path, "/"), "/", "."))
			msg.Header.Set("X-Method", method)
			res, err := client.RequestMsg(msg, 2*time.Second)
			if err != nil {
				return "", err
			}
			if status := res.Header.Get("X-Status"); status != "200" {
				return "", fmt.Errorf("status = %s", status)
			}
			return string(res.Data), nil
		}},
		{"grpc", vaporgrpc.New(), grpcAddr, func(method string, path string) (string, error) {
			client, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return "", err
			}
			defer client.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			ctx = metadata.AppendToOutgoingContext(ctx, "x-method", method)
			header := metadata.MD{}
			err = client.Invoke(ctx, path, &wrapperspb.StringValue{}, &wrapperspb.StringValue{}, grpc.Header(&header))
			return strings.Join(header.Get("x-result"), ""), err
		}},
		{"websocket", vaporws.New(), wsAddr, func(method string, path string) (string, error) {
			client, _, err := ws.DefaultDialer.Dial("ws://"+wsAddr, nil)
			if err != nil {
				return "", err
			}
			defer client.Close()

			data, err := json.Marshal(vaporws.Request{Subject: path, Method: method})
			if err != nil {
				return "", err
			}
			if err := client.WriteMessage(ws.TextMessage, data); err != nil {
				return "", err
			}
			if err := client.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
				return "", err
			}
			_, data, err = client.ReadMessage()
			if err != nil {
				return "", err
			}
			res := vaporws.Response{}
			if err := json.Unmarshal(data, &res); err != nil {
				return "", err
			}
			if res.Status != 200 {
				return "", fmt.Errorf("status = %d", res.Status)
			}
			return string(res.Content), nil
		}},
	}
}

func TestPatternsArePortable(t *testing.T) {
	tests := []struct {
		pattern vapor.Pattern
		method  string
		path    string
		want    string
	}{
		{"/users/:id", "GET", "/users/42", "42"},
		{"orders/:id", "GET", "/orders/42", "42"},
		{"items.:id", "GET", "/items/42", "42"},
		{"/accounts/:user-id", "GET", "/accounts/42", "42"},
		{"/api/v1.2/:id", "GET", "/api/v1.2/42", "42"},
		{"GET /books/:id", "GET", "/books/42", "42"},
		{"DELETE /books/:isbn", "DELETE", "/books/42", "42"},
		{"/users/me", "GET", "/users/me", ""},
		{"/static/", "GET", "/static/css/main", ""},
	}

	for _, tr := range transports(t) {
		t.Run(tr.name, func(t *testing.T) {
			for _, tt := range tests {
				if err := tr.server.HandleFunc(tt.pattern, func(r vapor.Request) vapor.Response {
					param := ""
					for _, value := range r.Params() {
						param = value
					}
					if r.Method() != tt.method {
						t.Errorf("method = %q", r.Method())
					}
					content := string(r.Pattern()) + "=" + param
					return vapor.NewResponse(
						200,
						vapor.WithContent([]byte(content)),
						vapor.WithHeaders(vapor.KeyValue{"X-Result": {content}}),
					)
				}); err != nil {
					t.Fatal(err)
				}
			}
			if err := tr.server.Listen(tr.addr); err != nil {
				t.Fatal(err)
			}

			for _, tt := range tests {
				got, err := tr.call(tt.method, tt.path)
				if tr.name == "grpc" && err != nil && strings.Contains(err.Error(), "unmarshal") {
					err = nil
				}
				if err != nil {
					t.Errorf("%s %s: %v", tt.method, tt.path, err)
					continue
				}
				if want := string(tt.pattern) + "=" + tt.want; got != want {
					t.Errorf("%s %s = %q, want %q", tt.method, tt.path, got, want)
				}
			}
			if _, err := tr.call("PUT", "/books/42"); err == nil {
				t.Error("expected an error for an unregistered method")
			}

			if err := tr.server.Shutdown(); err != nil {
				t.Fatal(err)
			}
			tr.server.Wait()
		})
	}
}

func TestInvalidPatternsAreErrorsEverywhere(t *testing.T) {
	handler := func(vapor.Request) vapor.Response { return nil }

	for _, tr := range transports(t) {
		if err := tr.server.HandleFunc("/a/:id", handler); err != nil {
			t.Fatal(err)
		}
		for _, pattern := range []vapor.Pattern{"", "/a//b", "/a/:", "/:id/:id", "/a b/c d", "/files/:name.json", "/a/:other"} {
			if err := tr.server.HandleFunc(pattern, handler); err == nil {
				t.Errorf("%s: HandleFunc(%q) returned no error", tr.name, pattern)
			}
		}
	}
}
