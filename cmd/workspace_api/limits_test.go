package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/grpchealth"

	"github.com/fairtier/workspace-api/server"
)

// An unauthenticated caller must not be able to make the API buffer an
// arbitrarily large request: Connect reads the message before any
// interceptor (authentication included) runs.
func TestConnectHandlerOptionsCapRequestSize(t *testing.T) {
	mux := http.NewServeMux()
	mux.Handle(grpchealth.NewHandler(grpchealth.NewStaticChecker(), connectHandlerOptions()))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	post := func(body string) int {
		t.Helper()
		resp, err := http.Post(srv.URL+"/grpc.health.v1.Health/Check", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	if code := post(`{}`); code != http.StatusOK {
		t.Fatalf("small request: status %d, want 200", code)
	}
	big := `{"service":"` + strings.Repeat("x", server.ConnectReadMaxBytes) + `"}`
	if code := post(big); code != http.StatusTooManyRequests { // Connect's resource_exhausted
		t.Fatalf("oversized request: status %d, want 429", code)
	}
}

func TestNewHTTPServerHasReadHeaderTimeout(t *testing.T) {
	if s := newHTTPServer(":0", http.NewServeMux(), nil); s.ReadHeaderTimeout <= 0 {
		t.Error("no ReadHeaderTimeout: a client can hold a connection open sending headers forever")
	}
}
