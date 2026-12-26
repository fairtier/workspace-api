package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/MicahParks/jwkset"
	"github.com/MicahParks/keyfunc/v3"
	"github.com/golang-jwt/jwt/v5"

	machinev1 "github.com/fairtier/workspace-api/proto/machine/v1"
	"github.com/fairtier/workspace-api/proto/machine/v1/machinev1connect"
	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	"github.com/fairtier/workspace-api/proto/pipeline/v1/pipelinev1connect"
	transformationv1 "github.com/fairtier/workspace-api/proto/transformation/v1"
	"github.com/fairtier/workspace-api/proto/transformation/v1/transformationv1connect"
	"github.com/fairtier/workspace-api/workspace"
)

// TestInternalAPIAppsByProcedure runs the internal mux's real options against
// handlers that answer Unimplemented once admitted: the worker reaches every
// procedure, the maintenance job its run report only, any other application
// of the box's Casdoor nothing.
func TestInternalAPIAppsByProcedure(t *testing.T) {
	t.Setenv("INTERNAL_WORKER_APP", "")
	t.Setenv("INTERNAL_MAINTENANCE_APP", "")
	const iss = "https://auth.customer-acme.example.com"
	jwks, sign := internalTestJWKS(t)
	var logs bytes.Buffer
	opts, err := buildInternalOpts(context.Background(), slog.New(slog.NewTextHandler(&logs, nil)),
		&workspace.Workspace{Slug: "acme", CasdoorIssuer: iss}, jwks,
		connect.UnaryInterceptorFunc(func(next connect.UnaryFunc) connect.UnaryFunc { return next }))
	if err != nil {
		t.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.Handle(pipelinev1connect.NewPipelineServiceHandler(pipelinev1connect.UnimplementedPipelineServiceHandler{}, opts))
	mux.Handle(transformationv1connect.NewTransformationServiceHandler(transformationv1connect.UnimplementedTransformationServiceHandler{}, opts))
	mux.Handle(machinev1connect.NewMaintenanceReportServiceHandler(machinev1connect.UnimplementedMaintenanceReportServiceHandler{}, opts))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	pipelines := pipelinev1connect.NewPipelineServiceClient(srv.Client(), srv.URL)
	transformations := transformationv1connect.NewTransformationServiceClient(srv.Client(), srv.URL)
	reports := machinev1connect.NewMaintenanceReportServiceClient(srv.Client(), srv.URL)

	calls := map[string]func(app string) error{
		"GetPipelineConfigs": func(app string) error {
			_, err := pipelines.GetPipelineConfigs(context.Background(), withBearer(connect.NewRequest(&pipelinev1.GetPipelineConfigsRequest{}), sign, iss, app))
			return err
		},
		"GetTransformationConfigs": func(app string) error {
			_, err := transformations.GetTransformationConfigs(context.Background(), withBearer(connect.NewRequest(&transformationv1.GetTransformationConfigsRequest{}), sign, iss, app))
			return err
		},
		"ReportMaintenanceRun": func(app string) error {
			_, err := reports.ReportMaintenanceRun(context.Background(), withBearer(connect.NewRequest(&machinev1.ReportMaintenanceRunRequest{}), sign, iss, app))
			return err
		},
	}
	admitted := map[string]map[string]bool{
		"dlt-worker":          {"GetPipelineConfigs": true, "GetTransformationConfigs": true, "ReportMaintenanceRun": true},
		"iceberg-maintenance": {"ReportMaintenanceRun": true},
		"rill-iceberg":        {},
		"lk-acme-jane":        {},
		"duckflight":          {},
	}
	for app, may := range admitted {
		for name, call := range calls {
			err := call(app)
			want := connect.CodePermissionDenied
			if may[name] {
				want = connect.CodeUnimplemented
			}
			if got := connect.CodeOf(err); got != want {
				t.Errorf("%s calling %s: code %v (%v), want %v", app, name, got, err, want)
			}
		}
	}
	// The worker's run report is taken, and logged as deprecated; nothing
	// else is.
	if n := strings.Count(logs.String(), "deprecated: the maintenance run report"); n != 1 {
		t.Errorf("%d deprecation lines, want 1 (the worker's report):\n%s", n, logs.String())
	}
	if !strings.Contains(logs.String(), "app=dlt-worker") {
		t.Errorf("deprecation line names no application:\n%s", logs.String())
	}
}

func TestInternalApps(t *testing.T) {
	env := func(kv map[string]string) func(string) string {
		return func(k string) string { return kv[k] }
	}
	worker, others, err := internalApps(env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if worker != "dlt-worker" || len(others) != 1 || len(others["iceberg-maintenance"]) != 1 ||
		others["iceberg-maintenance"][0] != machinev1connect.MaintenanceReportServiceReportMaintenanceRunProcedure {
		t.Errorf("defaults = %q, %v", worker, others)
	}

	worker, others, err = internalApps(env(map[string]string{"INTERNAL_WORKER_APP": "w", "INTERNAL_MAINTENANCE_APP": " m "}))
	if err != nil || worker != "w" || others["m"] == nil {
		t.Errorf("override = %q, %v, %v", worker, others, err)
	}

	// One client for both would give the job every worker RPC again.
	if _, _, err := internalApps(env(map[string]string{"INTERNAL_MAINTENANCE_APP": "dlt-worker"})); err == nil {
		t.Error("maintenance app equal to the worker's: want an error")
	}
}

func withBearer[T any](req *connect.Request[T], sign func(jwt.MapClaims) string, iss, app string) *connect.Request[T] {
	req.Header().Set("Authorization", "Bearer "+sign(jwt.MapClaims{
		"sub": "admin/" + app, "iss": iss, "exp": time.Now().Add(time.Hour).Unix(),
	}))
	return req
}

func internalTestJWKS(t *testing.T) (keyfunc.Keyfunc, func(jwt.MapClaims) string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	jwk, err := jwkset.NewJWKFromKey(pub, jwkset.JWKOptions{
		Metadata: jwkset.JWKMetadataOptions{KID: "test-key", ALG: jwkset.AlgEdDSA, USE: jwkset.UseSig},
	})
	if err != nil {
		t.Fatal(err)
	}
	store := jwkset.NewMemoryStorage()
	if err := store.KeyWrite(context.Background(), jwk); err != nil {
		t.Fatal(err)
	}
	jwks, err := keyfunc.New(keyfunc.Options{Ctx: context.Background(), Storage: store})
	if err != nil {
		t.Fatal(err)
	}
	return jwks, func(claims jwt.MapClaims) string {
		token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
		token.Header["kid"] = "test-key"
		s, err := token.SignedString(priv)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
}
