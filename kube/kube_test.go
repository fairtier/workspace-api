package kube

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// fakeAPIServer answers the three reads like the Kubernetes API server does,
// with RBAC: a token is either granted (get on the two CronJobs, get+list on
// Applications) or not. Anything else — a write, another resource, another
// name — is 403, as RBAC answers it, and recorded.
type fakeAPIServer struct {
	t       *testing.T
	granted string
	apps    []map[string]any

	mu        sync.Mutex
	forbidden []string
	requests  []string
}

func (f *fakeAPIServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.requests = append(f.requests, r.Method+" "+r.URL.RequestURI())
	f.mu.Unlock()
	if r.Header.Get("Authorization") != "Bearer "+f.granted {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	switch {
	case r.Method != http.MethodGet:
	case r.URL.Path == "/apis/batch/v1/namespaces/fairtier-system/cronjobs/box-backup":
		writeJSON(w, map[string]any{
			"spec": map[string]any{"schedule": "41 2 * * *"},
			"status": map[string]any{
				"lastScheduleTime": "2026-12-26T02:41:00Z", "lastSuccessfulTime": "2026-12-26T04:02:00Z",
			},
		})
		return
	case r.URL.Path == "/apis/batch/v1/namespaces/fairtier-system/cronjobs/iceberg-maintenance":
		writeJSON(w, map[string]any{
			"spec":   map[string]any{"schedule": "17 1 * * *", "suspend": true},
			"status": map[string]any{"lastScheduleTime": "2026-12-26T01:17:00Z", "active": []any{map[string]any{"name": "j"}}},
		})
		return
	case r.URL.Path == "/apis/batch/v1/namespaces/fairtier-system/cronjobs/gone":
		w.WriteHeader(http.StatusNotFound)
		return
	case r.URL.Path == "/apis/argoproj.io/v1alpha1/namespaces/argocd/applications":
		f.listApplications(w, r)
		return
	}
	f.mu.Lock()
	f.forbidden = append(f.forbidden, r.Method+" "+r.URL.Path)
	f.mu.Unlock()
	w.WriteHeader(http.StatusForbidden)
}

// listApplications pages like the API server: limit items, and a continue
// token that is the next index.
func (f *fakeAPIServer) listApplications(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("limit") != "10" {
		f.t.Errorf("list without the page limit: %s", r.URL.RawQuery)
	}
	start := 0
	if c := r.URL.Query().Get("continue"); c != "" {
		start = len(c) // "x", "xx": one character per page
	}
	start *= 10
	end := min(start+10, len(f.apps))
	meta := map[string]any{}
	if end < len(f.apps) {
		meta["continue"] = strings.Repeat("x", end/10)
	}
	writeJSON(w, map[string]any{"metadata": meta, "items": f.apps[start:end]})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func app(name, sync, health string) map[string]any {
	return map[string]any{
		"metadata": map[string]any{"name": name},
		"spec":     map[string]any{"source": map[string]any{"targetRevision": "rev-" + name}},
		"status": map[string]any{
			"sync":   map[string]any{"status": sync, "revision": "abc"},
			"health": map[string]any{"status": health},
			// What the reader ignores still arrives: a big resource list.
			"resources": []any{map[string]any{"kind": "Deployment", "name": strings.Repeat("r", 100)}},
		},
	}
}

// newClient starts a TLS fake API server and a Client that trusts it the way
// it trusts a cluster: through a CA file and a token file.
func newClient(t *testing.T, f *fakeAPIServer, token string) *Client {
	t.Helper()
	f.t = t
	srv := httptest.NewTLSServer(f)
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(filepath.Join(dir, "ca.crt"), ca, 0o600); err != nil {
		t.Fatal(err)
	}
	if token != "" {
		if err := os.WriteFile(filepath.Join(dir, "token"), []byte(token+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return &Client{
		BaseURL: srv.URL, Namespace: "fairtier-system", ArgoNamespace: ArgoCDNamespace,
		TokenFile: filepath.Join(dir, "token"), CAFile: filepath.Join(dir, "ca.crt"),
	}
}

func TestGetCronJob(t *testing.T) {
	f := &fakeAPIServer{granted: "granted"}
	c := newClient(t, f, "granted")
	ctx := context.Background()

	got, err := c.GetCronJob(ctx, "box-backup")
	if err != nil {
		t.Fatal(err)
	}
	want := workspace.CronJobState{
		Schedule:           "41 2 * * *",
		LastScheduleTime:   time.Date(2026, 12, 26, 2, 41, 0, 0, time.UTC),
		LastSuccessfulTime: time.Date(2026, 12, 26, 4, 2, 0, 0, time.UTC),
	}
	if got != want {
		t.Errorf("box-backup = %+v, want %+v", got, want)
	}
	got, err = c.GetCronJob(ctx, "iceberg-maintenance")
	if err != nil {
		t.Fatal(err)
	}
	if !got.Suspended || got.ActiveRuns != 1 || !got.LastSuccessfulTime.IsZero() {
		t.Errorf("iceberg-maintenance = %+v", got)
	}
	if _, err := c.GetCronJob(ctx, "gone"); !errors.Is(err, workspace.ErrMachineNotFound) {
		t.Errorf("missing CronJob: %v", err)
	}
	// A name the grant does not cover is refused like any other read.
	if _, err := c.GetCronJob(ctx, "other"); !errors.Is(err, workspace.ErrMachineNotPermitted) {
		t.Errorf("other CronJob: %v", err)
	}
	for _, r := range f.requests {
		if !strings.HasPrefix(r, "GET ") {
			t.Errorf("request %s is not a read", r)
		}
	}
}

func TestListApplicationsPages(t *testing.T) {
	f := &fakeAPIServer{granted: "granted"}
	for i := range 23 {
		f.apps = append(f.apps, app(strings.Repeat("a", i+1), "Synced", "Healthy"))
	}
	f.apps[4] = app("box-root", "OutOfSync", "Progressing")
	f.apps[4]["status"].(map[string]any)["conditions"] = []any{
		map[string]any{"type": "SyncError", "message": "failed"},
		map[string]any{"type": "ComparisonError", "message": "boom"},
	}
	// A multi-source Application: one revision per source, none on its own.
	f.apps[7] = map[string]any{
		"metadata": map[string]any{"name": "duckflight"},
		"spec":     map[string]any{"sources": []any{map[string]any{"targetRevision": "1.2.3"}, map[string]any{"targetRevision": "abc"}}},
		"status": map[string]any{
			"sync":   map[string]any{"status": "Synced", "revisions": []any{"1.2.3", "abc"}},
			"health": map[string]any{"status": "Healthy"},
		},
	}
	c := newClient(t, f, "granted")
	apps, err := c.ListApplications(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(apps) != 23 || len(f.requests) != 3 {
		t.Fatalf("%d applications in %d requests", len(apps), len(f.requests))
	}
	root := apps[4]
	if root.Name != "box-root" || root.TargetRevision != "rev-box-root" || root.SyncStatus != "OutOfSync" ||
		root.HealthStatus != "Progressing" || root.Revision != "abc" ||
		strings.Join(root.Conditions, "|") != "SyncError: failed|ComparisonError: boom" {
		t.Errorf("box-root = %+v", root)
	}
	if df := apps[7]; df.Revision != "1.2.3,abc" || df.TargetRevision != "" {
		t.Errorf("multi-source = %+v", df)
	}
}

// No token, no grant, an older chart: "not permitted", never anything that
// fails the caller.
func TestNotPermitted(t *testing.T) {
	ctx := context.Background()
	for name, token := range map[string]string{"no token mounted": "", "token without the grant": "default-sa"} {
		f := &fakeAPIServer{granted: "granted"}
		c := newClient(t, f, token)
		if _, err := c.GetCronJob(ctx, "box-backup"); !errors.Is(err, workspace.ErrMachineNotPermitted) {
			t.Errorf("%s: cronjob: %v", name, err)
		}
		if _, err := c.ListApplications(ctx); !errors.Is(err, workspace.ErrMachineNotPermitted) {
			t.Errorf("%s: applications: %v", name, err)
		}
		if token == "" && len(f.requests) != 0 {
			t.Errorf("%s: asked the API server anyway: %v", name, f.requests)
		}
	}
	// No namespace file: no service account.
	c := newClient(t, &fakeAPIServer{granted: "granted"}, "granted")
	c.Namespace = ""
	if _, err := c.GetCronJob(ctx, "box-backup"); !errors.Is(err, workspace.ErrMachineNotPermitted) {
		t.Errorf("no namespace: %v", err)
	}
	// No CA: as no token.
	c = newClient(t, &fakeAPIServer{granted: "granted"}, "granted")
	c.CAFile = filepath.Join(t.TempDir(), "missing")
	if _, err := c.GetCronJob(ctx, "box-backup"); !errors.Is(err, workspace.ErrMachineNotPermitted) {
		t.Errorf("no CA: %v", err)
	}
}

// The token is read on every call, so a rotated (or newly mounted) token is
// used at once.
func TestTokenReadOnUse(t *testing.T) {
	f := &fakeAPIServer{granted: "second"}
	c := newClient(t, f, "first")
	if _, err := c.GetCronJob(context.Background(), "box-backup"); !errors.Is(err, workspace.ErrMachineNotPermitted) {
		t.Fatalf("first token: %v", err)
	}
	if err := os.WriteFile(c.TokenFile, []byte("second"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetCronJob(context.Background(), "box-backup"); err != nil {
		t.Errorf("rotated token: %v", err)
	}
}

func TestAnswerSizeIsBounded(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"spec":{"schedule":"` + strings.Repeat("x", maxObjectBytes) + `"}}`))
	}))
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "token"), []byte("t"), 0o600)
	c := &Client{BaseURL: srv.URL, Namespace: "ns", TokenFile: filepath.Join(dir, "token"), HTTP: srv.Client()}
	if _, err := c.GetCronJob(context.Background(), "box-backup"); err == nil || !strings.Contains(err.Error(), "larger than") {
		t.Errorf("oversized answer: %v", err)
	}
}

func TestInCluster(t *testing.T) {
	if _, ok := InCluster(func(string) string { return "" }); ok {
		t.Error("a client outside Kubernetes")
	}
	env := map[string]string{"KUBERNETES_SERVICE_HOST": "fd00::1", "KUBERNETES_SERVICE_PORT": "6443"}
	c, ok := InCluster(func(k string) string { return env[k] })
	if !ok || c.BaseURL != "https://[fd00::1]:6443" || c.ArgoNamespace != "argocd" {
		t.Errorf("client = %+v", c)
	}
}
