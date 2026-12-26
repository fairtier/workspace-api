package mcpserver

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/hoststat"
	"github.com/fairtier/workspace-api/kube"
	machinev1 "github.com/fairtier/workspace-api/proto/machine/v1"
	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/workspace"
)

// oneBackupBucket holds one backup taken at its time, and nothing else.
type oneBackupBucket struct{ at time.Time }

func (b oneBackupBucket) ListObjects(_ context.Context, _ core.S3Config, prefix, _, _ string) (workspace.ObjectListing, error) {
	if prefix == "backups/gitea/gitea_" {
		return workspace.ObjectListing{Objects: []workspace.ObjectInfo{
			{Key: "backups/gitea/gitea_data_" + b.at.UTC().Format("20060102_150405") + ".tar.gz", Size: 42},
		}}, nil
	}
	return workspace.ObjectListing{}, nil
}

// fakeKubeAPI answers the cluster reads the workspace API makes, as a
// granted service account; methods other than GET are refused and
// recorded.
func fakeKubeAPI(t *testing.T, writes *[]string) *httptest.Server {
	t.Helper()
	cronJob := func(schedule string, lastSchedule, lastSuccess time.Time) map[string]any {
		return map[string]any{"spec": map[string]any{"schedule": schedule}, "status": map[string]any{
			"lastScheduleTime": lastSchedule.UTC().Format(time.RFC3339), "lastSuccessfulTime": lastSuccess.UTC().Format(time.RFC3339),
		}}
	}
	now := time.Now()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			*writes = append(*writes, r.Method+" "+r.URL.Path)
			w.WriteHeader(http.StatusForbidden)
			return
		}
		var body any
		switch r.URL.Path {
		case "/apis/batch/v1/namespaces/fairtier-system/cronjobs/box-backup":
			body = cronJob("41 2 * * *", now.Add(-2*time.Hour), now.Add(-time.Hour))
		case "/apis/batch/v1/namespaces/fairtier-system/cronjobs/iceberg-maintenance":
			// Started after the last success, nothing running: failed.
			body = cronJob("17 1 * * *", now.Add(-3*time.Hour), now.Add(-27*time.Hour))
		case "/apis/argoproj.io/v1alpha1/namespaces/argocd/applications":
			body = map[string]any{"metadata": map[string]any{}, "items": []any{
				map[string]any{
					"metadata": map[string]any{"name": "box-root"},
					"spec":     map[string]any{"source": map[string]any{"targetRevision": "f74cfcf"}},
					"status":   map[string]any{"sync": map[string]any{"status": "Synced", "revision": "f74cfcf"}, "health": map[string]any{"status": "Healthy"}},
				},
				map[string]any{
					"metadata": map[string]any{"name": "rill"},
					"status": map[string]any{
						"sync": map[string]any{"status": "OutOfSync"}, "health": map[string]any{"status": "Degraded"},
						"conditions": []any{map[string]any{"type": "ComparisonError", "message": "fetch https://bot:hunter2@git.example.test/r.git failed"}},
					},
				},
			}}
		default:
			w.WriteHeader(http.StatusForbidden)
			return
		}
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func machineBackend(t *testing.T, writes *[]string) *server.MachineServer {
	t.Helper()
	api := fakeKubeAPI(t, writes)
	sa := t.TempDir()
	if err := os.WriteFile(filepath.Join(sa, "token"), []byte("sa-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	proc := t.TempDir()
	_ = os.MkdirAll(filepath.Join(proc, "pressure"), 0o755)
	_ = os.WriteFile(filepath.Join(proc, "meminfo"), []byte("MemTotal: 4000000 kB\nMemAvailable: 200000 kB\n"), 0o600)
	_ = os.WriteFile(filepath.Join(proc, "pressure", "memory"), []byte("some avg10=4.00 avg60=2.00 avg300=1.00 total=1\nfull avg10=1.00 avg60=0.50 avg300=0.20 total=1\n"), 0o600)
	_ = os.WriteFile(filepath.Join(proc, "pressure", "io"), []byte("some avg10=0.00 avg60=0.00 avg300=0.00 total=0\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"), 0o600)
	return &server.MachineServer{Service: &workspace.MachineStatusService{
		Workspaces: &workspace.StaticResolver{Workspace: workspace.Workspace{
			Slug: "acme", CasdoorOrg: testOrg,
			EffectiveS3: core.S3Config{Bucket: "b", Endpoint: "https://s3.example.test", AccessKeyID: "k", SecretAccessKey: "s"},
		}},
		Objects: oneBackupBucket{at: time.Now().Add(-40 * time.Hour)},
		Cluster: &kube.Client{
			BaseURL: api.URL, Namespace: "fairtier-system", ArgoNamespace: kube.ArgoCDNamespace,
			TokenFile: filepath.Join(sa, "token"), HTTP: api.Client(),
		},
		Host: hoststat.Reader{Proc: proc, Root: t.TempDir()},
	}}
}

func TestMCP_MachineStatus(t *testing.T) {
	var writes []string
	env := newTestEnvWith(t, func(b *Backends) { b.Machine = machineBackend(t, &writes) })
	readPAT, _ := env.mintPAT(t, workspace.ScopeWorkspaceRead)
	s := env.connect(t, readPAT)

	res := call(t, s, "machine_status", map[string]any{})
	if res.IsError {
		t.Fatalf("machine_status: %s", text(res))
	}
	if strings.Contains(text(res), "hunter2") {
		t.Fatalf("machine_status leaked a credential: %s", text(res))
	}
	out := structured[machineStatusOut](t, res)
	if out.Backups.Count != 1 || out.Backups.NewestSizeBytes != 42 || out.Backups.Unknown != "" {
		t.Errorf("backups = %+v", out.Backups)
	}
	if len(out.Jobs) != 2 || out.Jobs[0].LastRunFailed || !out.Jobs[1].LastRunFailed || out.Jobs[1].Schedule != "17 1 * * *" {
		t.Errorf("jobs = %+v", out.Jobs)
	}
	if out.Applications.RootTargetRevision != "f74cfcf" || len(out.Applications.Applications) != 2 ||
		!strings.Contains(out.Applications.Applications[1].ConditionMessage, "https://[redacted]@git.example.test") {
		t.Errorf("applications = %+v", out.Applications)
	}
	if out.Memory.Unknown != "" || out.Memory.AvailablePercent != 5 || out.MemoryStall.SomeAvg10 != 4 || out.Disk.TotalBytes == 0 {
		t.Errorf("host = %+v %+v %+v", out.Memory, out.MemoryStall, out.Disk)
	}
	// The disk is this test host's real one (statfs), which may well be full.
	out.Attention = slices.DeleteFunc(out.Attention, func(l string) bool { return strings.HasPrefix(l, "disk:") })
	wantAttention := []string{"backups: the newest backup", "job iceberg-maintenance: the last run", "Argo CD application rill: OutOfSync, Degraded", "memory: 5.0% available"}
	if len(out.Attention) != len(wantAttention) {
		t.Fatalf("attention = %q", out.Attention)
	}
	for i, w := range wantAttention {
		if !strings.HasPrefix(out.Attention[i], w) {
			t.Errorf("attention[%d] = %q, want %q…", i, out.Attention[i], w)
		}
	}

	// workspace_status carries the same lines after its own.
	st := structured[workspaceStatusOut](t, call(t, s, "workspace_status", map[string]any{}))
	st.Attention = slices.DeleteFunc(st.Attention, func(l string) bool { return strings.HasPrefix(l, "disk:") })
	if len(st.Attention) != 3+len(wantAttention) || !strings.HasPrefix(st.Attention[3], "backups:") {
		t.Errorf("workspace_status attention = %q", st.Attention)
	}
	if len(writes) != 0 {
		t.Errorf("the machine status wrote to the cluster: %v", writes)
	}
}

// Without the cluster grants (an older chart: the default service account)
// every cluster part is "not permitted" and the call still answers.
func TestMCP_MachineStatusNotPermitted(t *testing.T) {
	var writes []string
	env := newTestEnvWith(t, func(b *Backends) {
		m := machineBackend(t, &writes)
		m.Service.Cluster.(*kube.Client).TokenFile = filepath.Join(t.TempDir(), "absent")
		b.Machine = m
	})
	readPAT, _ := env.mintPAT(t, workspace.ScopeWorkspaceRead)
	res := call(t, env.connect(t, readPAT), "machine_status", map[string]any{})
	if res.IsError {
		t.Fatalf("machine_status: %s", text(res))
	}
	out := structured[machineStatusOut](t, res)
	if out.Applications.Unknown != "not permitted" || out.Jobs[0].Unknown != "not permitted" || out.Jobs[1].Unknown != "not permitted" {
		t.Errorf("status = %+v", out)
	}
}

// A workspace without a machine backend: machine_status says so, and
// workspace_status is unchanged.
func TestMCP_MachineStatusAbsent(t *testing.T) {
	env := newTestEnv(t)
	readPAT, _ := env.mintPAT(t, workspace.ScopeWorkspaceRead)
	s := env.connect(t, readPAT)
	if res := call(t, s, "machine_status", map[string]any{}); !res.IsError || !strings.Contains(text(res), "does not report") {
		t.Errorf("machine_status without a backend: %s", text(res))
	}
	if st := structured[workspaceStatusOut](t, call(t, s, "workspace_status", map[string]any{})); len(st.Attention) != 3 {
		t.Errorf("attention = %q", st.Attention)
	}
}

// The maintenance runs reach the agent with their counts, only the problem
// tables, and errors redacted once more on the way out.
func TestMachineStatusFromPB_Maintenance(t *testing.T) {
	out := machineStatusFromPB(&machinev1.GetMachineStatusResponse{
		Maintenance: &machinev1.MaintenanceStatus{Runs: []*machinev1.MaintenanceRun{{
			Summary: &machinev1.MaintenanceRunSummary{
				RunId: "r1", Status: "failed", StartedAt: "2026-12-26T01:17:00Z", OrphanSweepMode: "dry-run",
				OrphanBytesFound: 9, ErrorMessage: "GET https://key:hunter2@bucket.example.test/x refused",
			},
			ReceivedAt:           "2026-12-26T01:40:00Z",
			ProblemTables:        []*machinev1.MaintenanceTable{{Name: "raw.orders", Compaction: "failed", ErrorMessage: "https://u:pw@h.example.test/"}},
			ProblemTablesOmitted: 2,
		}}},
	})
	if len(out.Maintenance.Runs) != 1 {
		t.Fatalf("maintenance = %+v", out.Maintenance)
	}
	r := out.Maintenance.Runs[0]
	if r.Status != "failed" || r.OrphanBytesFound != 9 || r.ProblemTablesOmitted != 2 || len(r.ProblemTables) != 1 ||
		strings.Contains(r.Error, "hunter2") || strings.Contains(r.ProblemTables[0].Error, "pw@") {
		t.Errorf("run = %+v", r)
	}
	// No reports: an empty list, not null.
	if empty := machineStatusFromPB(&machinev1.GetMachineStatusResponse{}); empty.Maintenance.Runs == nil {
		t.Error("runs is null")
	}
}
