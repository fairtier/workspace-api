package server

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	machinev1 "github.com/fairtier/workspace-api/proto/machine/v1"
	"github.com/fairtier/workspace-api/workspace"
)

func TestMachineServer_RequiresAPerson(t *testing.T) {
	s := &MachineServer{Service: &workspace.MachineStatusService{
		Workspaces: &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme", CasdoorOrg: "customer-acme"}},
	}}
	req := connect.NewRequest(&machinev1.GetMachineStatusRequest{})
	if _, err := s.GetMachineStatus(context.Background(), req); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Errorf("anonymous: %v", err)
	}
	// A subject of another organization has no workspace here.
	if _, err := s.GetMachineStatus(core.ContextWithUserID(context.Background(), "other/mallory"), req); err == nil {
		t.Error("a caller from another organization was answered")
	}
	resp, err := s.GetMachineStatus(core.ContextWithUserID(context.Background(), "customer-acme/alice"), req)
	if err != nil {
		t.Fatal(err)
	}
	// Nothing wired: every part unknown, never an error, no attention.
	m := resp.Msg
	if m.Backups.UnknownReason != "not configured" || m.Applications.UnknownReason != "not on Kubernetes" ||
		len(m.Jobs) != 2 || m.Jobs[0].UnknownReason != "not on Kubernetes" || m.Pressure.Disk.UnknownReason != "not configured" ||
		len(m.Attention) != 0 {
		t.Errorf("status = %v", m)
	}
	if _, err := time.Parse(time.RFC3339, m.Now); err != nil {
		t.Errorf("now = %q", m.Now)
	}
}

func TestMachineStatusToPB_TimesAndEmptyTimes(t *testing.T) {
	at := time.Date(2026, 12, 26, 2, 41, 0, 0, time.FixedZone("CET", 3600))
	pb := machineStatusToPB(&workspace.MachineStatus{
		Now:     at,
		Backups: workspace.BackupStatus{Count: 3, NewestAt: at, NewestSizeBytes: 9, NewestFiles: 4},
		Jobs: []workspace.JobStatus{{Name: "box-backup", CronJobState: workspace.CronJobState{
			Schedule: "41 2 * * *", LastScheduleTime: at,
		}, LastRunFailed: true}},
	})
	if pb.Now != "2026-12-26T01:41:00Z" || pb.Backups.NewestAt != "2026-12-26T01:41:00Z" || pb.Backups.NewestFileCount != 4 {
		t.Errorf("backups = %v", pb.Backups)
	}
	j := pb.Jobs[0]
	if j.LastScheduleTime != "2026-12-26T01:41:00Z" || j.LastSuccessfulTime != "" || !j.LastRunFailed {
		t.Errorf("job = %v", j)
	}
}

// memRuns is a workspace.MaintenanceRunStore that remembers the last write.
type memRuns struct {
	slug string
	run  *workspace.MaintenanceRun
}

func (m *memRuns) RecordMaintenanceRun(_ context.Context, slug string, run *workspace.MaintenanceRun, _ int) error {
	m.slug, m.run = slug, run
	return nil
}

func (m *memRuns) ListMaintenanceRuns(context.Context, string, int) ([]workspace.MaintenanceRun, error) {
	return nil, nil
}

func maintenanceReport() *machinev1.ReportMaintenanceRunRequest {
	return &machinev1.ReportMaintenanceRunRequest{
		Run: &machinev1.MaintenanceRunSummary{
			RunId: "0193f7a0-0000-7000-8000-000000000001", Status: "partial",
			StartedAt: "2026-12-26T01:17:03.123456+00:00", CompletedAt: "2026-12-26T01:58:00Z",
			OrphanSweepMode: "dry-run", TablesScanned: 2, OperationsFailed: 1, OrphanBytesFound: 7 << 30,
		},
		Tables: []*machinev1.MaintenanceTable{
			{Name: "raw.orders", Compaction: "failed", ErrorMessage: "boom"},
		},
	}
}

// The report is bound to the workspace of the caller's token, never to
// anything in the request, and the public mux's caller (no internal caller)
// is refused.
func TestMaintenanceReportServer(t *testing.T) {
	store := &memRuns{}
	srv := NewMaintenanceReportServer(&workspace.MaintenanceReportService{Runs: store})

	if _, err := srv.ReportMaintenanceRun(context.Background(), connect.NewRequest(maintenanceReport())); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Errorf("no internal caller: %v", err)
	}
	public := &MaintenanceReportServer{Service: srv.Service}
	if _, err := public.ReportMaintenanceRun(context.Background(), connect.NewRequest(maintenanceReport())); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("not built for the internal mux: %v", err)
	}

	ctx := core.ContextWithInternalCaller(context.Background(), core.InternalCaller{App: "dlt-worker", Slug: "acme", Issuer: "https://auth.example.test"})
	if _, err := srv.ReportMaintenanceRun(ctx, connect.NewRequest(maintenanceReport())); err != nil {
		t.Fatal(err)
	}
	if store.slug != "acme" || store.run.Status != "partial" || store.run.OrphanBytesFound != 7<<30 ||
		store.run.StartedAt.UTC() != time.Date(2026, 12, 26, 1, 17, 3, 123456000, time.UTC) ||
		len(store.run.Tables) != 1 || store.run.Tables[0].ErrorMessage != "boom" {
		t.Errorf("stored %s %+v", store.slug, store.run)
	}

	for name, bend := range map[string]func(*machinev1.ReportMaintenanceRunRequest){
		"no run":       func(r *machinev1.ReportMaintenanceRunRequest) { r.Run = nil },
		"bad time":     func(r *machinev1.ReportMaintenanceRunRequest) { r.Run.StartedAt = "yesterday" },
		"bad status":   func(r *machinev1.ReportMaintenanceRunRequest) { r.Run.Status = "fine" },
		"bad run id":   func(r *machinev1.ReportMaintenanceRunRequest) { r.Run.RunId = "1" },
		"no start":     func(r *machinev1.ReportMaintenanceRunRequest) { r.Run.StartedAt = "" },
		"negative":     func(r *machinev1.ReportMaintenanceRunRequest) { r.Run.OrphanBytesFound = -1 },
		"neg in table": func(r *machinev1.ReportMaintenanceRunRequest) { r.Tables[0].BytesIn = -1 },
	} {
		req := maintenanceReport()
		bend(req)
		if _, err := srv.ReportMaintenanceRun(ctx, connect.NewRequest(req)); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: %v, want InvalidArgument", name, err)
		}
	}
}

func TestRegisterWorkspaceInternalRejectsAPublicMaintenanceServer(t *testing.T) {
	defer func() {
		if r := recover(); r == nil || !strings.Contains(fmt.Sprint(r), "MaintenanceReports must come from") {
			t.Fatalf("panic = %v, want the MaintenanceReports wiring panic", r)
		}
	}()
	RegisterWorkspaceInternal(http.NewServeMux(), WorkspaceInternalServers{
		Pipelines:          NewInternalPipelineServer(newTestPipelineService(), nil),
		Transformations:    NewInternalTransformationServer(nil),
		MaintenanceReports: &MaintenanceReportServer{},
	}, connect.WithInterceptors())
}

func TestMaintenanceStatusToPB_ListsOnlyProblemTables(t *testing.T) {
	started := time.Date(2026, 12, 26, 1, 17, 0, 0, time.UTC)
	run := workspace.MaintenanceRun{ID: "r", Status: "partial", StartedAt: started, OrphanBytesFound: 5}
	for i := range workspace.MaintenanceProblemsListed + 3 {
		run.Tables = append(run.Tables, workspace.MaintenanceTable{Name: fmt.Sprint("ns.bad", i), Compaction: "failed"})
	}
	run.Tables = append(run.Tables, workspace.MaintenanceTable{Name: "ns.fine", Compaction: "compacted"})
	pb := maintenanceStatusToPB(workspace.MaintenanceStatus{Runs: []workspace.MaintenanceRun{run}})
	r := pb.Runs[0]
	if r.Summary.StartedAt != "2026-12-26T01:17:00Z" || r.Summary.CompletedAt != "" || r.Summary.OrphanBytesFound != 5 ||
		len(r.ProblemTables) != workspace.MaintenanceProblemsListed || r.ProblemTablesOmitted != 3 {
		t.Errorf("run = %v", r)
	}
}
