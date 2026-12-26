package workspace

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// memMaintenanceRuns is a MaintenanceRunStore in memory.
type memMaintenanceRuns struct {
	mu   sync.Mutex
	runs map[string][]MaintenanceRun // by slug, in arrival order
	err  error
}

func (m *memMaintenanceRuns) RecordMaintenanceRun(_ context.Context, slug string, run *MaintenanceRun, keep int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return m.err
	}
	if m.runs == nil {
		m.runs = map[string][]MaintenanceRun{}
	}
	runs := slices.DeleteFunc(m.runs[slug], func(r MaintenanceRun) bool { return r.ID == run.ID })
	runs = append(runs, *run)
	slices.SortFunc(runs, func(a, b MaintenanceRun) int { return b.StartedAt.Compare(a.StartedAt) })
	m.runs[slug] = runs[:min(keep, len(runs))]
	return nil
}

func (m *memMaintenanceRuns) ListMaintenanceRuns(_ context.Context, slug string, limit int) ([]MaintenanceRun, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return nil, m.err
	}
	runs := m.runs[slug]
	return slices.Clone(runs[:min(limit, len(runs))]), nil
}

func validRun() *MaintenanceRun {
	return &MaintenanceRun{
		ID:              "0193f7a0-0000-7000-8000-000000000001",
		Status:          MaintenanceRunSuccess,
		StartedAt:       machineNow.Add(-11 * time.Hour),
		CompletedAt:     machineNow.Add(-10 * time.Hour),
		OrphanSweepMode: "dry-run",
		TablesScanned:   2,
		Tables: []MaintenanceTable{
			{Name: "raw.orders", Compaction: "compacted", Expiry: "expired", OrphanSweep: "orphans", FilesIn: 12, FilesOut: 1},
			{Name: "raw.events", Compaction: "healthy", Expiry: "nothing", OrphanSweep: "clean"},
		},
	}
}

func TestNormalizeMaintenanceRun_RefusesWhatIsNotAReport(t *testing.T) {
	for name, bend := range map[string]func(*MaintenanceRun){
		"no run id":           func(r *MaintenanceRun) { r.ID = "" },
		"run id not uuid":     func(r *MaintenanceRun) { r.ID = "../../etc" },
		"unknown status":      func(r *MaintenanceRun) { r.Status = "ok" },
		"no start":            func(r *MaintenanceRun) { r.StartedAt = time.Time{} },
		"ends before":         func(r *MaintenanceRun) { r.CompletedAt = r.StartedAt.Add(-time.Second) },
		"unknown mode":        func(r *MaintenanceRun) { r.OrphanSweepMode = "armed" },
		"negative count":      func(r *MaintenanceRun) { r.OrphanBytesFound = -1 },
		"negative in a table": func(r *MaintenanceRun) { r.Tables[0].FilesIn = -3 },
		"started tomorrow":    func(r *MaintenanceRun) { r.StartedAt = time.Now().Add(24 * time.Hour) },
	} {
		t.Run(name, func(t *testing.T) {
			r := validRun()
			bend(r)
			if err := NormalizeMaintenanceRun(r); !errors.Is(err, ErrInvalidMaintenanceRun) {
				t.Errorf("err = %v, want ErrInvalidMaintenanceRun", err)
			}
		})
	}
	if err := NormalizeMaintenanceRun(validRun()); err != nil {
		t.Errorf("a valid report: %v", err)
	}
}

func TestNormalizeMaintenanceRun_CutsAndRedacts(t *testing.T) {
	r := validRun()
	r.ID = strings.ToUpper(r.ID)
	r.ErrorMessage = "catalog at https://svc:hunter2@lakekeeper.example.test/v1\nrefused: " + strings.Repeat("x", 2000)
	r.Tables[1].ErrorMessage = "GET http://key:secret@bucket.example.test/x failed"
	r.Tables[1].Name = "raw.\nevents"
	for i := range 1100 {
		r.Tables = append(r.Tables, MaintenanceTable{Name: "ns.t" + strings.Repeat("0", i%3)})
	}
	if err := NormalizeMaintenanceRun(r); err != nil {
		t.Fatal(err)
	}
	if r.ID != strings.ToLower(r.ID) {
		t.Errorf("id not canonical: %s", r.ID)
	}
	if strings.Contains(r.ErrorMessage, "hunter2") || strings.Contains(r.ErrorMessage, "\n") ||
		len([]rune(r.ErrorMessage)) > maintenanceErrorMaxLen || !strings.Contains(r.ErrorMessage, "https://[redacted]@lakekeeper") {
		t.Errorf("error = %q", r.ErrorMessage)
	}
	if strings.Contains(r.Tables[1].ErrorMessage, "secret") || r.Tables[1].Name != "raw. events" {
		t.Errorf("table = %+v", r.Tables[1])
	}
	if len(r.Tables) != maintenanceMaxTables || r.TablesOmitted != 1102-maintenanceMaxTables {
		t.Errorf("%d tables kept, %d omitted", len(r.Tables), r.TablesOmitted)
	}
}

func TestMaintenanceTable_Problem(t *testing.T) {
	for _, tc := range []struct {
		t    MaintenanceTable
		want bool
	}{
		{MaintenanceTable{Compaction: "compacted", Expiry: "expired", OrphanSweep: "swept"}, false},
		{MaintenanceTable{Compaction: "skipped", Expiry: "nothing", OrphanSweep: "orphans"}, false},
		// Contention is normal; the next run retries it.
		{MaintenanceTable{Compaction: "conflict", Expiry: "conflict"}, false},
		{MaintenanceTable{Compaction: "failed"}, true},
		{MaintenanceTable{Compaction: "unsupported"}, true},
		{MaintenanceTable{Expiry: "failed"}, true},
		// The sweep's "skipped" is a refusal.
		{MaintenanceTable{OrphanSweep: "skipped"}, true},
		{MaintenanceTable{ErrorMessage: "load failed"}, true},
	} {
		if got := tc.t.Problem(); got != tc.want {
			t.Errorf("%+v: Problem() = %v", tc.t, got)
		}
	}
}

func TestMaintenanceReportService_StoresUnderTheCallersWorkspace(t *testing.T) {
	store := &memMaintenanceRuns{}
	svc := &MaintenanceReportService{Runs: store}
	ctx := context.Background()
	run := validRun()
	if err := svc.ReportMaintenanceRun(ctx, "acme", run); err != nil {
		t.Fatal(err)
	}
	// Sent again (the job was not sure it arrived): replaced, not doubled.
	again := validRun()
	again.Status = MaintenanceRunPartial
	if err := svc.ReportMaintenanceRun(ctx, "acme", again); err != nil {
		t.Fatal(err)
	}
	got, _ := store.ListMaintenanceRuns(ctx, "acme", 10)
	if len(got) != 1 || got[0].Status != MaintenanceRunPartial {
		t.Errorf("runs = %+v", got)
	}
	bad := validRun()
	bad.Status = "great"
	if err := svc.ReportMaintenanceRun(ctx, "acme", bad); !errors.Is(err, ErrInvalidMaintenanceRun) {
		t.Errorf("bad report: %v", err)
	}
}

func runAt(hoursAgo int, status string, orphanMiB int64) MaintenanceRun {
	started := machineNow.Add(-time.Duration(hoursAgo) * time.Hour)
	return MaintenanceRun{
		ID: fmt.Sprintf("0193f7a0-0000-7000-8000-%012d", hoursAgo), Status: status,
		StartedAt: started, CompletedAt: started.Add(time.Hour),
		OrphanSweepMode: "dry-run", OrphanBytesFound: orphanMiB << 20,
	}
}

func TestMachineStatus_MaintenanceAttention(t *testing.T) {
	failed := runAt(10, MaintenanceRunFailed, 0)
	failed.ErrorMessage = "the catalog did not answer"
	partial := runAt(10, MaintenanceRunPartial, 0)
	partial.OperationsFailed = 2
	partial.Tables = []MaintenanceTable{
		{Name: "raw.orders", Compaction: "failed", ErrorMessage: "boom"},
		{Name: "raw.events", Compaction: "unsupported"},
		{Name: "raw.users", Compaction: "compacted"},
	}
	for _, tc := range []struct {
		name string
		runs []MaintenanceRun
		want []string
	}{
		{"no reports", nil, nil},
		{"all well", []MaintenanceRun{runAt(10, MaintenanceRunSuccess, 500), runAt(34, MaintenanceRunSuccess, 500)}, nil},
		{"failed", []MaintenanceRun{failed}, []string{"maintenance: the last run (started 2026-12-26T02:00:00Z) failed: the catalog did not answer"}},
		{"partial", []MaintenanceRun{partial}, []string{"maintenance: the last run (started 2026-12-26T02:00:00Z) had 2 failed operation(s) on raw.orders"}},
		{"an older failure is history", []MaintenanceRun{runAt(10, MaintenanceRunSuccess, 0), failed}, nil},
		{
			"orphans keep growing",
			[]MaintenanceRun{runAt(10, MaintenanceRunSuccess, 900), runAt(34, MaintenanceRunSuccess, 700), runAt(58, MaintenanceRunSuccess, 500)},
			[]string{"maintenance: unreferenced files in the bucket grew from 500 MiB to 900 MiB over the last 3 runs (the orphan sweep only counts them: it is in dry-run mode)"},
		},
		{
			"growth too small to matter",
			[]MaintenanceRun{runAt(10, MaintenanceRunSuccess, 5030), runAt(34, MaintenanceRunSuccess, 5010), runAt(58, MaintenanceRunSuccess, 5000)},
			nil,
		},
		{
			"not every run grew",
			[]MaintenanceRun{runAt(10, MaintenanceRunSuccess, 900), runAt(34, MaintenanceRunSuccess, 400), runAt(58, MaintenanceRunSuccess, 500)},
			nil,
		},
		{
			"two runs are not a trend",
			[]MaintenanceRun{runAt(10, MaintenanceRunSuccess, 900), runAt(34, MaintenanceRunSuccess, 500)},
			nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := MaintenanceStatus{Runs: tc.runs}.attention()
			if !slices.Equal(got, tc.want) {
				t.Errorf("attention = %q\nwant        %q", got, tc.want)
			}
		})
	}

	// A refused table reports zero orphans: no evidence of a trend.
	refused := runAt(34, MaintenanceRunSuccess, 700)
	refused.OrphanSweepRefused = 1
	if got := (MaintenanceStatus{Runs: []MaintenanceRun{runAt(10, MaintenanceRunSuccess, 900), refused, runAt(58, MaintenanceRunSuccess, 500)}}).orphanGrowth(); got != "" {
		t.Errorf("growth across a refused sweep: %q", got)
	}
	// Nor does a run whose sweep failed on a table.
	missed := runAt(34, MaintenanceRunPartial, 700)
	missed.Tables = []MaintenanceTable{{Name: "raw.big", OrphanSweep: "failed"}}
	if got := (MaintenanceStatus{Runs: []MaintenanceRun{runAt(10, MaintenanceRunSuccess, 900), missed, runAt(58, MaintenanceRunSuccess, 500)}}).orphanGrowth(); got != "" {
		t.Errorf("growth across a failed sweep: %q", got)
	}
	// Armed and still growing says so.
	armed := []MaintenanceRun{runAt(10, MaintenanceRunSuccess, 900), runAt(34, MaintenanceRunSuccess, 700), runAt(58, MaintenanceRunSuccess, 500)}
	for i := range armed {
		armed[i].OrphanSweepMode = "delete"
	}
	if got := (MaintenanceStatus{Runs: armed}).orphanGrowth(); !strings.Contains(got, "deletes them, but not as fast") {
		t.Errorf("armed growth: %q", got)
	}
}

func TestMachineStatus_ReadsMaintenanceRuns(t *testing.T) {
	store := &memMaintenanceRuns{}
	ctx := context.Background()
	for i := range 7 {
		r := runAt(10+24*i, MaintenanceRunSuccess, 100)
		r.ID = "0193f7a0-0000-7000-8000-00000000000" + string(rune('0'+i))
		if err := store.RecordMaintenanceRun(ctx, "acme", &r, MaintenanceRunsKept); err != nil {
			t.Fatal(err)
		}
	}
	svc := &MachineStatusService{
		Workspaces:      &StaticResolver{Workspace: Workspace{Slug: "acme", CasdoorOrg: "customer-acme"}},
		MaintenanceRuns: store,
		Now:             func() time.Time { return machineNow },
	}
	st, err := svc.GetMachineStatus(ctx, "customer-acme/alice")
	if err != nil {
		t.Fatal(err)
	}
	if st.Maintenance.UnknownReason != "" || len(st.Maintenance.Runs) != machineMaintenanceRuns ||
		!st.Maintenance.Runs[0].StartedAt.Equal(machineNow.Add(-10*time.Hour)) {
		t.Errorf("maintenance = %+v", st.Maintenance)
	}

	// No store: unknown, not an error. A failing store: unavailable.
	svc = &MachineStatusService{Workspaces: svc.Workspaces}
	st, _ = svc.GetMachineStatus(ctx, "customer-acme/alice")
	if st.Maintenance.UnknownReason != unknownNotConfigured {
		t.Errorf("no store: %+v", st.Maintenance)
	}
	svc = &MachineStatusService{Workspaces: svc.Workspaces, MaintenanceRuns: &memMaintenanceRuns{err: errors.New("db down")}}
	st, _ = svc.GetMachineStatus(ctx, "customer-acme/alice")
	if st.Maintenance.UnknownReason != unknownUnavailable || len(st.Attention) != 0 {
		t.Errorf("failing store: %+v", st.Maintenance)
	}
}
