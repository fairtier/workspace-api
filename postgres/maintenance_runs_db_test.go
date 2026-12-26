package postgres

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fairtier/workspace-api/workspace"
)

func maintenanceRun(started time.Time, status string) *workspace.MaintenanceRun {
	return &workspace.MaintenanceRun{
		ID:                 uuid.NewString(),
		Status:             status,
		StartedAt:          started,
		CompletedAt:        started.Add(40 * time.Minute),
		Version:            "0.14.0",
		OrphanSweepMode:    "dry-run",
		TablesScanned:      2,
		FilesCompactedIn:   12,
		FilesCompactedOut:  1,
		OrphanFilesFound:   40,
		OrphanBytesFound:   7 << 30,
		OrphanSweepRefused: 0,
		Tables: []workspace.MaintenanceTable{
			{Name: "raw.orders", Compaction: "compacted", Expiry: "expired", OrphanSweep: "orphans", FilesIn: 12, FilesOut: 1, OrphanBytes: 7 << 30},
			{Name: "raw.events", Compaction: "failed", Expiry: "nothing", OrphanSweep: "clean", ErrorMessage: "boom"},
		},
	}
}

// A report is stored by its run id, read back whole, replaced when it is sent
// again, never written over another workspace's run, and only the newest
// runs are kept.
func TestMaintenanceRuns_RecordListReplacePrune(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	r := &Repository{DB: db}
	ctx := context.Background()
	slug := fmt.Sprintf("maint-%d", time.Now().UnixNano())
	other := slug + "-other"
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM maintenance_runs WHERE customer_slug IN ($1, $2)`, slug, other)
	})
	base := time.Date(2026, 12, 1, 1, 17, 0, 0, time.UTC)

	if got, err := r.ListMaintenanceRuns(ctx, slug, 5); err != nil || len(got) != 0 {
		t.Fatalf("empty: %v, %v", got, err)
	}

	first := maintenanceRun(base, workspace.MaintenanceRunPartial)
	if err := r.RecordMaintenanceRun(ctx, slug, first, 3); err != nil {
		t.Fatal(err)
	}
	got, err := r.ListMaintenanceRuns(ctx, slug, 5)
	if err != nil || len(got) != 1 {
		t.Fatalf("list: %v, %v", got, err)
	}
	g := got[0]
	if g.ID != first.ID || g.Status != workspace.MaintenanceRunPartial || !g.StartedAt.Equal(base) ||
		!g.CompletedAt.Equal(first.CompletedAt) || g.ReceivedAt.IsZero() || g.Version != "0.14.0" ||
		g.OrphanBytesFound != 7<<30 || g.FilesCompactedIn != 12 || len(g.Tables) != 2 ||
		g.Tables[1].ErrorMessage != "boom" || g.Tables[0].OrphanBytes != 7<<30 {
		t.Errorf("read back = %+v", g)
	}

	// Resent (the job did not know it had landed): replaced, not doubled.
	again := *first
	again.Status = workspace.MaintenanceRunSuccess
	again.Tables = nil
	again.CompletedAt = time.Time{}
	if err := r.RecordMaintenanceRun(ctx, slug, &again, 3); err != nil {
		t.Fatal(err)
	}
	got, _ = r.ListMaintenanceRuns(ctx, slug, 5)
	if len(got) != 1 || got[0].Status != workspace.MaintenanceRunSuccess || len(got[0].Tables) != 0 || !got[0].CompletedAt.IsZero() {
		t.Errorf("after the resend = %+v", got)
	}

	// Another workspace's report under the same id writes nothing.
	stolen := *first
	stolen.Status = workspace.MaintenanceRunFailed
	if err := r.RecordMaintenanceRun(ctx, other, &stolen, 3); !errors.Is(err, workspace.ErrInvalidMaintenanceRun) {
		t.Errorf("same id from another workspace: %v", err)
	}
	if got, _ := r.ListMaintenanceRuns(ctx, other, 5); len(got) != 0 {
		t.Errorf("the other workspace has %v", got)
	}
	if got, _ := r.ListMaintenanceRuns(ctx, slug, 5); got[0].Status != workspace.MaintenanceRunSuccess {
		t.Errorf("the owner's run was changed: %+v", got[0])
	}

	// Four more nights with keep=3: the three newest stay, newest first. A
	// late report of an old night is pruned at once.
	for i := 1; i <= 4; i++ {
		if err := r.RecordMaintenanceRun(ctx, slug, maintenanceRun(base.AddDate(0, 0, i), workspace.MaintenanceRunSuccess), 3); err != nil {
			t.Fatal(err)
		}
	}
	late := maintenanceRun(base.AddDate(0, 0, -5), workspace.MaintenanceRunFailed)
	if err := r.RecordMaintenanceRun(ctx, slug, late, 3); err != nil {
		t.Fatal(err)
	}
	got, _ = r.ListMaintenanceRuns(ctx, slug, 10)
	if len(got) != 3 {
		t.Fatalf("kept %d runs", len(got))
	}
	for i, want := range []time.Time{base.AddDate(0, 0, 4), base.AddDate(0, 0, 3), base.AddDate(0, 0, 2)} {
		if !got[i].StartedAt.Equal(want) {
			t.Errorf("run %d started %s, want %s", i, got[i].StartedAt, want)
		}
	}
	if got, _ := r.ListMaintenanceRuns(ctx, slug, 2); len(got) != 2 {
		t.Errorf("limit 2 returned %d", len(got))
	}
}
