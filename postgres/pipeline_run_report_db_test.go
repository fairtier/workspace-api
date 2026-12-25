package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// A worker's late report of a pipeline deleted while it ran: orders is
// deleted (archived) and a new orders is created before the report arrives.
// By dlt_name the report lands in the deleted pipeline's history; by the
// name alone it is refused, because the run started before the new orders
// existed.
func TestReportPipelineRunAfterDeleteAndRecreate(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	r := &Repository{DB: db}
	ctx := context.Background()
	slug := fmt.Sprintf("report-%d", time.Now().UnixNano())
	t.Cleanup(func() { _, _ = db.Exec(`DELETE FROM pipelines WHERE customer_slug = $1`, slug) })
	create := func(t *testing.T) *workspace.Pipeline {
		t.Helper()
		now := time.Now()
		p := &workspace.Pipeline{CustomerSlug: slug, Name: "orders", DisplayName: "Orders", SourceType: "rest_api", SourceConfig: []byte(`{}`), SourceCredentials: []byte(`{}`), DatasetName: "raw", Enabled: true, CreatedAt: now, UpdatedAt: now}
		if err := r.CreatePipeline(ctx, p); err != nil {
			t.Fatal(err)
		}
		return p
	}
	svc := &workspace.PipelineService{Pipelines: r, Logger: slog.New(slog.DiscardHandler)}
	runs := func(t *testing.T, id workspace.PipelineID) int {
		t.Helper()
		got, err := r.ListRecentRuns(ctx, id, 10)
		if err != nil {
			t.Fatal(err)
		}
		return len(got)
	}

	old := create(t)
	started := time.Now()
	if err := r.ArchivePipeline(ctx, old.ID, time.Now()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond) // the new orders is created after the run started
	fresh := create(t)
	if fresh.DltName == old.DltName {
		t.Fatalf("the new orders took the archived one's dlt_name %s", old.DltName)
	}

	got, err := r.GetPipelineByDltName(ctx, slug, old.DltName)
	if err != nil || got.ID != old.ID || got.ArchivedAt == nil {
		t.Fatalf("by the archived dlt_name: %+v, %v", got, err)
	}
	if _, err := r.GetPipelineByDltName(ctx, "elsewhere", old.DltName); !errors.Is(err, workspace.ErrPipelineNotFound) {
		t.Fatalf("another workspace's dlt_name: err = %v", err)
	}

	report := func(run workspace.PipelineRun) error {
		run.Status = "success"
		run.StartedAt = &started
		return svc.ReportPipelineRun(ctx, slug, &run)
	}
	if err := report(workspace.PipelineRun{PipelineName: "orders", PipelineDltName: old.DltName}); err != nil {
		t.Fatalf("report by dlt_name: %v", err)
	}
	if err := report(workspace.PipelineRun{PipelineName: "orders"}); !errors.Is(err, workspace.ErrPipelineNotFound) {
		t.Fatalf("report by the name alone: err = %v", err)
	}
	if n := runs(t, old.ID); n != 1 {
		t.Fatalf("the deleted orders has %d runs, want 1", n)
	}
	if n := runs(t, fresh.ID); n != 0 {
		t.Fatalf("the new orders has %d runs, want none", n)
	}
	if err := svc.ReportPipelineRun(ctx, "elsewhere", &workspace.PipelineRun{PipelineDltName: old.DltName, Status: "success"}); !errors.Is(err, workspace.ErrPipelineNotFound) {
		t.Fatalf("another workspace's worker: err = %v", err)
	}
}
