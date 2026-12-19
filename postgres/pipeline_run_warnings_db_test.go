package postgres

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// A run's warnings survive both ways a report lands: as a new row, and as an
// update of a row the box worker wrote first (local-first recording). Gated
// on TEST_DATABASE_URL like the other store tests.
func TestPipelineRunWarnings(t *testing.T) {
	ctx := context.Background()
	fallback := []workspace.RunWarning{{
		Code:    "paginator_fallback",
		Message: "Resource users: no paginator was detected; only the first page was loaded.",
		Params:  map[string]string{"resource": "users"},
	}}

	t.Run("a row written before the column reads as no warnings", func(t *testing.T) {
		r, pipelineID := stuckFixture(t, "warnings-default")
		id := insertRunning(t, r, pipelineID, time.Minute, time.Minute)
		runs, err := r.ListRecentRuns(ctx, workspace.PipelineID(pipelineID), 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(runs) != 1 || runs[0].ID != id || runs[0].Warnings == nil || len(runs[0].Warnings) != 0 {
			t.Fatalf("runs = %+v, want one run with an empty, non-nil warnings list", runs)
		}
	})

	t.Run("create stores the warnings", func(t *testing.T) {
		r, pipelineID := stuckFixture(t, "warnings-create")
		run := &workspace.PipelineRun{PipelineID: workspace.PipelineID(pipelineID), Status: "success", Warnings: fallback}
		if err := r.CreatePipelineRun(ctx, run); err != nil {
			t.Fatal(err)
		}
		runs, err := r.ListRecentRuns(ctx, workspace.PipelineID(pipelineID), 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(runs) != 1 || !reflect.DeepEqual(runs[0].Warnings, fallback) {
			t.Fatalf("runs = %+v, want warnings %+v", runs, fallback)
		}
	})

	t.Run("an update of the worker's own row writes the warnings", func(t *testing.T) {
		r, pipelineID := stuckFixture(t, "warnings-update")
		id := insertRunning(t, r, pipelineID, time.Minute, time.Minute)
		run := &workspace.PipelineRun{ID: id, PipelineID: workspace.PipelineID(pipelineID), Status: "success", Warnings: fallback}
		if err := r.UpdatePipelineRun(ctx, run); err != nil {
			t.Fatal(err)
		}
		runs, err := r.ListRecentRuns(ctx, workspace.PipelineID(pipelineID), 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(runs) != 1 || !reflect.DeepEqual(runs[0].Warnings, fallback) {
			t.Fatalf("runs = %+v, want warnings %+v", runs, fallback)
		}

		// A later report replaces them; none stores an empty list, not NULL.
		run.Warnings = nil
		if err := r.UpdatePipelineRun(ctx, run); err != nil {
			t.Fatal(err)
		}
		var stored string
		if err := r.DB.QueryRow(`SELECT warnings::text FROM pipeline_runs WHERE id = $1`, id).Scan(&stored); err != nil {
			t.Fatal(err)
		}
		if stored != "[]" {
			t.Fatalf("stored warnings = %s, want []", stored)
		}
	})
}
