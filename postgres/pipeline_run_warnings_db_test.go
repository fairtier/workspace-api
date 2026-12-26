package postgres

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"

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

	t.Run("the list carries the latest run's warnings, and only its", func(t *testing.T) {
		fx := newWorkflowDBFixture(t)
		listed := func() workspace.Pipeline {
			t.Helper()
			ps, err := fx.repo.ListPipelinesByCustomer(ctx, fx.slug)
			if err != nil {
				t.Fatal(err)
			}
			for _, p := range ps {
				if p.ID == fx.pipe {
					return p
				}
			}
			t.Fatalf("pipeline %s not listed", fx.pipe)
			return workspace.Pipeline{}
		}
		if p := listed(); p.LastRunWarnings != nil {
			t.Fatalf("never run: LastRunWarnings = %+v, want nil", p.LastRunWarnings)
		}
		warned := &workspace.PipelineRun{PipelineID: fx.pipe, Status: "success", Warnings: fallback}
		if err := fx.repo.CreatePipelineRun(ctx, warned); err != nil {
			t.Fatal(err)
		}
		if p := listed(); p.LastRunStatus != "success" || !reflect.DeepEqual(p.LastRunWarnings, fallback) {
			t.Fatalf("listed = %q %+v, want success with %+v", p.LastRunStatus, p.LastRunWarnings, fallback)
		}
		// created_at orders the runs; a clean run after it clears the list's.
		clean := &workspace.PipelineRun{PipelineID: fx.pipe, Status: "success", CreatedAt: time.Now().Add(time.Second)}
		if err := fx.repo.CreatePipelineRun(ctx, clean); err != nil {
			t.Fatal(err)
		}
		if p := listed(); len(p.LastRunWarnings) != 0 {
			t.Fatalf("after a clean run: LastRunWarnings = %+v, want none", p.LastRunWarnings)
		}
	})

	t.Run("a workflow step run reads its pipeline run's warnings", func(t *testing.T) {
		fx := newWorkflowDBFixture(t)
		w := fx.createWorkflow(t, "nightly",
			workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe)),
			workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe2)),
			workspace.NewWorkflowStep(workspace.StepKindTransformation, string(fx.tr)))
		warned := &workspace.PipelineRun{PipelineID: fx.pipe, Status: "success", Warnings: fallback}
		if err := fx.repo.CreatePipelineRun(ctx, warned); err != nil {
			t.Fatal(err)
		}
		clean := &workspace.PipelineRun{PipelineID: fx.pipe2, Status: "success"}
		if err := fx.repo.CreatePipelineRun(ctx, clean); err != nil {
			t.Fatal(err)
		}
		run := &workspace.WorkflowRun{ID: uuid.NewString(), WorkflowID: w.ID, Status: "success", StepRuns: []workspace.WorkflowStepRun{
			{Position: 0, Kind: workspace.StepKindPipeline, RefID: string(fx.pipe), Name: "orders", Status: "success", PipelineRunID: warned.ID},
			{Position: 1, Kind: workspace.StepKindPipeline, RefID: string(fx.pipe2), Name: "customers", Status: "success", PipelineRunID: clean.ID},
			{Position: 2, Kind: workspace.StepKindTransformation, RefID: string(fx.tr), Name: "marts", Status: "success", TransformationRunID: uuid.NewString()},
		}}
		if _, err := fx.repo.UpsertWorkflowRun(ctx, run); err != nil {
			t.Fatal(err)
		}
		runs, err := fx.repo.ListWorkflowRuns(ctx, w.ID, 10, nil)
		if err != nil || len(runs) != 1 || len(runs[0].StepRuns) != 3 {
			t.Fatalf("runs = %+v, %v", runs, err)
		}
		srs := runs[0].StepRuns
		if !reflect.DeepEqual(srs[0].Warnings, fallback) {
			t.Errorf("step 1 warnings = %+v, want %+v", srs[0].Warnings, fallback)
		}
		if len(srs[1].Warnings) != 0 || len(srs[2].Warnings) != 0 {
			t.Errorf("steps 2 and 3 warnings = %+v / %+v, want none", srs[1].Warnings, srs[2].Warnings)
		}
	})

	t.Run("a step run naming another pipeline's run is refused, and never read as the step's", func(t *testing.T) {
		fx := newWorkflowDBFixture(t)
		w := fx.createWorkflow(t, "nightly",
			workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe)),
			workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe2)))
		other := &workspace.PipelineRun{PipelineID: fx.pipe2, Status: "success", Warnings: fallback}
		if err := fx.repo.CreatePipelineRun(ctx, other); err != nil {
			t.Fatal(err)
		}
		runID := uuid.NewString()
		_, err := fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: runID, WorkflowID: w.ID, Status: "success", StepRuns: []workspace.WorkflowStepRun{
			{Position: 0, Kind: workspace.StepKindPipeline, RefID: string(fx.pipe), Name: "orders", Status: "success", PipelineRunID: other.ID},
		}})
		var invalid *workspace.ErrInvalidWorkflow
		if !errors.As(err, &invalid) || invalid.Field != "step_runs[0].pipeline_run_id" {
			t.Fatalf("err = %v, want an invalid step_runs[0].pipeline_run_id", err)
		}
		var n int
		if err := fx.repo.DB.QueryRow(`SELECT count(*) FROM workflow_runs WHERE id = $1`, runID).Scan(&n); err != nil || n != 0 {
			t.Fatalf("the refused report wrote %d runs (%v)", n, err)
		}

		// A run not recorded yet passes: the worker reports it in no fixed
		// order. Recorded later as another pipeline's, it still never shows.
		late := uuid.NewString()
		if _, err := fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: runID, WorkflowID: w.ID, Status: "success", StepRuns: []workspace.WorkflowStepRun{
			{Position: 0, Kind: workspace.StepKindPipeline, RefID: string(fx.pipe), Name: "orders", Status: "success", PipelineRunID: late},
		}}); err != nil {
			t.Fatalf("a run not recorded yet: %v", err)
		}
		if err := fx.repo.CreatePipelineRun(ctx, &workspace.PipelineRun{ID: late, PipelineID: fx.pipe2, Status: "success", Warnings: fallback}); err != nil {
			t.Fatal(err)
		}
		runs, err := fx.repo.ListWorkflowRuns(ctx, w.ID, 10, nil)
		if err != nil || len(runs) != 1 || len(runs[0].StepRuns) != 1 {
			t.Fatalf("runs = %+v, %v", runs, err)
		}
		if sr := runs[0].StepRuns[0]; sr.Warnings != nil || sr.PipelineRunID != "" {
			t.Errorf("step = warnings %+v, pipeline_run_id %q; want neither: the run is another pipeline's", sr.Warnings, sr.PipelineRunID)
		}
		listed, err := fx.repo.ListWorkflowsByCustomer(ctx, fx.slug)
		if err != nil || len(listed) != 1 || listed[0].LastRunWarnedSteps != 0 {
			t.Errorf("listed = %+v, %v; want no warned steps", listed, err)
		}
	})

	t.Run("the workflow list summarises its latest run's warned steps", func(t *testing.T) {
		fx := newWorkflowDBFixture(t)
		w := fx.createWorkflow(t, "nightly",
			workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe)),
			workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe2)),
			workspace.NewWorkflowStep(workspace.StepKindTransformation, string(fx.tr)))
		listed := func() workspace.Workflow {
			t.Helper()
			ws, err := fx.repo.ListWorkflowsByCustomer(ctx, fx.slug)
			if err != nil || len(ws) != 1 {
				t.Fatalf("list = %+v, %v", ws, err)
			}
			return ws[0]
		}
		if got := listed(); got.LastRunWarnedSteps != 0 || got.LastRunWarningCodes != nil {
			t.Fatalf("never run: %d %q", got.LastRunWarnedSteps, got.LastRunWarningCodes)
		}
		report := func(at time.Time, warned bool) {
			t.Helper()
			var ws []workspace.RunWarning
			if warned {
				ws = []workspace.RunWarning{fallback[0], {Code: "schema_drift", Message: "m"}}
			}
			a := &workspace.PipelineRun{PipelineID: fx.pipe, Status: "success", Warnings: ws, CreatedAt: at}
			b := &workspace.PipelineRun{PipelineID: fx.pipe2, Status: "success", Warnings: ws[:min(len(ws), 1)], CreatedAt: at}
			for _, r := range []*workspace.PipelineRun{a, b} {
				if err := fx.repo.CreatePipelineRun(ctx, r); err != nil {
					t.Fatal(err)
				}
			}
			run := &workspace.WorkflowRun{ID: uuid.NewString(), WorkflowID: w.ID, Status: "success", CreatedAt: at}
			if err := fx.repo.CreateWorkflowRun(ctx, run); err != nil {
				t.Fatal(err)
			}
			run.StepRuns = []workspace.WorkflowStepRun{
				{Position: 0, Kind: workspace.StepKindPipeline, RefID: string(fx.pipe), Name: "orders", Status: "success", PipelineRunID: a.ID},
				{Position: 1, Kind: workspace.StepKindPipeline, RefID: string(fx.pipe2), Name: "customers", Status: "success", PipelineRunID: b.ID},
				{Position: 2, Kind: workspace.StepKindTransformation, RefID: string(fx.tr), Name: "marts", Status: "success", TransformationRunID: uuid.NewString()},
			}
			if _, err := fx.repo.UpsertWorkflowRun(ctx, run); err != nil {
				t.Fatal(err)
			}
		}
		now := time.Now()
		report(now.Add(-time.Hour), true)
		if got := listed(); got.LastRunWarnedSteps != 2 || !reflect.DeepEqual(got.LastRunWarningCodes, []string{"paginator_fallback", "schema_drift"}) {
			t.Fatalf("warned run: %d %q", got.LastRunWarnedSteps, got.LastRunWarningCodes)
		}
		// Only the latest run counts: a clean one after it clears the summary.
		report(now, false)
		if got := listed(); got.LastRunWarnedSteps != 0 || got.LastRunWarningCodes != nil {
			t.Fatalf("after a clean run: %d %q", got.LastRunWarnedSteps, got.LastRunWarningCodes)
		}
		// The worker's poll has no use for it and reads none.
		enabled, err := fx.repo.GetEnabledWorkflows(ctx, fx.slug)
		if err != nil || len(enabled) != 1 || enabled[0].LastRunWarnedSteps != 0 {
			t.Fatalf("enabled = %+v, %v", enabled, err)
		}
	})
}
