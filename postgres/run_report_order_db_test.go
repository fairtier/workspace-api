package postgres

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fairtier/workspace-api/workspace"
)

// Reports and the stuck-run sweep arrive in no fixed order. Against real
// Postgres (TEST_DATABASE_URL): the workflow sweep fails only what is still
// running and still stale when it writes, and a late progress report never
// moves a finished run back.

// betweenListAndWrite runs hook once, right after the sweep has listed the
// running runs and before it writes any of them.
type betweenListAndWrite struct {
	*Repository
	hook func()
}

func (b *betweenListAndWrite) ListRunningWorkflowRuns(ctx context.Context, slug string) ([]workspace.WorkflowRun, error) {
	runs, err := b.Repository.ListRunningWorkflowRuns(ctx, slug)
	if b.hook != nil {
		b.hook()
		b.hook = nil
	}
	return runs, err
}

func workflowRunRow(t *testing.T, r *Repository, id string) (status, errMsg string, failureAnnounced bool) {
	t.Helper()
	if err := r.DB.QueryRow(`SELECT status, error_message, failure_announced_at IS NOT NULL FROM workflow_runs WHERE id = $1`, id).
		Scan(&status, &errMsg, &failureAnnounced); err != nil {
		t.Fatalf("read workflow run: %v", err)
	}
	return status, errMsg, failureAnnounced
}

// A success reported after the sweep listed a stale run, before it wrote: the
// run stays a success, and no failure is announced. Before, the sweep upserted
// its failed copy over it until the worker's next report.
func TestWorkflowSweep_KeepsASuccessReportedAfterTheList(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()
	w := fx.createWorkflow(t, "keep-success", workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe)))
	sinks := &countingSinks{}
	quiet := slog.New(slog.DiscardHandler)
	store := &betweenListAndWrite{Repository: fx.repo}
	svc := &workspace.WorkflowService{Workflows: store, Notifications: sinks, Alerts: sinks, Logger: quiet}

	runID := uuid.NewString()
	started := time.Now().Add(-9 * time.Hour)
	step := workspace.WorkflowStepRun{Position: 0, Kind: workspace.StepKindPipeline, RefID: string(fx.pipe), Name: "orders", Status: workspace.RunStatusRunning, StartedAt: &started}
	if err := svc.ReportWorkflowRun(ctx, fx.slug, &workspace.WorkflowRun{
		ID: runID, WorkflowID: w.ID, Status: workspace.RunStatusRunning, StartedAt: &started,
		StepRuns: []workspace.WorkflowStepRun{step},
	}); err != nil {
		t.Fatal(err)
	}

	store.hook = func() {
		done := time.Now()
		step := step
		step.Status, step.CompletedAt = workspace.RunStatusSuccess, &done
		if err := svc.ReportWorkflowRun(ctx, fx.slug, &workspace.WorkflowRun{
			ID: runID, WorkflowID: w.ID, Status: workspace.RunStatusSuccess, StartedAt: &started, CompletedAt: &done,
			StepRuns: []workspace.WorkflowStepRun{step},
		}); err != nil {
			t.Errorf("success report: %v", err)
		}
	}
	n, err := svc.SweepStuckRuns(ctx, fx.slug, workspace.WorkflowStuckPolicy{StepTimeout: 8 * time.Hour})
	if err != nil || n != 0 {
		t.Fatalf("SweepStuckRuns = %d, %v; want 0", n, err)
	}
	if status, msg, _ := workflowRunRow(t, fx.repo, runID); status != workspace.RunStatusSuccess || msg != "" {
		t.Fatalf("run = %s %q; want the reported success kept", status, msg)
	}
	var stepStatus string
	if err := fx.repo.DB.QueryRow(`SELECT status FROM workflow_step_runs WHERE workflow_run_id = $1 AND position = 0`, runID).Scan(&stepStatus); err != nil {
		t.Fatal(err)
	}
	if stepStatus != workspace.RunStatusSuccess {
		t.Fatalf("step = %s; want success", stepStatus)
	}
	sinks.want(t, "success after the list", 0, 0)
}

// A run still running but no longer stale when the sweep writes (its next
// step started after the list) is kept too: staleness is judged again on the
// row under its lock.
func TestWorkflowSweep_KeepsARunThatMovedOnAfterTheList(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()
	w := fx.createWorkflow(t, "moved-on",
		workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe)),
		workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe2)))
	sinks := &countingSinks{}
	store := &betweenListAndWrite{Repository: fx.repo}
	svc := &workspace.WorkflowService{Workflows: store, Notifications: sinks, Alerts: sinks, Logger: slog.New(slog.DiscardHandler)}

	runID := uuid.NewString()
	started := time.Now().Add(-9 * time.Hour)
	first := workspace.WorkflowStepRun{Position: 0, Kind: workspace.StepKindPipeline, RefID: string(fx.pipe), Name: "orders", Status: workspace.RunStatusRunning, StartedAt: &started}
	if err := svc.ReportWorkflowRun(ctx, fx.slug, &workspace.WorkflowRun{
		ID: runID, WorkflowID: w.ID, Status: workspace.RunStatusRunning, StartedAt: &started,
		StepRuns: []workspace.WorkflowStepRun{first},
	}); err != nil {
		t.Fatal(err)
	}
	store.hook = func() {
		now := time.Now()
		done := first
		done.Status, done.CompletedAt = workspace.RunStatusSuccess, &now
		next := workspace.WorkflowStepRun{Position: 1, Kind: workspace.StepKindPipeline, RefID: string(fx.pipe2), Name: "customers", Status: workspace.RunStatusRunning, StartedAt: &now}
		if err := svc.ReportWorkflowRun(ctx, fx.slug, &workspace.WorkflowRun{
			ID: runID, WorkflowID: w.ID, Status: workspace.RunStatusRunning, StartedAt: &started,
			StepRuns: []workspace.WorkflowStepRun{done, next},
		}); err != nil {
			t.Errorf("step report: %v", err)
		}
	}
	if n, err := svc.SweepStuckRuns(ctx, fx.slug, workspace.WorkflowStuckPolicy{StepTimeout: 8 * time.Hour}); err != nil || n != 0 {
		t.Fatalf("SweepStuckRuns = %d, %v; want 0", n, err)
	}
	if status, _, _ := workflowRunRow(t, fx.repo, runID); status != workspace.RunStatusRunning {
		t.Fatalf("run = %s; want running", status)
	}

	// Still stuck when it writes: failed, its running step failed, and
	// announced once.
	if n, err := svc.SweepStuckRuns(ctx, fx.slug, workspace.WorkflowStuckPolicy{StepTimeout: time.Nanosecond}); err != nil || n != 1 {
		t.Fatalf("SweepStuckRuns = %d, %v; want 1", n, err)
	}
	if status, _, announced := workflowRunRow(t, fx.repo, runID); status != workspace.RunStatusFailed || !announced {
		t.Fatalf("run = %s (announced %v); want failed and claimed", status, announced)
	}
	sinks.want(t, "stuck at the write", 1, 1)
}

// A failed report, then a late "running" one (a progress report resent after
// the final one): the run stays failed, so the failed report's claim still
// finds it. Before, the late report moved the run back to running and the
// claim found nothing, leaving the failure unannounced until the sweep.
func TestLateRunningReport_DoesNotReopenAFinishedRun(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()
	sinks := &countingSinks{}
	quiet := slog.New(slog.DiscardHandler)
	pipelines := &workspace.PipelineService{Pipelines: fx.repo, Notifications: sinks, Alerts: sinks, Logger: quiet}
	transformations := &workspace.TransformationService{Transformations: fx.repo, Notifications: sinks, Alerts: sinks, Logger: quiet}
	workflows := &workspace.WorkflowService{Workflows: fx.repo, Notifications: sinks, Alerts: sinks, Logger: quiet}

	t.Run("pipeline", func(t *testing.T) {
		id := insertRunning(t, fx.repo, string(fx.pipe), time.Minute, time.Minute)
		done := time.Now()
		if err := fx.repo.UpdatePipelineRun(ctx, &workspace.PipelineRun{ID: id, PipelineID: fx.pipe, Status: "failed", CompletedAt: &done, ErrorMessage: "source down"}); err != nil {
			t.Fatal(err)
		}
		late := &workspace.PipelineRun{ID: id, PipelineID: fx.pipe, Status: "running", RowsLoaded: 7}
		if err := fx.repo.UpdatePipelineRun(ctx, late); !errors.Is(err, workspace.ErrRunFinished) {
			t.Fatalf("late running update = %v; want ErrRunFinished", err)
		}
		if err := pipelines.ReportPipelineRun(ctx, fx.slug, late); err != nil {
			t.Fatalf("late running report = %v; want it dropped without an error", err)
		}
		var status, msg string
		var rows int64
		if err := fx.repo.DB.QueryRow(`SELECT status, error_message, rows_loaded FROM pipeline_runs WHERE id = $1`, id).Scan(&status, &msg, &rows); err != nil {
			t.Fatal(err)
		}
		if status != "failed" || msg != "source down" || rows != 0 {
			t.Fatalf("run = %s %q rows %d; want the failure untouched", status, msg, rows)
		}
		if first, err := fx.repo.ClaimPipelineRunFailure(ctx, id); err != nil || !first {
			t.Fatalf("claim after the late report = %v, %v; want true", first, err)
		}
		// A run the pipeline has no row of is still not found.
		if err := fx.repo.UpdatePipelineRun(ctx, &workspace.PipelineRun{ID: uuid.NewString(), PipelineID: fx.pipe, Status: "running"}); !errors.Is(err, workspace.ErrPipelineRunNotFound) {
			t.Fatalf("unknown run = %v; want ErrPipelineRunNotFound", err)
		}
		// Nor is another pipeline's run reachable through this one.
		if err := fx.repo.UpdatePipelineRun(ctx, &workspace.PipelineRun{ID: id, PipelineID: fx.pipe2, Status: "running"}); !errors.Is(err, workspace.ErrPipelineRunNotFound) {
			t.Fatalf("run of another pipeline = %v; want ErrPipelineRunNotFound", err)
		}
		// A success is not reopened either.
		ok := insertRunning(t, fx.repo, string(fx.pipe), time.Minute, time.Minute)
		if err := fx.repo.UpdatePipelineRun(ctx, &workspace.PipelineRun{ID: ok, PipelineID: fx.pipe, Status: "success", CompletedAt: &done}); err != nil {
			t.Fatal(err)
		}
		if err := fx.repo.UpdatePipelineRun(ctx, &workspace.PipelineRun{ID: ok, PipelineID: fx.pipe, Status: "pending"}); !errors.Is(err, workspace.ErrRunFinished) {
			t.Fatalf("late pending update = %v; want ErrRunFinished", err)
		}
		if s := runStatus(t, fx.repo, ok); s != "success" {
			t.Fatalf("success reopened as %s", s)
		}
	})

	t.Run("transformation", func(t *testing.T) {
		id := insertRunningTransformation(t, fx.repo, fx.tr, time.Minute, time.Minute)
		done := time.Now()
		if err := fx.repo.UpdateTransformationRun(ctx, &workspace.TransformationRun{ID: id, TransformationID: fx.tr, Status: "failed", CompletedAt: &done, ErrorMessage: "dbt failed"}); err != nil {
			t.Fatal(err)
		}
		late := &workspace.TransformationRun{ID: id, TransformationID: fx.tr, Status: "running"}
		if err := fx.repo.UpdateTransformationRun(ctx, late); !errors.Is(err, workspace.ErrRunFinished) {
			t.Fatalf("late running update = %v; want ErrRunFinished", err)
		}
		if err := transformations.ReportTransformationRun(ctx, fx.slug, late); err != nil {
			t.Fatalf("late running report = %v; want it dropped without an error", err)
		}
		if status, msg := transformationRunStatus(t, fx.repo, id); status != "failed" || msg != "dbt failed" {
			t.Fatalf("run = %s %q; want the failure untouched", status, msg)
		}
		if first, err := fx.repo.ClaimTransformationRunFailure(ctx, id); err != nil || !first {
			t.Fatalf("claim after the late report = %v, %v; want true", first, err)
		}
		if err := fx.repo.UpdateTransformationRun(ctx, &workspace.TransformationRun{ID: uuid.NewString(), TransformationID: fx.tr, Status: "running"}); !errors.Is(err, workspace.ErrTransformationRunNotFound) {
			t.Fatalf("unknown run = %v; want ErrTransformationRunNotFound", err)
		}
	})

	t.Run("workflow", func(t *testing.T) {
		w := fx.createWorkflow(t, "late-running", workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe)))
		id := uuid.NewString()
		done := time.Now()
		failedStep := workspace.WorkflowStepRun{Position: 0, Kind: workspace.StepKindPipeline, RefID: string(fx.pipe), Name: "orders", Status: workspace.RunStatusFailed, CompletedAt: &done, ErrorMessage: "source down"}
		if err := fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{
			ID: id, WorkflowID: w.ID, Status: workspace.RunStatusFailed, CompletedAt: &done, ErrorMessage: "source down",
			StepRuns: []workspace.WorkflowStepRun{failedStep},
		}); err != nil {
			t.Fatal(err)
		}
		runningStep := failedStep
		runningStep.Status, runningStep.CompletedAt, runningStep.ErrorMessage = workspace.RunStatusRunning, nil, ""
		late := &workspace.WorkflowRun{ID: id, WorkflowID: w.ID, Status: workspace.RunStatusRunning, StepRuns: []workspace.WorkflowStepRun{runningStep}}
		if err := fx.repo.UpsertWorkflowRun(ctx, late); !errors.Is(err, workspace.ErrRunFinished) {
			t.Fatalf("late running upsert = %v; want ErrRunFinished", err)
		}
		if err := workflows.ReportWorkflowRun(ctx, fx.slug, late); err != nil {
			t.Fatalf("late running report = %v; want it dropped without an error", err)
		}
		if status, msg, _ := workflowRunRow(t, fx.repo, id); status != workspace.RunStatusFailed || msg != "source down" {
			t.Fatalf("run = %s %q; want the failure untouched", status, msg)
		}
		var stepStatus string
		if err := fx.repo.DB.QueryRow(`SELECT status FROM workflow_step_runs WHERE workflow_run_id = $1 AND position = 0`, id).Scan(&stepStatus); err != nil {
			t.Fatal(err)
		}
		if stepStatus != workspace.RunStatusFailed {
			t.Fatalf("step = %s; want its failure untouched", stepStatus)
		}
		if first, err := fx.repo.ClaimWorkflowRunFailure(ctx, id); err != nil || !first {
			t.Fatalf("claim after the late report = %v, %v; want true", first, err)
		}
		// A finished run still takes a final report (the sweep's guess
		// corrected by the real outcome).
		if err := fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: id, WorkflowID: w.ID, Status: workspace.RunStatusSuccess, CompletedAt: &done}); err != nil {
			t.Fatalf("final report over a failure: %v", err)
		}
		// And a run of another workflow is still refused as not found.
		other := fx.createWorkflow(t, "other", workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe)))
		if err := fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: id, WorkflowID: other.ID, Status: workspace.RunStatusRunning}); !errors.Is(err, workspace.ErrWorkflowRunNotFound) {
			t.Fatalf("run moved to another workflow = %v; want ErrWorkflowRunNotFound", err)
		}
	})

	// Every claim above was the tests' own: the dropped reports announced
	// nothing.
	sinks.want(t, "late running reports", 0, 0)
}

// The races the row lock settles: a late "running" report of a run whose
// final report is inserting the row concurrently, and reports arriving while
// the sweep holds the run.
func TestRunReports_RacesAtTheRowLock(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()
	w := fx.createWorkflow(t, "races", workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe)))

	t.Run("running beside the insert of a final report", func(t *testing.T) {
		id := uuid.NewString()
		holder, err := fx.repo.DB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := holder.ExecContext(ctx,
			`INSERT INTO workflow_runs (id, workflow_id, status, trigger, error_message, created_at) VALUES ($1, $2, 'failed', 'schedule', 'source down', now())`,
			id, w.ID); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			done <- fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: id, WorkflowID: w.ID, Status: workspace.RunStatusRunning})
		}()
		time.Sleep(300 * time.Millisecond) // the upsert reaches the conflict and waits
		if err := holder.Commit(); err != nil {
			t.Fatal(err)
		}
		if err := <-done; !errors.Is(err, workspace.ErrRunFinished) {
			t.Fatalf("running upsert = %v; want ErrRunFinished", err)
		}
		if status, _, _ := workflowRunRow(t, fx.repo, id); status != workspace.RunStatusFailed {
			t.Fatalf("run = %s; want failed", status)
		}
	})

	t.Run("reports waiting on the sweep", func(t *testing.T) {
		old := time.Now().Add(-9 * time.Hour)
		for _, tc := range []struct {
			report, want string
			err          error
		}{
			{workspace.RunStatusRunning, workspace.RunStatusFailed, workspace.ErrRunFinished},
			{workspace.RunStatusSuccess, workspace.RunStatusSuccess, nil},
		} {
			id := uuid.NewString()
			if err := fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: id, WorkflowID: w.ID, Status: workspace.RunStatusRunning, StartedAt: &old}); err != nil {
				t.Fatal(err)
			}
			locked := make(chan struct{})
			reported := make(chan error, 1)
			go func() {
				<-locked
				reported <- fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: id, WorkflowID: w.ID, Status: tc.report})
			}()
			failed, err := fx.repo.FailStuckWorkflowRun(ctx, id, func(run *workspace.WorkflowRun) bool {
				close(locked)
				time.Sleep(300 * time.Millisecond) // the report waits on the lock
				now := time.Now()
				run.Status, run.CompletedAt, run.ErrorMessage = workspace.RunStatusFailed, &now, "stuck"
				return true
			})
			if err != nil || failed == nil {
				t.Fatalf("FailStuckWorkflowRun = %v, %v", failed, err)
			}
			if err := <-reported; !errors.Is(err, tc.err) {
				t.Fatalf("%s report = %v; want %v", tc.report, err, tc.err)
			}
			if status, _, _ := workflowRunRow(t, fx.repo, id); status != tc.want {
				t.Fatalf("after a %s report the run is %s; want %s", tc.report, status, tc.want)
			}
		}
	})
}
