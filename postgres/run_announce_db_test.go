package postgres

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fairtier/workspace-api/workspace"
)

// Every outcome a run announces is claimed once per run (migrations 000029,
// 000030), whichever path records it: the services against real Postgres
// (TEST_DATABASE_URL).

// countingSinks counts what the services announce, from any goroutine.
type countingSinks struct{ notes, alerts atomic.Int32 }

func (c *countingSinks) Notify(context.Context, workspace.Notification) error {
	c.notes.Add(1)
	return nil
}

func (c *countingSinks) AlertRunFailure(context.Context, workspace.RunFailure) error {
	c.alerts.Add(1)
	return nil
}

func (c *countingSinks) want(t *testing.T, what string, notes, alerts int32) {
	t.Helper()
	if n, a := c.notes.Load(), c.alerts.Load(); n != notes || a != alerts {
		t.Fatalf("%s: notifications = %d, alerts = %d; want %d and %d", what, n, a, notes, alerts)
	}
}

func TestClaimWorkflowRunFailure(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()
	w := fx.createWorkflow(t, "claim", workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe)))
	run := &workspace.WorkflowRun{ID: uuid.NewString(), WorkflowID: w.ID, Status: "running"}
	if err := fx.repo.UpsertWorkflowRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	if first, err := fx.repo.ClaimWorkflowRunFailure(ctx, run.ID); err != nil || first {
		t.Fatalf("claim of a running run = %v, %v; want false", first, err)
	}
	run.Status = "failed"
	if err := fx.repo.UpsertWorkflowRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	if first, err := fx.repo.ClaimWorkflowRunFailure(ctx, run.ID); err != nil || !first {
		t.Fatalf("first claim of a failed run = %v, %v; want true", first, err)
	}
	if first, err := fx.repo.ClaimWorkflowRunFailure(ctx, run.ID); err != nil || first {
		t.Fatalf("second claim = %v, %v; want false", first, err)
	}
}

// Two (here eight) failed reports of one workflow run arriving together each
// read the run as running before they wrote it (held so by an open
// transaction, so the test does not depend on the scheduler): the claim, not the previous
// status, decides, so the failure is announced once.
func TestReportWorkflowRun_ConcurrentFailedReportsAnnounceOnce(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()
	w := fx.createWorkflow(t, "concurrent", workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe)))
	sinks := &countingSinks{}
	svc := &workspace.WorkflowService{Workflows: fx.repo, Notifications: sinks, Alerts: sinks, Logger: slog.New(slog.DiscardHandler)}
	runID := uuid.NewString()
	started := time.Now()
	if err := svc.ReportWorkflowRun(ctx, fx.slug, &workspace.WorkflowRun{ID: runID, WorkflowID: w.ID, Status: "running", StartedAt: &started}); err != nil {
		t.Fatal(err)
	}

	// A report still in its transaction holds the row: the others block on
	// it, and each then reads the previous status it committed — running —
	// so a dedupe by previous status announces every one of them.
	holder, err := fx.repo.DB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := holder.ExecContext(ctx, `UPDATE workflow_runs SET status = 'running' WHERE id = $1`, runID); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			done := time.Now()
			err := svc.ReportWorkflowRun(ctx, fx.slug, &workspace.WorkflowRun{
				ID: runID, WorkflowID: w.ID, Status: "failed", CompletedAt: &done, ErrorMessage: "source down",
			})
			if err != nil {
				t.Errorf("ReportWorkflowRun: %v", err)
			}
		})
	}
	time.Sleep(300 * time.Millisecond) // the reports reach the row lock
	if err := holder.Commit(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	sinks.want(t, "concurrent failed reports", 1, 1)

	// The stuck-run sweep's path (a run failed by the server) claims the
	// same column: a run another path announced is not announced again.
	other := uuid.NewString()
	old := time.Now().Add(-time.Hour)
	if err := svc.ReportWorkflowRun(ctx, fx.slug, &workspace.WorkflowRun{ID: other, WorkflowID: w.ID, Status: "running", StartedAt: &old}); err != nil {
		t.Fatal(err)
	}
	if _, err := fx.repo.DB.ExecContext(ctx, `UPDATE workflow_runs SET created_at = now() - interval '1 hour' WHERE id = $1`, other); err != nil {
		t.Fatal(err)
	}
	if n, err := svc.SweepStuckRuns(ctx, fx.slug, workspace.WorkflowStuckPolicy{IdleGrace: time.Minute}); err != nil || n != 1 {
		t.Fatalf("SweepStuckRuns = %d, %v; want 1", n, err)
	}
	if err := svc.ReportWorkflowRun(ctx, fx.slug, &workspace.WorkflowRun{ID: other, WorkflowID: w.ID, Status: "failed", ErrorMessage: "late"}); err != nil {
		t.Fatal(err)
	}
	sinks.want(t, "sweep then late report", 2, 2)
}

// A success reported twice (the worker resending a report whose answer it
// lost) is announced once, for pipelines and transformations; a run whose
// failure was announced first (the sweep's guess) still announces its real
// success.
func TestReportRun_SuccessAnnouncedOnce(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()
	sinks := &countingSinks{}
	quiet := slog.New(slog.DiscardHandler)
	pipelines := &workspace.PipelineService{Pipelines: fx.repo, Notifications: sinks, Alerts: sinks, Logger: quiet}
	transformations := &workspace.TransformationService{Transformations: fx.repo, Notifications: sinks, Alerts: sinks, Logger: quiet}

	prun := insertRunning(t, fx.repo, string(fx.pipe), time.Minute, time.Minute)
	for range 2 {
		done := time.Now()
		if err := pipelines.ReportPipelineRun(ctx, fx.slug, &workspace.PipelineRun{ID: prun, PipelineID: fx.pipe, Status: "success", CompletedAt: &done}); err != nil {
			t.Fatal(err)
		}
	}
	sinks.want(t, "pipeline success twice", 1, 0)

	trun := insertRunningTransformation(t, fx.repo, fx.tr, time.Minute, time.Minute)
	for range 2 {
		done := time.Now()
		if err := transformations.ReportTransformationRun(ctx, fx.slug, &workspace.TransformationRun{ID: trun, TransformationID: fx.tr, Status: "success", CompletedAt: &done}); err != nil {
			t.Fatal(err)
		}
	}
	sinks.want(t, "transformation success twice", 2, 0)

	// Failed (and announced) first, then the real success: both announced.
	late := insertRunning(t, fx.repo, string(fx.pipe), time.Minute, time.Minute)
	for _, status := range []string{"failed", "success", "success"} {
		if err := pipelines.ReportPipelineRun(ctx, fx.slug, &workspace.PipelineRun{ID: late, PipelineID: fx.pipe, Status: status}); err != nil {
			t.Fatal(err)
		}
	}
	sinks.want(t, "failure then success", 4, 1)

	if first, err := fx.repo.ClaimPipelineRunSuccess(ctx, insertRunning(t, fx.repo, string(fx.pipe), 0, 0)); err != nil || first {
		t.Fatalf("success claim of a running run = %v, %v; want false", first, err)
	}
}

// The dlt-worker fails its own orphaned rows in SQL (its startup claim and
// its 2-hour pass, on this database) and then reports each through
// ReportPipelineRun / ReportTransformationRun. The row already reads failed
// when the report arrives; the report is still what announces it, once.
func TestReportRun_WorkerFailedRowAnnouncedOnce(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()
	sinks := &countingSinks{}
	quiet := slog.New(slog.DiscardHandler)
	pipelines := &workspace.PipelineService{Pipelines: fx.repo, Notifications: sinks, Alerts: sinks, Logger: quiet}
	transformations := &workspace.TransformationService{Transformations: fx.repo, Notifications: sinks, Alerts: sinks, Logger: quiet}

	prun := insertRunning(t, fx.repo, string(fx.pipe), 3*time.Hour, 3*time.Hour)
	trun := insertRunningTransformation(t, fx.repo, fx.tr, 3*time.Hour, 3*time.Hour)
	// The worker's own statements (dlt-worker workspace_db._fail_running).
	if _, err := fx.repo.DB.ExecContext(ctx, `UPDATE pipeline_runs SET status = 'failed', completed_at = now(), error_message = 'worker restarted mid-run' WHERE id = $1 AND status = 'running'`, prun); err != nil {
		t.Fatal(err)
	}
	if _, err := fx.repo.DB.ExecContext(ctx, `UPDATE transformation_runs SET status = 'failed', completed_at = now(), error_message = 'worker restarted mid-run' WHERE id = $1 AND status = 'running'`, trun); err != nil {
		t.Fatal(err)
	}
	sinks.want(t, "failed in SQL", 0, 0)

	for range 2 { // the report, then a resend of it
		if err := pipelines.ReportPipelineRun(ctx, fx.slug, &workspace.PipelineRun{ID: prun, PipelineID: fx.pipe, Status: "failed", ErrorMessage: "worker restarted mid-run"}); err != nil {
			t.Fatal(err)
		}
		if err := transformations.ReportTransformationRun(ctx, fx.slug, &workspace.TransformationRun{ID: trun, TransformationID: fx.tr, Status: "failed", ErrorMessage: "worker restarted mid-run"}); err != nil {
			t.Fatal(err)
		}
	}
	sinks.want(t, "reported twice", 2, 2)
}
