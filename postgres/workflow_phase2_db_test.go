package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fairtier/workspace-api/workspace"
)

// Workflow Phase 2 (migration 000031) against real Postgres: cancel, the
// step failure policy, attempts, and the run reads behind step deep links.

func TestWorkflowStore_StepPolicyRoundTripMovesTheVersion(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()
	step := workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe))
	w := fx.createWorkflow(t, "policy", step)
	got, err := fx.repo.GetWorkflow(ctx, w.ID)
	if err != nil {
		t.Fatal(err)
	}
	if s := got.Steps[0]; s.Retries != 0 || s.RetryDelaySeconds != 0 || s.OnFailure != workspace.OnFailureStop {
		t.Fatalf("default policy = %+v, want 0, 0, stop", s)
	}

	// Only the policy changes: the steps are rewritten and the version moves.
	got.Steps[0].Retries, got.Steps[0].RetryDelaySeconds, got.Steps[0].OnFailure = 3, 120, workspace.OnFailureContinue
	before := got.Version
	got.IfVersion = workspace.IfVersion(before)
	if err := fx.repo.UpdateWorkflow(ctx, got); err != nil {
		t.Fatal(err)
	}
	again, err := fx.repo.GetWorkflow(ctx, w.ID)
	if err != nil {
		t.Fatal(err)
	}
	if s := again.Steps[0]; s.Retries != 3 || s.RetryDelaySeconds != 120 || s.OnFailure != workspace.OnFailureContinue {
		t.Fatalf("stored policy = %+v, want 3, 120, continue", s)
	}
	if again.Version == before {
		t.Fatal("a policy change left the workflow's version where it was")
	}

	// The table refuses what the validator refuses.
	if _, err := fx.repo.DB.ExecContext(ctx, `UPDATE workflow_steps SET retries = 6 WHERE workflow_id = $1`, w.ID); err == nil {
		t.Fatal("retries 6 was stored")
	}
	if _, err := fx.repo.DB.ExecContext(ctx, `UPDATE workflow_steps SET on_failure = 'ignore' WHERE workflow_id = $1`, w.ID); err == nil {
		t.Fatal("on_failure ignore was stored")
	}
}

func TestWorkflowStore_CancelWorkflowRun(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()
	w := fx.createWorkflow(t, "cancel", workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe)))
	other := fx.createWorkflow(t, "other", workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe2)))

	// Pending: cancelled at once, and no longer pending.
	pending := &workspace.WorkflowRun{WorkflowID: w.ID, Status: workspace.RunStatusPending, Trigger: workspace.WorkflowTriggerManual}
	if err := fx.repo.CreateWorkflowRun(ctx, pending); err != nil {
		t.Fatal(err)
	}
	if _, err := fx.repo.CancelWorkflowRun(ctx, other.ID, pending.ID, time.Now(), "x"); !errors.Is(err, workspace.ErrWorkflowRunNotFound) {
		t.Fatalf("cancel through another workflow = %v, want ErrWorkflowRunNotFound", err)
	}
	at := time.Now().Truncate(time.Microsecond)
	got, err := fx.repo.CancelWorkflowRun(ctx, w.ID, pending.ID, at, "cancelled before it started")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != workspace.RunStatusCancelled || got.CompletedAt == nil || got.CancelRequestedAt == nil ||
		!got.CancelRequestedAt.Equal(at) || got.ErrorMessage != "cancelled before it started" {
		t.Fatalf("cancelled pending run = %+v", got)
	}
	if p, err := fx.repo.GetPendingWorkflowRun(ctx, w.ID); err != nil || p != nil {
		t.Fatalf("pending run after the cancel = %+v, %v; want none", p, err)
	}
	if c, err := fx.repo.WorkflowRunCancelRequested(ctx, pending.ID); err != nil || !c {
		t.Fatalf("cancel requested of a cancelled run = %v, %v; want true", c, err)
	}
	// A running report of it, from a worker that picked it up meanwhile, is late.
	late := &workspace.WorkflowRun{ID: pending.ID, WorkflowID: w.ID, Status: workspace.RunStatusRunning}
	if err := fx.repo.UpsertWorkflowRun(ctx, late); !errors.Is(err, workspace.ErrRunFinished) {
		t.Fatalf("running report over a cancelled run = %v, want ErrRunFinished", err)
	}
	// So is any outcome but cancelled: a cancel is final.
	for _, status := range []string{workspace.RunStatusFailed, workspace.RunStatusSuccess} {
		if err := fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: pending.ID, WorkflowID: w.ID, Status: status, CompletedAt: &at}); !errors.Is(err, workspace.ErrRunFinished) {
			t.Fatalf("%s report over a cancelled run = %v, want ErrRunFinished", status, err)
		}
	}
	if _, err := fx.repo.CancelWorkflowRun(ctx, w.ID, pending.ID, time.Now(), "x"); !errors.Is(err, workspace.ErrRunFinished) {
		t.Fatalf("second cancel = %v, want ErrRunFinished", err)
	}
	// A run cancelled before it started is no cron baseline.
	served, err := fx.repo.GetEnabledWorkflows(ctx, fx.slug)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range served {
		if s.ID == w.ID && (s.LastRunAt != nil || s.LastRunStatus != "" || s.PendingRunID != "") {
			t.Fatalf("served %+v, want no baseline and no pending run", s)
		}
	}

	// Running: marked once, kept running.
	runID := uuid.NewString()
	started := time.Now()
	if err := fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: runID, WorkflowID: w.ID, Status: workspace.RunStatusRunning, StartedAt: &started}); err != nil {
		t.Fatal(err)
	}
	if c, err := fx.repo.WorkflowRunCancelRequested(ctx, runID); err != nil || c {
		t.Fatalf("cancel requested before a cancel = %v, %v; want false", c, err)
	}
	first, err := fx.repo.CancelWorkflowRun(ctx, w.ID, runID, at, "x")
	if err != nil {
		t.Fatal(err)
	}
	if first.Status != workspace.RunStatusRunning || first.CancelRequestedAt == nil {
		t.Fatalf("cancelled running run = %+v, want running and marked", first)
	}
	second, err := fx.repo.CancelWorkflowRun(ctx, w.ID, runID, at.Add(time.Hour), "x")
	if err != nil || !second.CancelRequestedAt.Equal(*first.CancelRequestedAt) {
		t.Fatalf("second cancel = %+v, %v; want the first mark kept", second, err)
	}
	if c, err := fx.repo.WorkflowRunCancelRequested(ctx, runID); err != nil || !c {
		t.Fatalf("cancel requested = %v, %v; want true", c, err)
	}
	// A progress report keeps the mark; the worker's cancelled report ends it.
	if err := fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: runID, WorkflowID: w.ID, Status: workspace.RunStatusRunning}); err != nil {
		t.Fatal(err)
	}
	done := time.Now()
	if err := fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: runID, WorkflowID: w.ID, Status: workspace.RunStatusCancelled, CompletedAt: &done}); err != nil {
		t.Fatal(err)
	}
	runs, err := fx.repo.ListWorkflowRuns(ctx, w.ID, 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	if runs[0].ID != runID || runs[0].Status != workspace.RunStatusCancelled || runs[0].CancelRequestedAt == nil {
		t.Fatalf("newest run = %+v, want the cancelled run with its mark", runs[0])
	}
	if c, err := fx.repo.WorkflowRunCancelRequested(ctx, uuid.NewString()); err != nil || c {
		t.Fatalf("cancel requested of no run = %v, %v; want false", c, err)
	}
	// A run being cancelled that ends failed is never claimed either.
	failing := uuid.NewString()
	if err := fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: failing, WorkflowID: w.ID, Status: workspace.RunStatusRunning, StartedAt: &started}); err != nil {
		t.Fatal(err)
	}
	if _, err := fx.repo.CancelWorkflowRun(ctx, w.ID, failing, at, "x"); err != nil {
		t.Fatal(err)
	}
	if err := fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: failing, WorkflowID: w.ID, Status: workspace.RunStatusFailed, CompletedAt: &done}); err != nil {
		t.Fatal(err)
	}
	if first, err := fx.repo.ClaimWorkflowRunFailure(ctx, failing); err != nil || first {
		t.Fatalf("failure claim of a run being cancelled = %v, %v; want false", first, err)
	}
	// Nothing claims a cancelled run's failure.
	if first, err := fx.repo.ClaimWorkflowRunFailure(ctx, runID); err != nil || first {
		t.Fatalf("failure claim of a cancelled run = %v, %v; want false", first, err)
	}
}

func TestWorkflowStore_StepRunAttemptAndCancelledStatus(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()
	w := fx.createWorkflow(t, "attempts", workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe)))
	runID := uuid.NewString()
	step := func(status string, attempt int) []workspace.WorkflowStepRun {
		return []workspace.WorkflowStepRun{{Position: 0, Kind: workspace.StepKindPipeline, RefID: string(fx.pipe), Status: status, Attempt: attempt}}
	}
	report := func(status string, sr []workspace.WorkflowStepRun) {
		t.Helper()
		if err := fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: runID, WorkflowID: w.ID, Status: status, StepRuns: sr}); err != nil {
			t.Fatal(err)
		}
	}
	attemptOf := func() (int, string) {
		t.Helper()
		runs, err := fx.repo.ListWorkflowRuns(ctx, w.ID, 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		return runs[0].StepRuns[0].Attempt, runs[0].StepRuns[0].Status
	}
	report(workspace.RunStatusRunning, step(workspace.RunStatusRunning, 2))
	// A report that leaves the attempt out (0) keeps it.
	report(workspace.RunStatusRunning, step(workspace.RunStatusRunning, 0))
	if a, _ := attemptOf(); a != 2 {
		t.Fatalf("attempt = %d, want 2 kept", a)
	}
	report(workspace.RunStatusCancelled, step(workspace.RunStatusCancelled, 3))
	if a, s := attemptOf(); a != 3 || s != workspace.RunStatusCancelled {
		t.Fatalf("step run = attempt %d, %s; want 3, cancelled", a, s)
	}
}

// The sweep's write takes whatever outcome its judgement gives: cancelled
// for a run being cancelled, under the same row lock.
func TestWorkflowStore_FailStuckWorkflowRunCanCancel(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()
	w := fx.createWorkflow(t, "sweep", workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe)))
	runID := uuid.NewString()
	started := time.Now().Add(-time.Hour)
	if err := fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: runID, WorkflowID: w.ID, Status: workspace.RunStatusRunning, StartedAt: &started, StepRuns: []workspace.WorkflowStepRun{
		{Position: 0, Kind: workspace.StepKindPipeline, RefID: string(fx.pipe), Status: workspace.RunStatusRunning, StartedAt: &started},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := fx.repo.CancelWorkflowRun(ctx, w.ID, runID, started, "x"); err != nil {
		t.Fatal(err)
	}
	svc := &workspace.WorkflowService{Workflows: fx.repo}
	n, err := svc.SweepStuckRuns(ctx, fx.slug, workspace.WorkflowStuckPolicy{StepTimeout: 24 * time.Hour, IdleGrace: time.Minute})
	if err != nil || n != 1 {
		t.Fatalf("sweep = %d, %v; want 1", n, err)
	}
	runs, err := fx.repo.ListWorkflowRuns(ctx, w.ID, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if r := runs[0]; r.Status != workspace.RunStatusCancelled || r.StepRuns[0].Status != workspace.RunStatusCancelled {
		t.Fatalf("swept run = %+v, want cancelled", r)
	}
}

func TestRunReads_ForStepDeepLinks(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()
	prun := &workspace.PipelineRun{PipelineID: fx.pipe, Status: "cancelled", ErrorMessage: "cancelled: its workflow run was cancelled"}
	if err := fx.repo.CreatePipelineRun(ctx, prun); err != nil {
		t.Fatal(err)
	}
	got, err := fx.repo.GetPipelineRun(ctx, prun.ID)
	if err != nil || got.PipelineID != fx.pipe || got.Status != "cancelled" {
		t.Fatalf("GetPipelineRun = %+v, %v", got, err)
	}
	if _, err := fx.repo.GetPipelineRun(ctx, uuid.NewString()); !errors.Is(err, workspace.ErrPipelineRunNotFound) {
		t.Fatalf("GetPipelineRun of no run = %v, want ErrPipelineRunNotFound", err)
	}
	// A late running report never reopens a cancelled pipeline run.
	if err := fx.repo.UpdatePipelineRun(ctx, &workspace.PipelineRun{ID: prun.ID, PipelineID: fx.pipe, Status: "running"}); !errors.Is(err, workspace.ErrRunFinished) {
		t.Fatalf("running report over a cancelled pipeline run = %v, want ErrRunFinished", err)
	}

	trun := &workspace.TransformationRun{TransformationID: fx.tr, Status: "cancelled"}
	if err := fx.repo.CreateTransformationRun(ctx, trun); err != nil {
		t.Fatal(err)
	}
	gotT, err := fx.repo.GetTransformationRun(ctx, trun.ID)
	if err != nil || gotT.TransformationID != fx.tr || gotT.Status != "cancelled" {
		t.Fatalf("GetTransformationRun = %+v, %v", gotT, err)
	}
	if _, err := fx.repo.GetTransformationRun(ctx, uuid.NewString()); !errors.Is(err, workspace.ErrTransformationRunNotFound) {
		t.Fatalf("GetTransformationRun of no run = %v, want ErrTransformationRunNotFound", err)
	}
	if err := fx.repo.UpdateTransformationRun(ctx, &workspace.TransformationRun{ID: trun.ID, TransformationID: fx.tr, Status: "running"}); !errors.Is(err, workspace.ErrRunFinished) {
		t.Fatalf("running report over a cancelled transformation run = %v, want ErrRunFinished", err)
	}
}
