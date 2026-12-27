package postgres

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fairtier/workspace-api/workspace"
)

// Workflow Phase 2 follow-ups (migrations 000032, 000033) against real
// Postgres: a step run's allowance is a snapshot, the list carries the latest
// run's id and cancel, and the sweep's cancel requests the cancel of the
// step's own run, which stays running.

func TestWorkflowStore_MaxAttemptsIsASnapshot(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()
	step := workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe))
	step.Retries = 2
	w := fx.createWorkflow(t, "allowance", step)
	runID := uuid.NewString()
	svc := &workspace.WorkflowService{Workflows: fx.repo}
	report := func(maxAttempts int) {
		t.Helper()
		if err := svc.ReportWorkflowRun(ctx, fx.slug, &workspace.WorkflowRun{ID: runID, WorkflowID: w.ID, Status: workspace.RunStatusRunning, StepRuns: []workspace.WorkflowStepRun{
			{Position: 0, Kind: workspace.StepKindPipeline, RefID: string(fx.pipe), Status: workspace.RunStatusRunning, Attempt: 1, MaxAttempts: maxAttempts},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	maxOf := func() int {
		t.Helper()
		runs, err := fx.repo.ListWorkflowRuns(ctx, w.ID, 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		return runs[0].StepRuns[0].MaxAttempts
	}

	// A worker that predates the field: the definition's retries + 1, now.
	report(0)
	if got := maxOf(); got != 3 {
		t.Fatalf("max_attempts from the definition = %d, want 3", got)
	}
	// An edit of the step afterwards changes nothing of this run, and
	// neither does a later report that says otherwise.
	cur, err := fx.repo.GetWorkflow(ctx, w.ID)
	if err != nil {
		t.Fatal(err)
	}
	cur.Steps[0].Retries = 5
	cur.IfVersion = workspace.IfVersion(cur.Version)
	if err := fx.repo.UpdateWorkflow(ctx, cur); err != nil {
		t.Fatal(err)
	}
	report(0)
	report(6)
	if got := maxOf(); got != 3 {
		t.Fatalf("max_attempts after an edit and a report of 6 = %d, want 3 kept", got)
	}

	// A worker's own value wins over the definition when it comes first.
	other := uuid.NewString()
	if err := svc.ReportWorkflowRun(ctx, fx.slug, &workspace.WorkflowRun{ID: other, WorkflowID: w.ID, Status: workspace.RunStatusRunning, StepRuns: []workspace.WorkflowStepRun{
		{Position: 0, Kind: workspace.StepKindPipeline, RefID: string(fx.pipe), Status: workspace.RunStatusRunning, Attempt: 1, MaxAttempts: 2},
	}}); err != nil {
		t.Fatal(err)
	}
	if got := maxOf(); got != 2 {
		t.Fatalf("max_attempts the worker sent = %d, want 2", got)
	}
	if _, err := fx.repo.DB.ExecContext(ctx, `UPDATE workflow_step_runs SET max_attempts = -1 WHERE workflow_run_id = $1`, other); err == nil {
		t.Fatal("max_attempts -1 was stored")
	}
}

func TestWorkflowStore_ListCarriesTheLastRunIDAndCancel(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()
	w := fx.createWorkflow(t, "lastrun", workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe)))
	find := func() workspace.Workflow {
		t.Helper()
		ws, err := fx.repo.ListWorkflowsByCustomer(ctx, fx.slug)
		if err != nil {
			t.Fatal(err)
		}
		for _, got := range ws {
			if got.ID == w.ID {
				return got
			}
		}
		t.Fatal("workflow not listed")
		return workspace.Workflow{}
	}
	if got := find(); got.LastRunID != "" || got.LastRunCancelRequestedAt != nil {
		t.Fatalf("never run: last run %q, cancel %v", got.LastRunID, got.LastRunCancelRequestedAt)
	}
	runID := uuid.NewString()
	if err := fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: runID, WorkflowID: w.ID, Status: workspace.RunStatusRunning}); err != nil {
		t.Fatal(err)
	}
	if got := find(); got.LastRunID != runID || got.LastRunCancelRequestedAt != nil || got.LastRunStatus != workspace.RunStatusRunning {
		t.Fatalf("running: %+v", got)
	}
	if _, err := fx.repo.CancelWorkflowRun(ctx, w.ID, runID, time.Now(), "x"); err != nil {
		t.Fatal(err)
	}
	if got := find(); got.LastRunID != runID || got.LastRunCancelRequestedAt == nil {
		t.Fatalf("being cancelled: last run %q, cancel %v", got.LastRunID, got.LastRunCancelRequestedAt)
	}
	// The served list (the worker's) has none of it.
	served, err := fx.repo.GetEnabledWorkflows(ctx, fx.slug)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range served {
		if s.LastRunID != "" || s.LastRunCancelRequestedAt != nil {
			t.Fatalf("served workflow carries the last run: %+v", s)
		}
	}
}

// An unheeded cancel leaves the running step's own pipeline run running,
// with its cancel requested: still the pipeline's active run (a Run now
// queues no second load), ended "cancelled" and unannounced by its own
// stuck sweep if it never reports, and a final report still records its
// real outcome. The step runs of a sweep that fails are left alone.
func TestWorkflowStore_SweptCancelRequestsTheStepsRunCancel(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()
	w := fx.createWorkflow(t, "sweptcancel",
		workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe)),
		workspace.NewWorkflowStep(workspace.StepKindTransformation, string(fx.tr)))
	svc := &workspace.WorkflowService{Workflows: fx.repo}
	started := time.Now().Add(-time.Hour)
	sweepCancelOf := func(pr *workspace.PipelineRun) {
		t.Helper()
		runID := uuid.NewString()
		if err := fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: runID, WorkflowID: w.ID, Status: workspace.RunStatusRunning, StartedAt: &started, StepRuns: []workspace.WorkflowStepRun{
			{Position: 0, Kind: workspace.StepKindPipeline, RefID: string(fx.pipe), Status: workspace.RunStatusRunning, StartedAt: &started, PipelineRunID: pr.ID},
			{Position: 1, Kind: workspace.StepKindTransformation, RefID: string(fx.tr), Status: workspace.RunStatusPending},
		}}); err != nil {
			t.Fatal(err)
		}
		if _, err := fx.repo.CancelWorkflowRun(ctx, w.ID, runID, started, "x"); err != nil {
			t.Fatal(err)
		}
		if n, err := svc.SweepStuckRuns(ctx, fx.slug, workspace.WorkflowStuckPolicy{StepTimeout: 24 * time.Hour, IdleGrace: time.Minute}); err != nil || n != 1 {
			t.Fatalf("sweep = %d, %v; want 1", n, err)
		}
		runs, err := fx.repo.ListWorkflowRuns(ctx, w.ID, 1, nil)
		if err != nil || runs[0].Status != workspace.RunStatusCancelled || runs[0].StepRuns[0].Status != workspace.RunStatusCancelled {
			t.Fatalf("swept workflow run = %+v, %v; want it and its step cancelled", runs, err)
		}
	}
	pipelineRun := func(id string) (status, msg string, completed, requested bool) {
		t.Helper()
		if err := fx.repo.DB.QueryRowContext(ctx,
			`SELECT status, error_message, completed_at IS NOT NULL, cancel_requested_at IS NOT NULL FROM pipeline_runs WHERE id = $1`, id,
		).Scan(&status, &msg, &completed, &requested); err != nil {
			t.Fatal(err)
		}
		return status, msg, completed, requested
	}

	running := &workspace.PipelineRun{PipelineID: fx.pipe, Status: "running", StartedAt: &started}
	if err := fx.repo.CreatePipelineRun(ctx, running); err != nil {
		t.Fatal(err)
	}
	sweepCancelOf(running)
	if status, _, completed, requested := pipelineRun(running.ID); status != "running" || completed || !requested {
		t.Fatalf("step's pipeline run = %s completed=%v requested=%v; want running, not completed, cancel requested", status, completed, requested)
	}
	// Still the pipeline's active run: a Run now answers with it.
	if active, err := fx.repo.GetActiveRun(ctx, fx.pipe); err != nil || active == nil || active.ID != running.ID {
		t.Fatalf("active run = %+v, %v; want the cancel-requested run %s", active, err, running.ID)
	}
	// Its own stuck sweep, with no report, ends it cancelled, not failed.
	if _, err := fx.repo.DB.ExecContext(ctx, `UPDATE pipeline_runs SET created_at = $2 WHERE id = $1`, running.ID, started); err != nil {
		t.Fatal(err)
	}
	swept, err := fx.repo.FailStuckRunningRuns(ctx, fx.slug, 30*time.Minute)
	if err != nil || len(swept) != 1 || swept[0].ID != running.ID || swept[0].Status != workspace.RunStatusCancelled || swept[0].ErrorMessage != workspace.StuckRunCancelledMessage {
		t.Fatalf("stuck sweep = %+v, %v; want %s cancelled with the cancel message", swept, err, running.ID)
	}
	if active, err := fx.repo.GetActiveRun(ctx, fx.pipe); err != nil || active != nil {
		t.Fatalf("active run after its stuck sweep = %+v, %v; want none", active, err)
	}

	// A final report from the worker records the real outcome over the
	// request, and its stuck sweep then has nothing to end.
	reported := &workspace.PipelineRun{PipelineID: fx.pipe, Status: "running", StartedAt: &started}
	if err := fx.repo.CreatePipelineRun(ctx, reported); err != nil {
		t.Fatal(err)
	}
	sweepCancelOf(reported)
	done := time.Now()
	if err := fx.repo.UpdatePipelineRun(ctx, &workspace.PipelineRun{ID: reported.ID, PipelineID: fx.pipe, Status: "success", StartedAt: &started, CompletedAt: &done}); err != nil {
		t.Fatalf("final success over the cancel request: %v", err)
	}
	if status, _, completed, _ := pipelineRun(reported.ID); status != "success" || !completed {
		t.Fatalf("reported run = %s completed=%v; want success", status, completed)
	}
	if _, err := fx.repo.DB.ExecContext(ctx, `UPDATE pipeline_runs SET created_at = $2 WHERE id = $1`, reported.ID, started); err != nil {
		t.Fatal(err)
	}
	if swept, err := fx.repo.FailStuckRunningRuns(ctx, fx.slug, 30*time.Minute); err != nil || len(swept) != 0 {
		t.Fatalf("stuck sweep after the report = %+v, %v; want nothing", swept, err)
	}

	// A sweep that fails a run (no cancel) leaves the step's run to its own
	// sweep, as before, with no request.
	stray := &workspace.PipelineRun{PipelineID: fx.pipe, Status: "running", StartedAt: &started}
	if err := fx.repo.CreatePipelineRun(ctx, stray); err != nil {
		t.Fatal(err)
	}
	failing := uuid.NewString()
	old := time.Now().Add(-48 * time.Hour)
	if err := fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: failing, WorkflowID: w.ID, Status: workspace.RunStatusRunning, StartedAt: &old, StepRuns: []workspace.WorkflowStepRun{
		{Position: 0, Kind: workspace.StepKindPipeline, RefID: string(fx.pipe), Status: workspace.RunStatusRunning, StartedAt: &old, PipelineRunID: stray.ID},
	}}); err != nil {
		t.Fatal(err)
	}
	if n, err := svc.SweepStuckRuns(ctx, fx.slug, workspace.WorkflowStuckPolicy{StepTimeout: time.Hour, IdleGrace: time.Minute}); err != nil || n != 1 {
		t.Fatalf("failing sweep = %d, %v; want 1", n, err)
	}
	if status, _, _, requested := pipelineRun(stray.ID); status != "running" || requested {
		t.Fatalf("a failed sweep's step run = %s requested=%v; want running, no request", status, requested)
	}
}

// 000032 down drops only the allowance; up again restores the column empty.
func TestMigration000032_DownAndUp(t *testing.T) {
	admin := testDB(t)
	name := "mig32_" + strings.ReplaceAll(uuid.NewString()[:8], "-", "")
	if _, err := admin.Exec(`CREATE DATABASE ` + name); err != nil {
		t.Fatalf("create scratch database: %v", err)
	}
	t.Cleanup(func() { _, _ = admin.Exec(`DROP DATABASE IF EXISTS ` + name + ` WITH (FORCE)`) })
	u, err := url.Parse(os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	db, err := sql.Open("pgx", u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}
	repo := &Repository{DB: db}
	ctx := context.Background()
	now := time.Now()
	p := &workspace.Pipeline{CustomerSlug: "m32", Name: "orders", SourceType: "rest_api", SourceConfig: []byte(`{}`), SourceCredentials: []byte(`{}`), DatasetName: "raw", Enabled: true, CreatedAt: now, UpdatedAt: now}
	if err := repo.CreatePipeline(ctx, p); err != nil {
		t.Fatal(err)
	}
	w := &workspace.Workflow{CustomerSlug: "m32", Name: "nightly", Enabled: true, Steps: []workspace.WorkflowStep{workspace.NewWorkflowStep(workspace.StepKindPipeline, string(p.ID))}, CreatedAt: now, UpdatedAt: now}
	if err := repo.CreateWorkflow(ctx, w); err != nil {
		t.Fatal(err)
	}
	run := uuid.NewString()
	if _, err := db.Exec(`INSERT INTO workflow_runs (id, workflow_id, status, trigger, completed_at) VALUES ($1, $2, 'failed', 'manual', now())`, run, w.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO workflow_step_runs (workflow_run_id, position, kind, ref_id, status, attempt, max_attempts) VALUES ($1, 0, 'pipeline', $2, 'failed', 3, 3)`, run, p.ID); err != nil {
		t.Fatal(err)
	}

	m := migrator(t, db)
	if err := m.Migrate(31); err != nil {
		t.Fatalf("000032 down: %v", err)
	}
	var status string
	var attempt int
	if err := db.QueryRow(`SELECT status, attempt FROM workflow_step_runs WHERE workflow_run_id = $1`, run).Scan(&status, &attempt); err != nil || status != "failed" || attempt != 3 {
		t.Fatalf("step run after down = %s attempt %d, %v; want failed, 3", status, attempt, err)
	}
	if _, err := db.Exec(`SELECT max_attempts FROM workflow_step_runs`); err == nil {
		t.Fatal("max_attempts survived down")
	}
	if err := m.Up(); err != nil {
		t.Fatalf("000032 up again: %v", err)
	}
	var maxAttempts int
	if err := db.QueryRow(`SELECT max_attempts FROM workflow_step_runs WHERE workflow_run_id = $1`, run).Scan(&maxAttempts); err != nil || maxAttempts != 0 {
		t.Fatalf("max_attempts after up again = %d, %v; want 0", maxAttempts, err)
	}
}

// The transformation branch, and the runs the sweep's cancel must not
// touch: a finished run, and a run of another pipeline than the step's.
func TestWorkflowStore_SweptCancelLeavesOtherRuns(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()
	svc := &workspace.WorkflowService{Workflows: fx.repo}
	started := time.Now().Add(-time.Hour)
	sweepCancel := func(name string, steps []workspace.WorkflowStep, srs []workspace.WorkflowStepRun) workspace.WorkflowRun {
		t.Helper()
		w := fx.createWorkflow(t, name, steps...)
		runID := uuid.NewString()
		if err := fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: runID, WorkflowID: w.ID, Status: workspace.RunStatusRunning, StartedAt: &started, StepRuns: srs}); err != nil {
			t.Fatal(err)
		}
		if _, err := fx.repo.CancelWorkflowRun(ctx, w.ID, runID, started, "x"); err != nil {
			t.Fatal(err)
		}
		if n, err := svc.SweepStuckRuns(ctx, fx.slug, workspace.WorkflowStuckPolicy{StepTimeout: 24 * time.Hour, IdleGrace: time.Minute}); err != nil || n != 1 {
			t.Fatalf("sweep = %d, %v; want 1", n, err)
		}
		runs, err := fx.repo.ListWorkflowRuns(ctx, w.ID, 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		return runs[0]
	}

	tr := &workspace.TransformationRun{TransformationID: fx.tr, Status: "running", StartedAt: &started}
	if err := fx.repo.CreateTransformationRun(ctx, tr); err != nil {
		t.Fatal(err)
	}
	run := sweepCancel("trcancel", []workspace.WorkflowStep{workspace.NewWorkflowStep(workspace.StepKindTransformation, string(fx.tr))},
		[]workspace.WorkflowStepRun{{Position: 0, Kind: workspace.StepKindTransformation, RefID: string(fx.tr), Status: workspace.RunStatusRunning, StartedAt: &started, TransformationRunID: tr.ID}})
	var trStatus string
	var trRequested bool
	if err := fx.repo.DB.QueryRowContext(ctx, `SELECT status, cancel_requested_at IS NOT NULL FROM transformation_runs WHERE id = $1`, tr.ID).Scan(&trStatus, &trRequested); err != nil || trStatus != "running" || !trRequested {
		t.Fatalf("step's transformation run = %s requested=%v, %v; want running with its cancel requested", trStatus, trRequested, err)
	}
	// Its own stuck sweep ends it cancelled, with the cancel's message.
	if _, err := fx.repo.DB.ExecContext(ctx, `UPDATE transformation_runs SET created_at = $2 WHERE id = $1`, tr.ID, started); err != nil {
		t.Fatal(err)
	}
	trSwept, err := fx.repo.FailStuckTransformationRuns(ctx, fx.slug, 30*time.Minute, "failed")
	if err != nil || len(trSwept) != 1 || trSwept[0].Status != workspace.RunStatusCancelled || trSwept[0].ErrorMessage != workspace.StuckRunCancelledMessage {
		t.Fatalf("transformation stuck sweep = %+v, %v; want it cancelled", trSwept, err)
	}
	if sr := run.StepRuns[0]; sr.Status != workspace.RunStatusCancelled || sr.MaxAttempts != 1 {
		t.Fatalf("swept step = %+v, want cancelled with max_attempts 1", sr)
	}

	finished := &workspace.PipelineRun{PipelineID: fx.pipe, Status: "success", StartedAt: &started}
	if err := fx.repo.CreatePipelineRun(ctx, finished); err != nil {
		t.Fatal(err)
	}
	foreign := &workspace.PipelineRun{PipelineID: fx.pipe2, Status: "running", StartedAt: &started}
	if err := fx.repo.CreatePipelineRun(ctx, foreign); err != nil {
		t.Fatal(err)
	}
	run = sweepCancel("othercancel",
		[]workspace.WorkflowStep{workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe)), workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe2))},
		[]workspace.WorkflowStepRun{
			{Position: 0, Kind: workspace.StepKindPipeline, RefID: string(fx.pipe), Status: workspace.RunStatusRunning, StartedAt: &started, PipelineRunID: finished.ID},
		})
	if got, err := fx.repo.GetPipelineRun(ctx, finished.ID); err != nil || got.Status != "success" {
		t.Fatalf("a finished step run = %+v, %v; want success kept", got, err)
	}
	// The step the sweep adds as skipped gets its allowance too.
	if len(run.StepRuns) != 2 || run.StepRuns[1].Status != workspace.RunStatusSkipped || run.StepRuns[1].MaxAttempts != 1 {
		t.Fatalf("swept steps = %+v", run.StepRuns)
	}
	// A run of another pipeline than the step's is never touched (the
	// report path refuses such a link; written past it here).
	w := fx.createWorkflow(t, "foreigncancel", workspace.NewWorkflowStep(workspace.StepKindPipeline, string(fx.pipe)))
	runID := uuid.NewString()
	if err := fx.repo.UpsertWorkflowRun(ctx, &workspace.WorkflowRun{ID: runID, WorkflowID: w.ID, Status: workspace.RunStatusRunning, StartedAt: &started, StepRuns: []workspace.WorkflowStepRun{
		{Position: 0, Kind: workspace.StepKindPipeline, RefID: string(fx.pipe), Status: workspace.RunStatusRunning, StartedAt: &started},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := fx.repo.DB.ExecContext(ctx, `UPDATE workflow_step_runs SET pipeline_run_id = $1 WHERE workflow_run_id = $2`, foreign.ID, runID); err != nil {
		t.Fatal(err)
	}
	if _, err := fx.repo.CancelWorkflowRun(ctx, w.ID, runID, started, "x"); err != nil {
		t.Fatal(err)
	}
	if n, err := svc.SweepStuckRuns(ctx, fx.slug, workspace.WorkflowStuckPolicy{StepTimeout: 24 * time.Hour, IdleGrace: time.Minute}); err != nil || n != 1 {
		t.Fatalf("sweep = %d, %v; want 1", n, err)
	}
	var requested bool
	if err := fx.repo.DB.QueryRowContext(ctx, `SELECT cancel_requested_at IS NOT NULL FROM pipeline_runs WHERE id = $1`, foreign.ID).Scan(&requested); err != nil || requested {
		t.Fatalf("another pipeline's run: cancel requested=%v, %v; want untouched", requested, err)
	}
	if got, err := fx.repo.GetPipelineRun(ctx, foreign.ID); err != nil || got.Status != "running" {
		t.Fatalf("another pipeline's run = %+v, %v; want running", got, err)
	}
}

// 000033 down drops only the requests (the runs and their outcomes stay);
// up again restores the columns empty.
func TestMigration000033_DownAndUp(t *testing.T) {
	admin := testDB(t)
	name := "mig33_" + strings.ReplaceAll(uuid.NewString()[:8], "-", "")
	if _, err := admin.Exec(`CREATE DATABASE ` + name); err != nil {
		t.Fatalf("create scratch database: %v", err)
	}
	t.Cleanup(func() { _, _ = admin.Exec(`DROP DATABASE IF EXISTS ` + name + ` WITH (FORCE)`) })
	u, err := url.Parse(os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	db, err := sql.Open("pgx", u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}
	repo := &Repository{DB: db}
	ctx := context.Background()
	now := time.Now()
	p := &workspace.Pipeline{CustomerSlug: "m33", Name: "orders", SourceType: "rest_api", SourceConfig: []byte(`{}`), SourceCredentials: []byte(`{}`), DatasetName: "raw", Enabled: true, CreatedAt: now, UpdatedAt: now}
	if err := repo.CreatePipeline(ctx, p); err != nil {
		t.Fatal(err)
	}
	tr := &workspace.Transformation{CustomerSlug: "m33", Name: "marts", RepoRef: "main", CreatedAt: now, UpdatedAt: now}
	if err := repo.CreateTransformation(ctx, tr); err != nil {
		t.Fatal(err)
	}
	pr := &workspace.PipelineRun{PipelineID: p.ID, Status: "running", StartedAt: &now}
	if err := repo.CreatePipelineRun(ctx, pr); err != nil {
		t.Fatal(err)
	}
	trr := &workspace.TransformationRun{TransformationID: tr.ID, Status: "running", StartedAt: &now}
	if err := repo.CreateTransformationRun(ctx, trr); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE pipeline_runs SET cancel_requested_at = now() WHERE id = $1`, pr.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE transformation_runs SET cancel_requested_at = now() WHERE id = $1`, trr.ID); err != nil {
		t.Fatal(err)
	}

	m := migrator(t, db)
	if err := m.Migrate(32); err != nil {
		t.Fatalf("000033 down: %v", err)
	}
	for _, q := range []string{`SELECT status FROM pipeline_runs WHERE id = $1`, `SELECT status FROM transformation_runs WHERE id = $1`} {
		id := pr.ID
		if strings.Contains(q, "transformation") {
			id = trr.ID
		}
		var status string
		if err := db.QueryRow(q, id).Scan(&status); err != nil || status != "running" {
			t.Fatalf("%s after down = %s, %v; want running", q, status, err)
		}
	}
	for _, table := range []string{"pipeline_runs", "transformation_runs"} {
		if _, err := db.Exec(`SELECT cancel_requested_at FROM ` + table); err == nil {
			t.Fatalf("%s.cancel_requested_at survived down", table)
		}
	}
	if err := m.Up(); err != nil {
		t.Fatalf("000033 up again: %v", err)
	}
	var requested bool
	if err := db.QueryRow(`SELECT cancel_requested_at IS NOT NULL FROM pipeline_runs WHERE id = $1`, pr.ID).Scan(&requested); err != nil || requested {
		t.Fatalf("pipeline run's request after up again = %v, %v; want none", requested, err)
	}
}
