package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// FailStuckTransformationRuns, like the pipeline sweep, decides from
// timestamps alone, so it is shown against real Postgres (TEST_DATABASE_URL).

// insertRunningTransformation adds a 'running' run whose started_at and
// created_at lie the given distances in the past.
func insertRunningTransformation(t *testing.T, r *Repository, id workspace.TransformationID, startedAgo, createdAgo time.Duration) string {
	t.Helper()
	var runID string
	if err := r.DB.QueryRow(
		`INSERT INTO transformation_runs (transformation_id, status, started_at, created_at)
		 VALUES ($1, 'running', now() - make_interval(secs => $2), now() - make_interval(secs => $3))
		 RETURNING id`,
		id, startedAgo.Seconds(), createdAgo.Seconds(),
	).Scan(&runID); err != nil {
		t.Fatalf("insert run: %v", err)
	}
	return runID
}

func transformationRunStatus(t *testing.T, r *Repository, id string) (status, errMsg string) {
	t.Helper()
	if err := r.DB.QueryRow(`SELECT status, error_message FROM transformation_runs WHERE id = $1`, id).Scan(&status, &errMsg); err != nil {
		t.Fatalf("read run: %v", err)
	}
	return status, errMsg
}

func TestFailStuckTransformationRunsSweepsOldRun(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	dead := insertRunningTransformation(t, fx.repo, fx.tr, 4*time.Hour, 4*time.Hour)
	live := insertRunningTransformation(t, fx.repo, fx.tr, 10*time.Minute, 10*time.Minute)

	runs, err := fx.repo.FailStuckTransformationRuns(context.Background(), fx.slug, 3*time.Hour, "worker never reported")
	if err != nil {
		t.Fatalf("FailStuckTransformationRuns: %v", err)
	}
	if len(runs) != 1 || runs[0].ID != dead {
		t.Fatalf("swept = %+v, want only %s", runs, dead)
	}
	got := runs[0]
	if got.Status != "failed" || got.ErrorMessage != "worker never reported" || got.TransformationID != fx.tr ||
		got.StartedAt == nil || got.CompletedAt == nil {
		t.Errorf("returned run = %+v, want failed with the message, its transformation and both timestamps", got)
	}
	if status, msg := transformationRunStatus(t, fx.repo, dead); status != "failed" || msg != "worker never reported" {
		t.Errorf("old run = %q/%q, want failed with the message", status, msg)
	}
	if status, _ := transformationRunStatus(t, fx.repo, live); status != "running" {
		t.Errorf("recent run status = %q, want running", status)
	}
}

// A Run-now queued long before the worker reached it has an old created_at,
// but the worker stamps started_at when the run really begins: the sweep
// measures from the newer of the two.
func TestFailStuckTransformationRunsMeasuresFromNewerOfStartedAndCreated(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	queued := insertRunningTransformation(t, fx.repo, fx.tr, 5*time.Minute, 6*time.Hour)

	runs, err := fx.repo.FailStuckTransformationRuns(context.Background(), fx.slug, 3*time.Hour, "x")
	if err != nil {
		t.Fatalf("FailStuckTransformationRuns: %v", err)
	}
	if len(runs) != 0 {
		t.Errorf("swept = %d, want 0", len(runs))
	}
	if status, _ := transformationRunStatus(t, fx.repo, queued); status != "running" {
		t.Errorf("run started 5m ago (queued 6h ago) = %q, want running", status)
	}
}

// A box sweeps its own slug only; terminal and pending rows are never touched.
func TestFailStuckTransformationRunsScopesAndSkipsOtherStatuses(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	dead := insertRunningTransformation(t, fx.repo, fx.tr, 4*time.Hour, 4*time.Hour)
	for _, status := range []string{"pending", "success", "failed"} {
		if _, err := fx.repo.DB.Exec(
			`INSERT INTO transformation_runs (transformation_id, status, created_at) VALUES ($1, $2, now() - interval '5 hours')`,
			fx.tr, status,
		); err != nil {
			t.Fatalf("insert %s run: %v", status, err)
		}
	}

	runs, err := fx.repo.FailStuckTransformationRuns(context.Background(), "someone-else", time.Hour, "x")
	if err != nil || len(runs) != 0 {
		t.Fatalf("other slug: swept %d, err %v; want 0", len(runs), err)
	}
	if status, _ := transformationRunStatus(t, fx.repo, dead); status != "running" {
		t.Fatalf("another slug's sweep failed this run: %q", status)
	}
	runs, err = fx.repo.FailStuckTransformationRuns(context.Background(), fx.slug, time.Hour, "x")
	if err != nil || len(runs) != 1 || runs[0].ID != dead {
		t.Fatalf("own slug: swept %+v, err %v; want only %s", runs, err, dead)
	}
	// Swept once, it is no longer running: a second pass finds nothing.
	if again, err := fx.repo.FailStuckTransformationRuns(context.Background(), fx.slug, time.Hour, "x"); err != nil || len(again) != 0 {
		t.Fatalf("second pass: swept %d, err %v; want 0", len(again), err)
	}
}

// An empty slug sweeps every workspace (a central deployment).
func TestFailStuckTransformationRunsEmptySlugSweepsAll(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	dead := insertRunningTransformation(t, fx.repo, fx.tr, 4*time.Hour, 4*time.Hour)
	runs, err := fx.repo.FailStuckTransformationRuns(context.Background(), "", time.Hour, "x")
	if err != nil {
		t.Fatalf("FailStuckTransformationRuns: %v", err)
	}
	found := false
	for _, r := range runs {
		found = found || r.ID == dead
	}
	if !found {
		t.Errorf("empty slug did not sweep %s", dead)
	}
}

// The worker's late report corrects a run the sweep got wrong: the update is
// on the run id, not conditional on the row still being 'running'.
func TestSweptTransformationRunIsCorrectedByLaterReport(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	id := insertRunningTransformation(t, fx.repo, fx.tr, 4*time.Hour, 4*time.Hour)
	if _, err := fx.repo.FailStuckTransformationRuns(context.Background(), fx.slug, time.Hour, "x"); err != nil {
		t.Fatalf("FailStuckTransformationRuns: %v", err)
	}

	done := time.Now()
	if err := fx.repo.UpdateTransformationRun(context.Background(), &workspace.TransformationRun{
		ID: id, TransformationID: fx.tr, Status: "success", CompletedAt: &done, ModelsTotal: 3,
	}); err != nil {
		t.Fatalf("UpdateTransformationRun: %v", err)
	}
	if status, msg := transformationRunStatus(t, fx.repo, id); status != "success" || msg != "" {
		t.Errorf("after success report: %q/%q, want success with no error", status, msg)
	}
}
