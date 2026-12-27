package postgres

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A failure is announced by the one path that claims it (migration 000029):
// the claim is true once per failed run, never for a run that is not failed,
// and exactly once under concurrent claims. Real Postgres (TEST_DATABASE_URL).

func TestClaimPipelineRunFailure(t *testing.T) {
	r, pipelineID := stuckFixture(t, "claim-failure")
	ctx := context.Background()
	running := insertRunning(t, r, pipelineID, time.Minute, time.Minute)

	if first, err := r.ClaimPipelineRunFailure(ctx, running); err != nil || first {
		t.Fatalf("claim of a running run = %v, %v; want false", first, err)
	}
	runs, err := r.FailStuckRunningRuns(ctx, "claim-failure", 0)
	if err != nil || len(runs) != 1 {
		t.Fatalf("FailStuckRunningRuns = %d runs, %v", len(runs), err)
	}

	var wins atomic.Int32
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			first, err := r.ClaimPipelineRunFailure(ctx, running)
			if err != nil {
				t.Errorf("claim: %v", err)
			}
			if first {
				wins.Add(1)
			}
		})
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("concurrent claims won = %d, want 1", wins.Load())
	}
	if first, err := r.ClaimPipelineRunFailure(ctx, running); err != nil || first {
		t.Fatalf("a later claim = %v, %v; want false", first, err)
	}
}

func TestClaimTransformationRunFailure(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()
	run := insertRunningTransformation(t, fx.repo, fx.tr, time.Minute, time.Minute)

	if first, err := fx.repo.ClaimTransformationRunFailure(ctx, run); err != nil || first {
		t.Fatalf("claim of a running run = %v, %v; want false", first, err)
	}
	if _, err := fx.repo.FailStuckTransformationRuns(ctx, fx.slug, 0, "lost"); err != nil {
		t.Fatal(err)
	}
	if first, err := fx.repo.ClaimTransformationRunFailure(ctx, run); err != nil || !first {
		t.Fatalf("first claim of a failed run = %v, %v; want true", first, err)
	}
	if first, err := fx.repo.ClaimTransformationRunFailure(ctx, run); err != nil || first {
		t.Fatalf("second claim = %v, %v; want false", first, err)
	}
}
