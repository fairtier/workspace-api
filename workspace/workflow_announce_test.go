package workspace_test

import (
	"context"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// A workflow failure is announced once per run by the path that claims it
// (ClaimWorkflowRunFailure), whichever path fails the run first. The
// concurrent case runs against Postgres (postgres/run_announce_db_test.go).

// The sweep failed a run, then the worker's own failed report of it arrives:
// the sweep announced the failure, the report announces nothing more.
func TestWorkflowService_SweepThenLateReportAnnouncesOnce(t *testing.T) {
	fx := newWorkflowFixture()
	alerts := &mockAlerter{}
	fx.svc.Alerts = alerts
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	ctx := context.Background()
	started := time.Now().Add(-9 * time.Hour)
	if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{
		ID: runA, WorkflowID: w.ID, Status: "running", StartedAt: &started,
		StepRuns: []workspace.WorkflowStepRun{stepRun(0, "pipeline", pipeAcme, "running")},
	}); err != nil {
		t.Fatal(err)
	}
	if n, err := fx.svc.SweepStuckRuns(ctx, "acme", workspace.WorkflowStuckPolicy{StepTimeout: 8 * time.Hour}); err != nil || n != 1 {
		t.Fatalf("SweepStuckRuns = %d, %v; want 1", n, err)
	}
	late := stepRun(0, "pipeline", pipeAcme, "failed")
	if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{
		ID: runA, WorkflowID: w.ID, Status: "failed", ErrorMessage: "source down",
		StepRuns: []workspace.WorkflowStepRun{late},
	}); err != nil {
		t.Fatal(err)
	}
	if len(fx.notes.notes) != 1 || len(alerts.calls) != 1 {
		t.Fatalf("notifications = %d, alerts = %d; want 1 and 1", len(fx.notes.notes), len(alerts.calls))
	}
}

// cancellingWorkflowStore cancels the sweep's context right after a run is
// written: a shutdown arriving between the commit and the announcement.
type cancellingWorkflowStore struct {
	*fakeWorkflowStore
	cancel context.CancelFunc
}

func (c *cancellingWorkflowStore) UpsertWorkflowRun(ctx context.Context, run *workspace.WorkflowRun) error {
	err := c.fakeWorkflowStore.UpsertWorkflowRun(ctx, run)
	if run.Status == workspace.RunStatusFailed {
		c.cancel()
	}
	return err
}

func (c *cancellingWorkflowStore) FailStuckWorkflowRun(ctx context.Context, runID string, fail func(*workspace.WorkflowRun) bool) (*workspace.WorkflowRun, error) {
	run, err := c.fakeWorkflowStore.FailStuckWorkflowRun(ctx, runID, fail)
	if run != nil {
		c.cancel()
	}
	return run, err
}

// ctxNotifier refuses a cancelled context, as the database insert behind a
// notification would.
type ctxNotifier struct{ recordingNotifier }

func (n *ctxNotifier) Notify(ctx context.Context, note workspace.Notification) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return n.recordingNotifier.Notify(ctx, note)
}

// The sweep's failed run is committed before a shutdown cancels the pass: it
// is announced anyway, or no later pass would find it to announce.
func TestWorkflowService_SweepAnnouncesPastShutdown(t *testing.T) {
	fx := newWorkflowFixture()
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	started := time.Now().Add(-9 * time.Hour)
	if err := fx.svc.ReportWorkflowRun(context.Background(), "acme", &workspace.WorkflowRun{
		ID: runA, WorkflowID: w.ID, Status: "running", StartedAt: &started,
		StepRuns: []workspace.WorkflowStepRun{stepRun(0, "pipeline", pipeAcme, "running")},
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	notes := &ctxNotifier{}
	fx.svc.Notifications = notes
	fx.svc.Workflows = &cancellingWorkflowStore{fakeWorkflowStore: fx.store, cancel: cancel}

	if n, err := fx.svc.SweepStuckRuns(ctx, "acme", workspace.WorkflowStuckPolicy{StepTimeout: 8 * time.Hour}); err != nil || n != 1 {
		t.Fatalf("SweepStuckRuns = %d, %v; want 1", n, err)
	}
	if ctx.Err() == nil {
		t.Fatal("the pass was not cancelled")
	}
	if len(notes.notes) != 1 {
		t.Fatalf("notifications = %d, want the committed failure announced", len(notes.notes))
	}
}
