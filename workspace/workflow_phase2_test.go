package workspace_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// Workflow Phase 2: cancel a run, and a failure policy per step.

func policyStep(id string, retries, delay int, onFailure string) workspace.WorkflowStep {
	s := pipeStep(id)
	s.Retries, s.RetryDelaySeconds, s.OnFailure = retries, delay, onFailure
	return s
}

func TestWorkflowService_StepPolicyValidation(t *testing.T) {
	cases := []struct {
		name      string
		step      workspace.WorkflowStep
		wantField string
	}{
		{"negative retries", policyStep(pipeAcme, -1, 0, ""), "steps[0].retries"},
		{"too many retries", policyStep(pipeAcme, workspace.MaxStepRetries+1, 0, ""), "steps[0].retries"},
		{"negative delay", policyStep(pipeAcme, 1, -1, ""), "steps[0].retry_delay_seconds"},
		{"too long a delay", policyStep(pipeAcme, 1, workspace.MaxStepRetryDelaySeconds+1, ""), "steps[0].retry_delay_seconds"},
		{"unknown on_failure", policyStep(pipeAcme, 0, 0, "ignore"), "steps[0].on_failure"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := newWorkflowFixture()
			_, err := fx.svc.CreateWorkflow(context.Background(), "user-acme", &workspace.Workflow{DisplayName: "x", Steps: []workspace.WorkflowStep{tc.step}})
			if got := invalidField(t, err); got != tc.wantField {
				t.Fatalf("field = %q, want %q (err %v)", got, tc.wantField, err)
			}
		})
	}
	fx := newWorkflowFixture()
	w := fx.create(t, "ok", policyStep(pipeAcme, workspace.MaxStepRetries, workspace.MaxStepRetryDelaySeconds, workspace.OnFailureContinue))
	if s := w.Steps[0]; s.Retries != 5 || s.RetryDelaySeconds != 3600 || s.OnFailure != workspace.OnFailureContinue {
		t.Fatalf("stored step = %+v, want the policy as sent", s)
	}
}

// An update that leaves a policy field unset keeps the stored step's, matched
// by target, not by position: an older client never clears what it does not
// know (README "Complete operations").
func TestWorkflowService_UpdateKeepsUnsetStepPolicy(t *testing.T) {
	fx := newWorkflowFixture()
	ctx := context.Background()
	w := fx.create(t, "nightly", policyStep(pipeAcme, 2, 60, workspace.OnFailureContinue), trStep(trAcme))

	// The steps reordered, sent as a client that knows no policy sends them.
	tr, p := trStep(trAcme), pipeStep(pipeAcme)
	tr.Keep = workspace.KeepRetries | workspace.KeepRetryDelay | workspace.KeepOnFailure
	p.Keep = tr.Keep
	upd := &workspace.Workflow{ID: w.ID, DisplayName: w.DisplayName, Enabled: true, Steps: []workspace.WorkflowStep{tr, p}, IfVersion: workspace.IfVersion(w.Version)}
	got, err := fx.svc.UpdateWorkflow(ctx, "user-acme", upd)
	if err != nil {
		t.Fatal(err)
	}
	if s := got.Steps[1]; s.RefID() != pipeAcme || s.Retries != 2 || s.RetryDelaySeconds != 60 || s.OnFailure != workspace.OnFailureContinue {
		t.Fatalf("moved step = %+v, want its policy kept", s)
	}
	if s := got.Steps[0]; s.Retries != 0 || s.RetryDelaySeconds != 0 || s.OnFailure != workspace.OnFailureStop {
		t.Fatalf("step without a policy = %+v, want the defaults", s)
	}

	// A field that is sent replaces; the others still keep.
	p = pipeStep(pipeAcme)
	p.Retries, p.Keep = 0, workspace.KeepRetryDelay|workspace.KeepOnFailure
	upd = &workspace.Workflow{ID: w.ID, DisplayName: w.DisplayName, Enabled: true, Steps: []workspace.WorkflowStep{p}, IfVersion: workspace.IfVersion(got.Version)}
	got, err = fx.svc.UpdateWorkflow(ctx, "user-acme", upd)
	if err != nil {
		t.Fatal(err)
	}
	if s := got.Steps[0]; s.Retries != 0 || s.RetryDelaySeconds != 60 || s.OnFailure != workspace.OnFailureContinue {
		t.Fatalf("step = %+v, want retries cleared and the rest kept", s)
	}
}

func TestWorkflowService_CancelPendingRun(t *testing.T) {
	fx := newWorkflowFixture()
	ctx := context.Background()
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	run, err := fx.svc.TriggerWorkflow(ctx, "user-acme", w.ID)
	if err != nil {
		t.Fatal(err)
	}
	got, err := fx.svc.CancelWorkflowRun(ctx, "user-acme", w.ID, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != workspace.RunStatusCancelled || got.CompletedAt == nil || got.CancelRequestedAt == nil {
		t.Fatalf("cancelled pending run = %+v, want cancelled, completed, with its cancel time", got)
	}
	// Nothing is served any more for it, and nobody is told.
	cfgs, err := fx.svc.GetWorkflowConfigs(ctx, "acme")
	if err != nil {
		t.Fatal(err)
	}
	if len(cfgs) != 1 || cfgs[0].PendingRunID != "" || cfgs[0].TriggerNow {
		t.Fatalf("configs = %+v, want the workflow without the cancelled Run-now", cfgs)
	}
	if cfgs[0].LastRunAt != nil {
		t.Fatalf("cron baseline = %v, want none: a run cancelled before it started ran nothing", cfgs[0].LastRunAt)
	}
	if len(fx.notes.notes) != 0 {
		t.Fatalf("notifications = %+v, want none for a cancel", fx.notes.notes)
	}

	// A worker that picked it up just before: its running report is late,
	// and the answer tells it to stop.
	cancel, err := fx.svc.ReportWorkflowRunCancel(ctx, "acme", &workspace.WorkflowRun{ID: run.ID, WorkflowID: w.ID, Status: "running"})
	if err != nil || !cancel {
		t.Fatalf("running report of a cancelled run = %v, %v; want cancel, no error", cancel, err)
	}
	if r := fx.store.runs[run.ID]; r.Status != workspace.RunStatusCancelled {
		t.Fatalf("run = %s after a late running report, want still cancelled", r.Status)
	}

	// A second cancel is refused: the run has finished.
	if _, err := fx.svc.CancelWorkflowRun(ctx, "user-acme", w.ID, run.ID); !errors.Is(err, workspace.ErrWorkflowRunAlreadyFinished) {
		t.Fatalf("cancel of a cancelled run = %v, want ErrWorkflowRunAlreadyFinished", err)
	}
}

func TestWorkflowService_CancelRunningRun(t *testing.T) {
	fx := newWorkflowFixture()
	ctx := context.Background()
	w := fx.create(t, "nightly", pipeStep(pipeAcme), pipeStep(pipe2))
	started := time.Now()
	report := &workspace.WorkflowRun{ID: runA, WorkflowID: w.ID, Status: "running", StartedAt: &started, StepRuns: []workspace.WorkflowStepRun{
		{Position: 0, Kind: workspace.StepKindPipeline, RefID: pipeAcme, Status: "running", StartedAt: &started, Attempt: 1},
		{Position: 1, Kind: workspace.StepKindPipeline, RefID: pipe2, Status: "pending"},
	}}
	if cancel, err := fx.svc.ReportWorkflowRunCancel(ctx, "acme", report); err != nil || cancel {
		t.Fatalf("running report = %v, %v; want no cancel", cancel, err)
	}
	got, err := fx.svc.CancelWorkflowRun(ctx, "user-acme", w.ID, runA)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != workspace.RunStatusRunning || got.CancelRequestedAt == nil {
		t.Fatalf("cancel of a running run = %+v, want running with the cancel marked", got)
	}
	first := *got.CancelRequestedAt
	again, err := fx.svc.CancelWorkflowRun(ctx, "user-acme", w.ID, runA)
	if err != nil || !again.CancelRequestedAt.Equal(first) {
		t.Fatalf("second cancel = %+v, %v; want the run unchanged", again, err)
	}
	// The worker's next progress report hears of it.
	if cancel, err := fx.svc.ReportWorkflowRunCancel(ctx, "acme", report); err != nil || !cancel {
		t.Fatalf("progress report after a cancel = %v, %v; want cancel", cancel, err)
	}
	// ... and stops the run: cancelled, announced by nobody.
	done := time.Now()
	final := &workspace.WorkflowRun{ID: runA, WorkflowID: w.ID, Status: "cancelled", CompletedAt: &done, ErrorMessage: "cancelled while step 1 ran", StepRuns: []workspace.WorkflowStepRun{
		{Position: 0, Kind: workspace.StepKindPipeline, RefID: pipeAcme, Status: "cancelled", StartedAt: &started, CompletedAt: &done, Attempt: 1},
		{Position: 1, Kind: workspace.StepKindPipeline, RefID: pipe2, Status: "skipped"},
	}}
	if cancel, err := fx.svc.ReportWorkflowRunCancel(ctx, "acme", final); err != nil || cancel {
		t.Fatalf("final cancelled report = %v, %v; want accepted, no cancel answer", cancel, err)
	}
	if r := fx.store.runs[runA]; r.Status != workspace.RunStatusCancelled || r.StepRuns[0].Status != workspace.RunStatusCancelled {
		t.Fatalf("run = %+v, want cancelled with its step cancelled", r)
	}
	if len(fx.notes.notes) != 0 {
		t.Fatalf("notifications = %+v, want none", fx.notes.notes)
	}
	// A late running report never reopens it.
	if err := fx.svc.ReportWorkflowRun(ctx, "acme", report); err != nil {
		t.Fatal(err)
	}
	if r := fx.store.runs[runA]; r.Status != workspace.RunStatusCancelled {
		t.Fatalf("run = %s after a late running report, want cancelled", r.Status)
	}
}

func TestWorkflowService_CancelRefusals(t *testing.T) {
	fx := newWorkflowFixture()
	ctx := context.Background()
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	other := fx.create(t, "other", pipeStep(pipe2))
	if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{ID: runA, WorkflowID: w.ID, Status: "success"}); err != nil {
		t.Fatal(err)
	}
	if _, err := fx.svc.CancelWorkflowRun(ctx, "user-acme", w.ID, runA); !errors.Is(err, workspace.ErrWorkflowRunAlreadyFinished) {
		t.Fatalf("cancel of a finished run = %v, want ErrWorkflowRunAlreadyFinished", err)
	}
	if _, err := fx.svc.CancelWorkflowRun(ctx, "user-acme", other.ID, runA); !errors.Is(err, workspace.ErrWorkflowRunNotFound) {
		t.Fatalf("cancel of another workflow's run = %v, want ErrWorkflowRunNotFound", err)
	}
	if _, err := fx.svc.CancelWorkflowRun(ctx, "user-acme", w.ID, "not-a-uuid"); !errors.Is(err, workspace.ErrWorkflowRunNotFound) {
		t.Fatalf("cancel of a malformed id = %v, want ErrWorkflowRunNotFound", err)
	}
	if _, err := fx.svc.CancelWorkflowRun(ctx, "user-evil", w.ID, runA); !errors.Is(err, workspace.ErrWorkflowNotFound) {
		t.Fatalf("cancel from another workspace = %v, want ErrWorkflowNotFound", err)
	}
}

// A run whose cancel the worker never acts on (it predates cancel, or is
// gone) is cancelled by the sweep, not failed, and nobody is told.
func TestWorkflowService_SweepCancelsAnUnheededCancel(t *testing.T) {
	fx := newWorkflowFixture()
	ctx := context.Background()
	w := fx.create(t, "nightly", pipeStep(pipeAcme), pipeStep(pipe2))
	started := time.Now()
	if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{ID: runA, WorkflowID: w.ID, Status: "running", StartedAt: &started, StepRuns: []workspace.WorkflowStepRun{
		{Position: 0, Kind: workspace.StepKindPipeline, RefID: pipeAcme, Status: "running", StartedAt: &started},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := fx.svc.CancelWorkflowRun(ctx, "user-acme", w.ID, runA); err != nil {
		t.Fatal(err)
	}
	policy := workspace.WorkflowStuckPolicy{StepTimeout: 24 * time.Hour, IdleGrace: time.Minute}
	if n, err := fx.svc.SweepStuckRuns(ctx, "acme", policy); err != nil || n != 0 {
		t.Fatalf("sweep right after the cancel = %d, %v; want nothing ended", n, err)
	}
	old := time.Now().Add(-2 * time.Minute)
	fx.store.runs[runA].CancelRequestedAt = &old
	if n, err := fx.svc.SweepStuckRuns(ctx, "acme", policy); err != nil || n != 1 {
		t.Fatalf("sweep after the grace = %d, %v; want 1", n, err)
	}
	r := fx.store.runs[runA]
	if r.Status != workspace.RunStatusCancelled || len(r.StepRuns) != 2 ||
		r.StepRuns[0].Status != workspace.RunStatusCancelled || r.StepRuns[1].Status != workspace.RunStatusSkipped {
		t.Fatalf("swept run = %+v, want cancelled, its running step cancelled, the next skipped", r)
	}
	if len(fx.notes.notes) != 0 {
		t.Fatalf("notifications = %+v, want none", fx.notes.notes)
	}
}

// A step's retries lengthen how long it may run before the sweep calls it
// dead: every attempt, plus every retry's wait.
func TestWorkflowStuckPolicy_StepRetriesLengthenTheTimeout(t *testing.T) {
	fx := newWorkflowFixture()
	ctx := context.Background()
	w := fx.create(t, "nightly", policyStep(pipeAcme, 2, 600, ""))
	// One attempt may take 1h; three attempts and 10 + 20 min of waits: 3h30.
	policy := workspace.WorkflowStuckPolicy{StepTimeout: time.Hour, IdleGrace: time.Minute}
	report := func(started time.Time) {
		t.Helper()
		if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{ID: runA, WorkflowID: w.ID, Status: "running", StartedAt: &started, StepRuns: []workspace.WorkflowStepRun{
			{Position: 0, Kind: workspace.StepKindPipeline, RefID: pipeAcme, Status: "running", StartedAt: &started, Attempt: 2},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	report(time.Now().Add(-3 * time.Hour))
	if n, err := fx.svc.SweepStuckRuns(ctx, "acme", policy); err != nil || n != 0 {
		t.Fatalf("sweep of a step 3h in with 2 retries = %d, %v; want kept", n, err)
	}
	report(time.Now().Add(-4 * time.Hour))
	if n, err := fx.svc.SweepStuckRuns(ctx, "acme", policy); err != nil || n != 1 {
		t.Fatalf("sweep of a step 4h in = %d, %v; want failed", n, err)
	}
	if r := fx.store.runs[runA]; r.Status != workspace.RunStatusFailed {
		t.Fatalf("run = %s, want failed (no cancel was asked for)", r.Status)
	}
	if len(fx.notes.notes) != 1 {
		t.Fatalf("notifications = %d, want the one failure", len(fx.notes.notes))
	}
}

// The sweep times a running step by the attempts its run was allowed (the
// step run's max_attempts snapshot), not by the step's retries as edited
// since: an edit during the run neither fails it early nor keeps it longer.
func TestWorkflowStuckPolicy_TimesAStepByItsRunsAllowance(t *testing.T) {
	fx := newWorkflowFixture()
	ctx := context.Background()
	w := fx.create(t, "nightly", policyStep(pipeAcme, 2, 0, ""))
	policy := workspace.WorkflowStuckPolicy{StepTimeout: time.Hour, IdleGrace: time.Minute}
	report := func(id string, started time.Time, maxAttempts int) {
		t.Helper()
		if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{ID: id, WorkflowID: w.ID, Status: "running", StartedAt: &started, StepRuns: []workspace.WorkflowStepRun{
			{Position: 0, Kind: workspace.StepKindPipeline, RefID: pipeAcme, Status: "running", StartedAt: &started, Attempt: 1, MaxAttempts: maxAttempts},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	// Allowed three attempts (3h); the step's retries are cut to none since.
	report(runA, time.Now().Add(-150*time.Minute), 3)
	fx.store.workflows[w.ID].Steps[0].Retries = 0
	if n, err := fx.svc.SweepStuckRuns(ctx, "acme", policy); err != nil || n != 0 {
		t.Fatalf("sweep of a step 2h30 into a 3-attempt allowance = %d, %v; want kept", n, err)
	}
	// Allowed one attempt (1h); the step's retries are raised to two since.
	fx.store.workflows[w.ID].Steps[0].Retries = 2
	runB := "44444444-4444-4444-8444-bbbbbbbbbbbb"
	report(runB, time.Now().Add(-90*time.Minute), 1)
	if n, err := fx.svc.SweepStuckRuns(ctx, "acme", policy); err != nil || n != 1 {
		t.Fatalf("sweep of a step 1h30 into a 1-attempt allowance = %d, %v; want failed", n, err)
	}
	if fx.store.runs[runA].Status != "running" || fx.store.runs[runB].Status != workspace.RunStatusFailed {
		t.Fatalf("runs = %s, %s; want the 3-attempt one kept and the 1-attempt one failed", fx.store.runs[runA].Status, fx.store.runs[runB].Status)
	}
}

func TestWorkflowService_ReportValidationPhase2(t *testing.T) {
	fx := newWorkflowFixture()
	ctx := context.Background()
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{ID: runA, WorkflowID: w.ID, Status: "running", StepRuns: []workspace.WorkflowStepRun{
		{Position: 0, Kind: workspace.StepKindPipeline, RefID: pipeAcme, Status: "running", Attempt: workspace.MaxStepRetries + 2},
	}})
	if got := invalidField(t, err); got != "step_runs[0].attempt" {
		t.Fatalf("field = %q, want step_runs[0].attempt", got)
	}
	// A cancel is never taken from a report.
	at := time.Now()
	if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{ID: runA, WorkflowID: w.ID, Status: "running", CancelRequestedAt: &at}); err != nil {
		t.Fatal(err)
	}
	if fx.store.runs[runA].CancelRequestedAt != nil {
		t.Fatal("a report set the run's cancel")
	}
}

// A cancel is final: a worker that did not hear of it (it predates cancel,
// or picked the run up as it was cancelled) and runs it to the end, or the
// server failing the run as stranded, never turns it into an announced
// failure.
func TestWorkflowService_CancelledRunStaysCancelled(t *testing.T) {
	fx := newWorkflowFixture()
	ctx := context.Background()
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	run, err := fx.svc.TriggerWorkflow(ctx, "user-acme", w.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fx.svc.CancelWorkflowRun(ctx, "user-acme", w.ID, run.ID); err != nil {
		t.Fatal(err)
	}
	done := time.Now()
	for _, status := range []string{"failed", "success"} {
		cancel, err := fx.svc.ReportWorkflowRunCancel(ctx, "acme", &workspace.WorkflowRun{ID: run.ID, WorkflowID: w.ID, Status: status, CompletedAt: &done, ErrorMessage: "boom"})
		if err != nil || !cancel {
			t.Fatalf("%s report of a cancelled run = %v, %v; want dropped with cancel", status, cancel, err)
		}
		if r := fx.store.runs[run.ID]; r.Status != workspace.RunStatusCancelled {
			t.Fatalf("run = %s after a %s report, want cancelled", r.Status, status)
		}
	}
	if len(fx.notes.notes) != 0 {
		t.Fatalf("notifications = %+v, want none", fx.notes.notes)
	}
}

// A run being cancelled that its worker reports failed before it heard of
// the cancel keeps the outcome, and nobody is told.
func TestWorkflowService_FailureOfARunBeingCancelledIsNotAnnounced(t *testing.T) {
	fx := newWorkflowFixture()
	ctx := context.Background()
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	started := time.Now()
	if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{ID: runA, WorkflowID: w.ID, Status: "running", StartedAt: &started}); err != nil {
		t.Fatal(err)
	}
	if _, err := fx.svc.CancelWorkflowRun(ctx, "user-acme", w.ID, runA); err != nil {
		t.Fatal(err)
	}
	done := time.Now()
	if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{ID: runA, WorkflowID: w.ID, Status: "failed", CompletedAt: &done, ErrorMessage: "boom"}); err != nil {
		t.Fatal(err)
	}
	if r := fx.store.runs[runA]; r.Status != workspace.RunStatusFailed {
		t.Fatalf("run = %s, want failed", r.Status)
	}
	if len(fx.notes.notes) != 0 {
		t.Fatalf("notifications = %+v, want none", fx.notes.notes)
	}
}

// The workflow carries its latest run's id and cancel, so a client can
// cancel it from the workflow; a report's allowance is bounded as attempt is.
func TestWorkflowService_LastRunIDAndMaxAttemptsBounds(t *testing.T) {
	fx := newWorkflowFixture()
	ctx := context.Background()
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	run, err := fx.svc.TriggerWorkflow(ctx, "user-acme", w.ID)
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := fx.svc.GetWorkflow(ctx, "user-acme", w.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.LastRunID != run.ID || got.LastRunCancelRequestedAt != nil {
		t.Fatalf("last run = %q, cancel %v; want %q, none", got.LastRunID, got.LastRunCancelRequestedAt, run.ID)
	}
	if _, err := fx.svc.CancelWorkflowRun(ctx, "user-acme", w.ID, run.ID); err != nil {
		t.Fatal(err)
	}
	if got, _, err = fx.svc.GetWorkflow(ctx, "user-acme", w.ID); err != nil || got.LastRunCancelRequestedAt == nil {
		t.Fatalf("after the cancel: cancel %v, %v; want set", got.LastRunCancelRequestedAt, err)
	}

	for _, n := range []int{-1, workspace.MaxStepRetries + 2} {
		err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{
			ID: "00000000-0000-4000-8000-000000000032", WorkflowID: w.ID, Status: workspace.RunStatusRunning,
			StepRuns: []workspace.WorkflowStepRun{{Position: 0, Kind: workspace.StepKindPipeline, RefID: pipeAcme, Status: workspace.RunStatusRunning, MaxAttempts: n}},
		})
		if got := invalidField(t, err); got != "step_runs[0].max_attempts" {
			t.Fatalf("max_attempts %d: field = %q, want step_runs[0].max_attempts (err %v)", n, got, err)
		}
	}
}
