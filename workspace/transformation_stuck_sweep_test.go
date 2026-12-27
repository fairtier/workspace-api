package workspace_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// stuckTransformationRepo records what the sweep asked for and answers with
// the runs a real UPDATE ... RETURNING would have failed.
type stuckTransformationRepo struct {
	mockTransformationRepo
	gotSlug      string
	gotOlderThan time.Duration
	gotMessage   string
	calls        int
	swept        []workspace.TransformationRun
	err          error
}

func newStuckTransformationRepo(swept []workspace.TransformationRun, err error) *stuckTransformationRepo {
	r := &stuckTransformationRepo{swept: swept, err: err}
	r.getTransformationFn = func(_ context.Context, id workspace.TransformationID) (*workspace.Transformation, error) {
		return &workspace.Transformation{ID: id, CustomerSlug: "acme", Name: "orders-model", DisplayName: "Orders model"}, nil
	}
	r.failStuckTransformationRunsFn = func(_ context.Context, slug string, olderThan time.Duration, msg string) ([]workspace.TransformationRun, error) {
		r.calls++
		r.gotSlug, r.gotOlderThan, r.gotMessage = slug, olderThan, msg
		for i := range r.swept {
			r.swept[i].Status, r.swept[i].ErrorMessage = "failed", msg
		}
		return r.swept, r.err
	}
	return r
}

func sweeperFor(repo *stuckTransformationRepo, n workspace.Notifier, slug string, timeout time.Duration) *workspace.TransformationStuckRunSweeper {
	return &workspace.TransformationStuckRunSweeper{
		Service: &workspace.TransformationService{
			Transformations: repo,
			Notifications:   n,
			Logger:          slog.New(slog.DiscardHandler),
		},
		Slug:    slug,
		Timeout: timeout,
		Logger:  slog.New(slog.DiscardHandler),
	}
}

func TestTransformationStuckRunSweepPassesTimeoutAndSlug(t *testing.T) {
	repo := newStuckTransformationRepo(nil, nil)
	s := sweeperFor(repo, nil, "acme", 4*time.Hour)

	if err := s.SweepOnce(context.Background()); err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if repo.calls != 1 {
		t.Errorf("FailStuckTransformationRuns calls = %d, want 1", repo.calls)
	}
	if repo.gotSlug != "acme" {
		t.Errorf("customerSlug = %q, want acme", repo.gotSlug)
	}
	if repo.gotOlderThan != 4*time.Hour {
		t.Errorf("olderThan = %s, want 4h", repo.gotOlderThan)
	}
}

func TestTransformationStuckRunSweepDefaultTimeout(t *testing.T) {
	repo := newStuckTransformationRepo(nil, nil)
	s := sweeperFor(repo, nil, "", 0)

	if err := s.SweepOnce(context.Background()); err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if repo.gotOlderThan != workspace.DefaultTransformationStuckRunTimeout {
		t.Errorf("olderThan = %s, want default %s", repo.gotOlderThan, workspace.DefaultTransformationStuckRunTimeout)
	}
	if repo.gotSlug != "" {
		t.Errorf("customerSlug = %q, want empty (all workspaces)", repo.gotSlug)
	}
}

func TestTransformationStuckRunSweepPropagatesError(t *testing.T) {
	repo := newStuckTransformationRepo(nil, errors.New("boom"))
	s := sweeperFor(repo, nil, "acme", 0)

	if err := s.SweepOnce(context.Background()); err == nil {
		t.Fatal("SweepOnce: want error, got nil")
	}
}

// A swept run raises exactly the notification a failed report would: one per
// run, the transformation's own type, title and link, and the sweep's error
// as the body, which says the worker never reported back.
func TestTransformationStuckRunSweepNotifiesEachFailedRun(t *testing.T) {
	started := time.Now().Add(-5 * time.Hour)
	repo := newStuckTransformationRepo([]workspace.TransformationRun{
		{ID: "run-1", TransformationID: "tf-1", StartedAt: &started},
		{ID: "run-2", TransformationID: "tf-2", StartedAt: &started},
	}, nil)
	var notes []workspace.Notification
	s := sweeperFor(repo, notifierFunc(func(_ context.Context, n workspace.Notification) error {
		notes = append(notes, n)
		return nil
	}), "acme", 3*time.Hour)

	if err := s.SweepOnce(context.Background()); err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if len(notes) != 2 {
		t.Fatalf("notifications = %d, want 2", len(notes))
	}
	n := notes[0]
	if n.Type != "transformation_run" || n.CustomerSlug != "acme" {
		t.Errorf("notification type/slug = %q/%q, want transformation_run/acme", n.Type, n.CustomerSlug)
	}
	if n.Title != `Transformation "Orders model" failed` {
		t.Errorf("Title = %q", n.Title)
	}
	if n.Link != "/transformations?transformation=tf-1" {
		t.Errorf("Link = %q", n.Link)
	}
	if n.Body != repo.gotMessage {
		t.Errorf("Body = %q, want the recorded error %q", n.Body, repo.gotMessage)
	}
	for _, want := range []string{"never reported a result", "interrupted or lost contact", "after 3 hours"} {
		if !strings.Contains(repo.gotMessage, want) {
			t.Errorf("error message %q lacks %q", repo.gotMessage, want)
		}
	}
}

// A run the sweep already failed is no longer "running", so the next pass
// finds nothing: one notification per dead run, not one per tick.
func TestTransformationStuckRunSweepNotifiesOncePerRun(t *testing.T) {
	started := time.Now().Add(-5 * time.Hour)
	repo := newStuckTransformationRepo([]workspace.TransformationRun{{ID: "run-1", TransformationID: "tf-1", StartedAt: &started}}, nil)
	notified := 0
	s := sweeperFor(repo, notifierFunc(func(context.Context, workspace.Notification) error {
		notified++
		repo.swept = nil // the row now reads failed
		return nil
	}), "acme", 0)
	for range 2 {
		if err := s.SweepOnce(context.Background()); err != nil {
			t.Fatalf("SweepOnce: %v", err)
		}
	}
	if notified != 1 {
		t.Errorf("notifications over two passes = %d, want 1", notified)
	}
}

// The sweep failed a run, then the worker's own failed report of it
// arrives: the failure was announced by the sweep, and the report announces
// nothing more — neither the notification nor the alert.
func TestTransformationStuckRunSweepThenLateReportAnnouncesOnce(t *testing.T) {
	started := time.Now().Add(-5 * time.Hour)
	repo := newStuckTransformationRepo([]workspace.TransformationRun{{ID: "run-1", TransformationID: "tf-1", StartedAt: &started}}, nil)
	repo.updateTransformationRunFn = func(context.Context, *workspace.TransformationRun) error { return nil }
	notified := 0
	s := sweeperFor(repo, notifierFunc(func(context.Context, workspace.Notification) error {
		notified++
		return nil
	}), "acme", 0)
	alerter := &mockAlerter{}
	s.Service.Alerts = alerter

	if err := s.SweepOnce(context.Background()); err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	late := &workspace.TransformationRun{ID: "run-1", TransformationID: "tf-1", Status: "failed", ErrorMessage: "dbt: killed"}
	if err := s.Service.ReportTransformationRun(context.Background(), "", late); err != nil {
		t.Fatalf("ReportTransformationRun: %v", err)
	}
	if notified != 1 || len(alerter.calls) != 1 {
		t.Errorf("notifications = %d, alerts = %d, want 1 and 1", notified, len(alerter.calls))
	}
}

func TestTransformationStuckRunSweepNoRunsNoNotification(t *testing.T) {
	repo := newStuckTransformationRepo(nil, nil)
	notified := false
	s := sweeperFor(repo, notifierFunc(func(context.Context, workspace.Notification) error {
		notified = true
		return nil
	}), "acme", 0)

	if err := s.SweepOnce(context.Background()); err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if notified {
		t.Error("a sweep that failed nothing raised a notification")
	}
}

// The worker allows one dbt run TRANSFORMATION_RUN_TIMEOUT_SECONDS (2h by
// default) and never retries it, so the default sweep must outlast that.
func TestDefaultTransformationStuckRunTimeoutOutlastsWorkerRun(t *testing.T) {
	const workerDefaultMaxRun = 2 * time.Hour
	if workspace.DefaultTransformationStuckRunTimeout <= workerDefaultMaxRun {
		t.Fatalf("DefaultTransformationStuckRunTimeout = %s, want > %s", workspace.DefaultTransformationStuckRunTimeout, workerDefaultMaxRun)
	}
	got, warning := workspace.StuckRunTimeoutFor(workspace.TransformationWorkerRunLimits(workspace.DefaultTransformationRunTimeout), 0)
	if got != workspace.DefaultTransformationStuckRunTimeout || warning != "" {
		t.Errorf("StuckRunTimeoutFor(transformation defaults, 0) = %s, %q; want %s, no warning",
			got, warning, workspace.DefaultTransformationStuckRunTimeout)
	}
}

func TestTransformationStuckRunTimeoutFor(t *testing.T) {
	limits := workspace.TransformationWorkerRunLimits(2 * time.Hour)
	tests := []struct {
		name        string
		limits      workspace.WorkerRunLimits
		override    time.Duration
		want        time.Duration
		wantWarning bool
	}{
		{name: "derived when unset", limits: limits, want: 3 * time.Hour},
		{name: "override above floor kept", limits: limits, override: 5 * time.Hour, want: 5 * time.Hour},
		{name: "override below floor raised", limits: limits, override: time.Hour, want: 3 * time.Hour, wantWarning: true},
		{name: "no worker limit disables the sweep", limits: workspace.TransformationWorkerRunLimits(0), want: 0, wantWarning: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, warning := workspace.StuckRunTimeoutFor(tt.limits, tt.override)
			if got != tt.want {
				t.Errorf("timeout = %s, want %s", got, tt.want)
			}
			if (warning != "") != tt.wantWarning {
				t.Errorf("warning = %q, want warning: %v", warning, tt.wantWarning)
			}
		})
	}
}

// A run the sweep ends cancelled (its workflow run's cancel went unheeded)
// is announced by nobody.
func TestTransformationStuckRunSweepAnnouncesNoCancelledRun(t *testing.T) {
	repo := newStuckTransformationRepo(nil, nil)
	repo.failStuckTransformationRunsFn = func(context.Context, string, time.Duration, string) ([]workspace.TransformationRun, error) {
		return []workspace.TransformationRun{{ID: "run-1", TransformationID: "tr-1", Status: workspace.RunStatusCancelled, ErrorMessage: workspace.StuckRunCancelledMessage}}, nil
	}
	notes := &recordingNotifier{}
	if err := sweeperFor(repo, notes, "acme", time.Hour).SweepOnce(context.Background()); err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if len(notes.notes) != 0 {
		t.Fatalf("notifications = %+v, want none", notes.notes)
	}
}
