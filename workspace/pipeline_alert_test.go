package workspace_test

import (
	"context"
	"log/slog"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

// mockAlerter records AlertRunFailure calls (workspace.FailureAlerter).
type mockAlerter struct {
	calls []string
}

func (m *mockAlerter) AlertRunFailure(_ context.Context, f workspace.RunFailure) error {
	m.calls = append(m.calls, f.DisplayName)
	return nil
}

// notifyRun (via ReportPipelineRun) must only reach the alerter on failures.
// The senders are covered by their own tests: the relay client in package
// relay, the failure webhook in alert_webhook_test.go and package webhook.
func TestPipelineService_ReportPipelineRun_EmailAlerts(t *testing.T) {
	pipe := &workspace.Pipeline{ID: "pipe-1", CustomerSlug: "acme", Name: "nightly", DisplayName: "nightly"}

	newPipelines := func() *mockPipelineRepo {
		return &mockPipelineRepo{
			getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
				return pipe, nil
			},
			createPipelineRunFn: func(context.Context, *workspace.PipelineRun) error { return nil },
		}
	}

	t.Run("failed run triggers an alert", func(t *testing.T) {
		alerter := &mockAlerter{}
		svc := &workspace.PipelineService{
			Pipelines: newPipelines(),
			Alerts:    alerter,
			Logger:    slog.Default(),
		}

		run := &workspace.PipelineRun{PipelineID: "pipe-1", Status: "failed", ErrorMessage: "boom"}
		if err := svc.ReportPipelineRun(context.Background(), "", run); err != nil {
			t.Fatalf("ReportPipelineRun() error = %v", err)
		}
		if len(alerter.calls) != 1 {
			t.Fatalf("alert calls = %d, want 1", len(alerter.calls))
		}
	})

	t.Run("success run never reaches the alerter", func(t *testing.T) {
		alerter := &mockAlerter{}
		svc := &workspace.PipelineService{
			Pipelines: newPipelines(),
			Alerts:    alerter,
			Logger:    slog.Default(),
		}

		run := &workspace.PipelineRun{PipelineID: "pipe-1", Status: "success", RowsLoaded: 5}
		if err := svc.ReportPipelineRun(context.Background(), "", run); err != nil {
			t.Fatalf("ReportPipelineRun() error = %v", err)
		}
		if len(alerter.calls) != 0 {
			t.Errorf("alert calls = %d, want 0 on success", len(alerter.calls))
		}
	})
}

// A failure is announced once per run: a repeated failed report of the same
// run (the worker retrying its report, or reporting after the sweep) raises
// no second notification or alert. A later success of the run is announced.
func TestPipelineService_ReportPipelineRun_AnnouncesAFailureOnce(t *testing.T) {
	pipe := &workspace.Pipeline{ID: "pipe-1", CustomerSlug: "acme", Name: "nightly", DisplayName: "Nightly"}
	repo := &mockPipelineRepo{
		getPipelineFn:       func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) { return pipe, nil },
		updatePipelineRunFn: func(context.Context, *workspace.PipelineRun) error { return nil },
	}
	alerter := &mockAlerter{}
	notes := &recordingNotifier{}
	svc := &workspace.PipelineService{Pipelines: repo, Alerts: alerter, Notifications: notes, Logger: slog.Default()}

	for range 2 {
		run := &workspace.PipelineRun{ID: "run-1", PipelineID: "pipe-1", Status: "failed", ErrorMessage: "boom"}
		if err := svc.ReportPipelineRun(context.Background(), "", run); err != nil {
			t.Fatalf("ReportPipelineRun: %v", err)
		}
	}
	if len(alerter.calls) != 1 || len(notes.notes) != 1 {
		t.Fatalf("alerts = %d, notifications = %d, want 1 and 1", len(alerter.calls), len(notes.notes))
	}

	other := &workspace.PipelineRun{ID: "run-2", PipelineID: "pipe-1", Status: "failed", ErrorMessage: "boom"}
	if err := svc.ReportPipelineRun(context.Background(), "", other); err != nil {
		t.Fatal(err)
	}
	if len(alerter.calls) != 2 {
		t.Errorf("another run's failure: alerts = %d, want 2", len(alerter.calls))
	}

	ok := &workspace.PipelineRun{ID: "run-1", PipelineID: "pipe-1", Status: "success"}
	if err := svc.ReportPipelineRun(context.Background(), "", ok); err != nil {
		t.Fatal(err)
	}
	if len(notes.notes) != 3 || notes.notes[2].Title != `Pipeline "Nightly" succeeded` {
		t.Errorf("notifications = %+v, want the success announced", notes.notes)
	}
}

// A success is announced once per run too: a success report resent because
// its answer was lost raises no second "succeeded" notification.
func TestPipelineService_ReportPipelineRun_AnnouncesASuccessOnce(t *testing.T) {
	pipe := &workspace.Pipeline{ID: "pipe-1", CustomerSlug: "acme", Name: "nightly", DisplayName: "Nightly"}
	repo := &mockPipelineRepo{
		getPipelineFn:       func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) { return pipe, nil },
		updatePipelineRunFn: func(context.Context, *workspace.PipelineRun) error { return nil },
	}
	notes := &recordingNotifier{}
	svc := &workspace.PipelineService{Pipelines: repo, Notifications: notes, Logger: slog.Default()}

	for range 2 {
		run := &workspace.PipelineRun{ID: "run-1", PipelineID: "pipe-1", Status: "success", RowsLoaded: 3}
		if err := svc.ReportPipelineRun(context.Background(), "", run); err != nil {
			t.Fatalf("ReportPipelineRun: %v", err)
		}
	}
	if len(notes.notes) != 1 || notes.notes[0].Title != `Pipeline "Nightly" succeeded` {
		t.Fatalf("notifications = %+v, want one success", notes.notes)
	}
}
