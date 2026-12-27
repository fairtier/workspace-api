package workspace_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// --- Mock implementations ---

type mockTransformationRepo struct {
	createTransformationFn          func(ctx context.Context, t *workspace.Transformation) error
	getTransformationFn             func(ctx context.Context, id workspace.TransformationID) (*workspace.Transformation, error)
	listTransformationsByCustomerFn func(ctx context.Context, customerSlug string) ([]workspace.Transformation, error)
	updateTransformationFn          func(ctx context.Context, t *workspace.Transformation) error
	deleteTransformationFn          func(ctx context.Context, id workspace.TransformationID) error
	transformationDependantsFn      func(ctx context.Context, id workspace.TransformationID) ([]workspace.Dependant, error)
	getEnabledTransformationsFn     func(ctx context.Context, customerSlug string) ([]workspace.Transformation, error)
	createTransformationRunFn       func(ctx context.Context, run *workspace.TransformationRun) error
	updateTransformationRunFn       func(ctx context.Context, run *workspace.TransformationRun) error
	listRecentTransformationRunsFn  func(ctx context.Context, id workspace.TransformationID, limit int) ([]workspace.TransformationRun, error)
	// written is each transformation as its last create or update left it.
	written                       map[workspace.TransformationID]*workspace.Transformation
	getPendingTransformationRunFn func(ctx context.Context, id workspace.TransformationID) (*workspace.TransformationRun, error)
	failStuckTransformationRunsFn func(ctx context.Context, customerSlug string, olderThan time.Duration, message string) ([]workspace.TransformationRun, error)
	claimed                       claimedRuns
}

func (m *mockTransformationRepo) ClaimTransformationRunFailure(_ context.Context, runID string) (bool, error) {
	return m.claimed.claim(runID), nil
}

func (m *mockTransformationRepo) ClaimTransformationRunSuccess(_ context.Context, runID string) (bool, error) {
	return m.claimed.claim(successClaim(runID)), nil
}

func (m *mockTransformationRepo) FailStuckTransformationRuns(ctx context.Context, customerSlug string, olderThan time.Duration, message string) ([]workspace.TransformationRun, error) {
	if m.failStuckTransformationRunsFn == nil {
		return nil, nil
	}
	return m.failStuckTransformationRunsFn(ctx, customerSlug, olderThan, message)
}

func (m *mockTransformationRepo) GetPendingTransformationRun(ctx context.Context, id workspace.TransformationID) (*workspace.TransformationRun, error) {
	if m.getPendingTransformationRunFn == nil {
		return nil, nil
	}
	return m.getPendingTransformationRunFn(ctx, id)
}

func (m *mockTransformationRepo) CreateTransformation(ctx context.Context, t *workspace.Transformation) error {
	if err := m.createTransformationFn(ctx, t); err != nil {
		return err
	}
	if t.ID == "" {
		// A store gives every row an id; the read-back finds it by it.
		t.ID = workspace.TransformationID(fmt.Sprintf("mock-%d", len(m.written)+1))
	}
	m.remember(t)
	return nil
}

// remember keeps a copy of a row a write stored: what GetTransformation then
// returns, as a store would (a save answers with its read-back).
func (m *mockTransformationRepo) remember(t *workspace.Transformation) {
	if m.written == nil {
		m.written = map[workspace.TransformationID]*workspace.Transformation{}
	}
	cp := *t
	m.written[t.ID] = &cp
}

// GetTransformation defaults to a scan of listTransformationsByCustomerFn
// (whose slug argument the mocks ignore); a row neither has is what a write
// stored.
// A getTransformationFn that answers a fixed row hides a save's read-back:
// give it the rows its update function writes (memTransformations).
func (m *mockTransformationRepo) GetTransformation(ctx context.Context, id workspace.TransformationID) (*workspace.Transformation, error) {
	if m.getTransformationFn != nil {
		t, err := m.getTransformationFn(ctx, id)
		if !errors.Is(err, workspace.ErrTransformationNotFound) {
			return t, err
		}
	} else if m.listTransformationsByCustomerFn != nil {
		all, err := m.listTransformationsByCustomerFn(ctx, "")
		if err != nil {
			return nil, err
		}
		for i := range all {
			if all[i].ID == id {
				return &all[i], nil
			}
		}
	}
	if t, ok := m.written[id]; ok {
		cp := *t
		return &cp, nil
	}
	return nil, workspace.ErrTransformationNotFound
}

func (m *mockTransformationRepo) GetTransformationByName(ctx context.Context, customerSlug, name string) (*workspace.Transformation, error) {
	if m.listTransformationsByCustomerFn == nil {
		return nil, workspace.ErrTransformationNotFound
	}
	all, err := m.listTransformationsByCustomerFn(ctx, customerSlug)
	if err != nil {
		return nil, err
	}
	for i := range all {
		if all[i].Name == name {
			return &all[i], nil
		}
	}
	return nil, workspace.ErrTransformationNotFound
}

func (m *mockTransformationRepo) ListTransformationsByCustomer(ctx context.Context, customerSlug string) ([]workspace.Transformation, error) {
	if m.listTransformationsByCustomerFn == nil {
		return nil, nil // a test that never lists: no transformation holds a name
	}
	// Like Postgres's list, no git credentials; the Get defaults return the
	// rows whole.
	ts, err := m.listTransformationsByCustomerFn(ctx, customerSlug)
	out := make([]workspace.Transformation, len(ts))
	for i, t := range ts {
		t.GitCredentials = nil
		out[i] = t
	}
	return out, err
}

func (m *mockTransformationRepo) UpdateTransformation(ctx context.Context, t *workspace.Transformation) error {
	if err := m.updateTransformationFn(ctx, t); err != nil {
		return err
	}
	m.remember(t)
	return nil
}

// SetTransformationEnabled is mockPipelineRepo.SetPipelineEnabled for a
// transformation.
func (m *mockTransformationRepo) SetTransformationEnabled(ctx context.Context, id workspace.TransformationID, enabled bool, at time.Time, pre workspace.Precondition) (int64, error) {
	t, err := m.GetTransformation(ctx, id)
	if err != nil {
		return 0, err
	}
	if err := pre.Check("transformation", t.Version); err != nil {
		return 0, err
	}
	t.Enabled, t.UpdatedAt = enabled, at
	t.Version++
	m.remember(t)
	return t.Version, nil
}

func (m *mockTransformationRepo) TransformationDependants(ctx context.Context, id workspace.TransformationID) ([]workspace.Dependant, error) {
	if m.transformationDependantsFn == nil {
		return nil, nil
	}
	return m.transformationDependantsFn(ctx, id)
}

func (m *mockTransformationRepo) DeleteTransformation(ctx context.Context, id workspace.TransformationID, _ workspace.Precondition) error {
	return m.deleteTransformationFn(ctx, id)
}

func (m *mockTransformationRepo) GetEnabledTransformations(ctx context.Context, customerSlug string) ([]workspace.Transformation, error) {
	return m.getEnabledTransformationsFn(ctx, customerSlug)
}

func (m *mockTransformationRepo) CreateTransformationRun(ctx context.Context, run *workspace.TransformationRun) error {
	return m.createTransformationRunFn(ctx, run)
}

func (m *mockTransformationRepo) UpdateTransformationRun(ctx context.Context, run *workspace.TransformationRun) error {
	return m.updateTransformationRunFn(ctx, run)
}

func (m *mockTransformationRepo) ListRecentTransformationRuns(ctx context.Context, id workspace.TransformationID, limit int) ([]workspace.TransformationRun, error) {
	if m.listRecentTransformationRunsFn == nil {
		return nil, nil // no runs: a save's answer reads them too
	}
	return m.listRecentTransformationRunsFn(ctx, id, limit)
}

type mockPipelineReader struct {
	getPipelineFn func(ctx context.Context, id workspace.PipelineID) (*workspace.Pipeline, error)
	pipelines     []workspace.Pipeline
}

func (m *mockPipelineReader) GetPipeline(ctx context.Context, id workspace.PipelineID) (*workspace.Pipeline, error) {
	return m.getPipelineFn(ctx, id)
}

// GetPipelineByName looks the name up in pipelines.
func (m *mockPipelineReader) GetPipelineByName(_ context.Context, customerSlug, name string) (*workspace.Pipeline, error) {
	for i := range m.pipelines {
		if p := m.pipelines[i]; p.Name == name && p.CustomerSlug == customerSlug {
			return &p, nil
		}
	}
	return nil, workspace.ErrPipelineNotFound
}

func (m *mockPipelineReader) ListPipelinesByCustomer(_ context.Context, _ string) ([]workspace.Pipeline, error) {
	return m.pipelines, nil
}

func acmeCustomerReader() *mockCustomerReader {
	return &mockCustomerReader{
		getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
			return &workspace.Workspace{Slug: "acme"}, nil
		},
	}
}

// --- Tests ---

func TestTransformationService_CreateTransformation(t *testing.T) {
	t.Run("defaults main ref and enabled", func(t *testing.T) {
		var created *workspace.Transformation

		svc := &workspace.TransformationService{
			Workspaces: acmeCustomerReader(),
			Transformations: &mockTransformationRepo{
				createTransformationFn: func(_ context.Context, tr *workspace.Transformation) error {
					created = tr
					return nil
				},
			},
			Logger: slog.Default(),
		}

		result, err := svc.CreateTransformation(context.Background(), "user-1", &workspace.Transformation{Name: "nightly"})
		if err != nil {
			t.Fatalf("CreateTransformation() error = %v", err)
		}
		if result.CustomerSlug != "acme" {
			t.Errorf("CustomerSlug = %q, want %q", result.CustomerSlug, "acme")
		}
		if created.RepoRef != "main" {
			t.Errorf("RepoRef = %q, want %q", created.RepoRef, "main")
		}
		if !created.Enabled {
			t.Error("Enabled should be true by default")
		}
		if created.CreatedAt.IsZero() {
			t.Error("CreatedAt should be set")
		}
	})

	t.Run("refuses a schedule that is not five cron fields", func(t *testing.T) {
		svc := &workspace.TransformationService{
			Workspaces: acmeCustomerReader(),
			Transformations: &mockTransformationRepo{
				createTransformationFn: func(context.Context, *workspace.Transformation) error {
					t.Fatal("a transformation with a bad schedule was created")
					return nil
				},
			},
			Logger: slog.Default(),
		}
		for _, sched := range []string{"@hourly", "*/5 * * *", "0 6-2 * * *"} {
			_, err := svc.CreateTransformation(context.Background(), "user-1", &workspace.Transformation{Name: "nightly", Schedule: sched})
			var invalid *workspace.ErrInvalidTransformation
			if !errors.As(err, &invalid) || invalid.Field != "schedule" {
				t.Errorf("schedule %q: err = %v, want a schedule refusal", sched, err)
			}
		}
		if _, err := (&workspace.TransformationService{
			Workspaces:      acmeCustomerReader(),
			Transformations: &mockTransformationRepo{createTransformationFn: func(context.Context, *workspace.Transformation) error { return nil }},
			Logger:          slog.Default(),
		}).CreateTransformation(context.Background(), "user-1", &workspace.Transformation{Name: "nightly", Schedule: "30 2 * * sun"}); err != nil {
			t.Fatalf("a valid schedule: %v", err)
		}
	})

	t.Run("rejects cross-tenant trigger pipeline", func(t *testing.T) {
		svc := &workspace.TransformationService{
			Workspaces:      acmeCustomerReader(),
			Transformations: &mockTransformationRepo{},
			Pipelines: &mockPipelineReader{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return &workspace.Pipeline{ID: "pipe-1", CustomerSlug: "evil"}, nil
				},
			},
			Logger: slog.Default(),
		}

		_, err := svc.CreateTransformation(context.Background(), "user-1", &workspace.Transformation{
			Name:                   "nightly",
			TriggerAfterPipelineID: "pipe-1",
		})
		if !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("CreateTransformation() error = %v, want ErrPipelineNotFound", err)
		}
	})

	t.Run("accepts same-tenant trigger pipeline", func(t *testing.T) {
		svc := &workspace.TransformationService{
			Workspaces: acmeCustomerReader(),
			Transformations: &mockTransformationRepo{
				createTransformationFn: func(context.Context, *workspace.Transformation) error { return nil },
			},
			Pipelines: &mockPipelineReader{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return &workspace.Pipeline{ID: "pipe-1", CustomerSlug: "acme"}, nil
				},
			},
			Logger: slog.Default(),
		}

		_, err := svc.CreateTransformation(context.Background(), "user-1", &workspace.Transformation{
			Name:                   "nightly",
			TriggerAfterPipelineID: "pipe-1",
		})
		if err != nil {
			t.Fatalf("CreateTransformation() error = %v", err)
		}
	})
}

func TestTransformationService_UpdateTransformation(t *testing.T) {
	existingCreds := json.RawMessage(`{"token":"secret"}`)

	existing := &workspace.Transformation{
		ID:             "tf-1",
		CustomerSlug:   "acme",
		GitCredentials: existingCreds,
	}

	t.Run("preserves creds when empty", func(t *testing.T) {
		var updated *workspace.Transformation

		svc := &workspace.TransformationService{
			Workspaces: acmeCustomerReader(),
			Transformations: &mockTransformationRepo{
				getTransformationFn: func(context.Context, workspace.TransformationID) (*workspace.Transformation, error) {
					return existing, nil
				},
				updateTransformationFn: func(_ context.Context, tr *workspace.Transformation) error {
					updated = tr
					return nil
				},
			},
			Logger: slog.Default(),
		}

		tr := &workspace.Transformation{ID: "tf-1", DisplayName: "nightly", GitCredentials: json.RawMessage("{}")}
		_, err := svc.UpdateTransformation(context.Background(), "user-1", tr)
		if err != nil {
			t.Fatalf("UpdateTransformation() error = %v", err)
		}
		if string(updated.GitCredentials) != string(existingCreds) {
			t.Errorf("GitCredentials = %s, want %s", updated.GitCredentials, existingCreds)
		}
	})

	t.Run("cross-tenant update is not found", func(t *testing.T) {
		svc := &workspace.TransformationService{
			Workspaces: acmeCustomerReader(),
			Transformations: &mockTransformationRepo{
				getTransformationFn: func(context.Context, workspace.TransformationID) (*workspace.Transformation, error) {
					return &workspace.Transformation{ID: "tf-1", CustomerSlug: "evil"}, nil
				},
			},
			Logger: slog.Default(),
		}

		_, err := svc.UpdateTransformation(context.Background(), "user-1", &workspace.Transformation{ID: "tf-1"})
		if !errors.Is(err, workspace.ErrTransformationNotFound) {
			t.Fatalf("UpdateTransformation() error = %v, want ErrTransformationNotFound", err)
		}
	})
}

func TestTransformationService_ReportTransformationRun(t *testing.T) {
	acmeTransformation := &workspace.Transformation{
		ID:           "tf-1",
		CustomerSlug: "acme",
		Name:         "nightly",
	}

	t.Run("caller tenant must own the transformation", func(t *testing.T) {
		svc := &workspace.TransformationService{
			Transformations: &mockTransformationRepo{
				getTransformationFn: func(context.Context, workspace.TransformationID) (*workspace.Transformation, error) {
					return acmeTransformation, nil
				},
				createTransformationRunFn: func(context.Context, *workspace.TransformationRun) error { return nil },
			},
			Logger: slog.Default(),
		}

		run := &workspace.TransformationRun{TransformationID: "tf-1", Status: "success"}
		if err := svc.ReportTransformationRun(context.Background(), "evil", run); !errors.Is(err, workspace.ErrTransformationNotFound) {
			t.Fatalf("ReportTransformationRun() error = %v, want ErrTransformationNotFound", err)
		}
		if err := svc.ReportTransformationRun(context.Background(), "acme", run); err != nil {
			t.Fatalf("ReportTransformationRun() error = %v, want nil for the owning tenant", err)
		}
	})

	t.Run("updates existing run when ID set", func(t *testing.T) {
		var updated *workspace.TransformationRun

		svc := &workspace.TransformationService{
			Transformations: &mockTransformationRepo{
				getTransformationFn: func(context.Context, workspace.TransformationID) (*workspace.Transformation, error) {
					return acmeTransformation, nil
				},
				updateTransformationRunFn: func(_ context.Context, run *workspace.TransformationRun) error {
					updated = run
					return nil
				},
			},
			Logger: slog.Default(),
		}

		run := &workspace.TransformationRun{ID: "run-1", TransformationID: "tf-1", Status: "failed"}
		if err := svc.ReportTransformationRun(context.Background(), "acme", run); err != nil {
			t.Fatalf("ReportTransformationRun() error = %v", err)
		}
		if updated == nil || updated.ID != "run-1" {
			t.Fatalf("expected UpdateTransformationRun with run-1, got %+v", updated)
		}
	})

	// Same single-identity rule as pipeline runs: an unknown reported id
	// creates the row under that id rather than minting a second one.
	t.Run("creates under the reported ID when the run is unknown", func(t *testing.T) {
		var createdID string

		svc := &workspace.TransformationService{
			Transformations: &mockTransformationRepo{
				getTransformationFn: func(context.Context, workspace.TransformationID) (*workspace.Transformation, error) {
					return acmeTransformation, nil
				},
				updateTransformationRunFn: func(context.Context, *workspace.TransformationRun) error {
					return workspace.ErrTransformationRunNotFound
				},
				createTransformationRunFn: func(_ context.Context, run *workspace.TransformationRun) error {
					createdID = run.ID
					return nil
				},
			},
			Logger: slog.Default(),
		}

		run := &workspace.TransformationRun{ID: "run-local-1", TransformationID: "tf-1", Status: "success"}
		if err := svc.ReportTransformationRun(context.Background(), "acme", run); err != nil {
			t.Fatalf("ReportTransformationRun() error = %v", err)
		}
		if createdID != "run-local-1" {
			t.Errorf("created run id = %q, want the reported id preserved", createdID)
		}
	})

	t.Run("notifies on completion", func(t *testing.T) {
		var notified *workspace.Notification

		svc := &workspace.TransformationService{
			Transformations: &mockTransformationRepo{
				getTransformationFn: func(context.Context, workspace.TransformationID) (*workspace.Transformation, error) {
					return acmeTransformation, nil
				},
				createTransformationRunFn: func(context.Context, *workspace.TransformationRun) error { return nil },
			},
			Notifications: notifierFunc(func(_ context.Context, n workspace.Notification) error {
				notified = &n
				return nil
			}),
			Logger: slog.Default(),
		}

		run := &workspace.TransformationRun{TransformationID: "tf-1", Status: "failed", ErrorMessage: "boom"}
		if err := svc.ReportTransformationRun(context.Background(), "acme", run); err != nil {
			t.Fatalf("ReportTransformationRun() error = %v", err)
		}
		if notified == nil {
			t.Fatal("expected a notification")
		}
		if notified.Type != "transformation_run" {
			t.Errorf("Type = %q, want %q", notified.Type, "transformation_run")
		}
		if notified.CustomerSlug != "acme" {
			t.Errorf("CustomerSlug = %q, want %q", notified.CustomerSlug, "acme")
		}
		if notified.Body != "boom" {
			t.Errorf("Body = %q, want %q", notified.Body, "boom")
		}
		// A path with the deep-link query, like a pipeline's
		// "/pipelines?pipeline=<id>" — not a bare route name.
		if want := "/transformations?transformation=" + string(acmeTransformation.ID); notified.Link != want {
			t.Errorf("Link = %q, want %q", notified.Link, want)
		}
	})
}

// notifierFunc adapts a function to the Notifier interface.
type notifierFunc func(ctx context.Context, n workspace.Notification) error

func (f notifierFunc) Notify(ctx context.Context, n workspace.Notification) error { return f(ctx, n) }

func TestTransformationService_TriggerTransformation(t *testing.T) {
	newSvc := func(tr *workspace.Transformation, pending *workspace.TransformationRun, created *[]*workspace.TransformationRun) *workspace.TransformationService {
		return &workspace.TransformationService{
			Workspaces: acmeCustomerReader(),
			Transformations: &mockTransformationRepo{
				getTransformationFn: func(context.Context, workspace.TransformationID) (*workspace.Transformation, error) {
					return tr, nil
				},
				getPendingTransformationRunFn: func(context.Context, workspace.TransformationID) (*workspace.TransformationRun, error) {
					return pending, nil
				},
				createTransformationRunFn: func(_ context.Context, run *workspace.TransformationRun) error {
					run.ID = "new"
					*created = append(*created, run)
					return nil
				},
			},
		}
	}

	t.Run("queues a pending run", func(t *testing.T) {
		var created []*workspace.TransformationRun
		svc := newSvc(&workspace.Transformation{ID: "t1", CustomerSlug: "acme", Enabled: true}, nil, &created)
		run, err := svc.TriggerTransformation(context.Background(), "u", "t1")
		if err != nil || run.Status != "pending" || len(created) != 1 {
			t.Fatalf("run %+v, err %v, created %d", run, err, len(created))
		}
	})

	t.Run("a pending run satisfies the trigger", func(t *testing.T) {
		var created []*workspace.TransformationRun
		pending := &workspace.TransformationRun{ID: "old", Status: "pending"}
		svc := newSvc(&workspace.Transformation{ID: "t1", CustomerSlug: "acme", Enabled: true}, pending, &created)
		run, err := svc.TriggerTransformation(context.Background(), "u", "t1")
		if err != nil || run.ID != "old" || len(created) != 0 {
			t.Fatalf("run %+v, err %v, created %d", run, err, len(created))
		}
	})

	t.Run("a disabled transformation is refused, not queued forever", func(t *testing.T) {
		var created []*workspace.TransformationRun
		svc := newSvc(&workspace.Transformation{ID: "t1", CustomerSlug: "acme", Enabled: false}, nil, &created)
		if _, err := svc.TriggerTransformation(context.Background(), "u", "t1"); !errors.Is(err, workspace.ErrTransformationDisabled) {
			t.Fatalf("err = %v, want ErrTransformationDisabled", err)
		}
		if len(created) != 0 {
			t.Fatal("a run was queued")
		}
	})

	t.Run("another workspace's transformation is not found", func(t *testing.T) {
		var created []*workspace.TransformationRun
		svc := newSvc(&workspace.Transformation{ID: "t1", CustomerSlug: "other", Enabled: true}, nil, &created)
		if _, err := svc.TriggerTransformation(context.Background(), "u", "t1"); !errors.Is(err, workspace.ErrTransformationNotFound) {
			t.Fatalf("err = %v", err)
		}
	})
}

// A display name with whitespace at either end, or only whitespace, is
// refused on display_name; an update that sends none keeps the stored one,
// which a save must then fix.
func TestTransformationService_DisplayNameWhitespace(t *testing.T) {
	stored := &workspace.Transformation{ID: "tf-1", CustomerSlug: "acme", Name: "nightly", DisplayName: " Nightly"}
	written := false
	svc := &workspace.TransformationService{
		Workspaces: acmeCustomerReader(),
		Transformations: &mockTransformationRepo{
			getTransformationFn: func(context.Context, workspace.TransformationID) (*workspace.Transformation, error) {
				cp := *stored
				return &cp, nil
			},
			updateTransformationFn: func(context.Context, *workspace.Transformation) error { written = true; return nil },
		},
		Logger: slog.Default(),
	}
	for _, tr := range []*workspace.Transformation{
		{ID: "tf-1", DisplayName: "Nightly "},
		{ID: "tf-1", DisplayName: "   "},
		{ID: "tf-1"}, // keeps " Nightly", stored before the rule
	} {
		_, err := svc.UpdateTransformation(context.Background(), "user-1", tr)
		var invalid *workspace.ErrInvalidTransformation
		if !errors.As(err, &invalid) || invalid.Field != "display_name" {
			t.Errorf("update %q: err = %v, want a display_name refusal", tr.DisplayName, err)
		}
	}
	if written {
		t.Fatal("a refused update was written")
	}
	if _, err := svc.UpdateTransformation(context.Background(), "user-1", &workspace.Transformation{ID: "tf-1", DisplayName: "Nightly"}); err != nil || !written {
		t.Fatalf("update fixing the name: %v (written %v)", err, written)
	}
	_, err := svc.CreateTransformation(context.Background(), "user-1", &workspace.Transformation{Name: "other", DisplayName: "Other "})
	var invalid *workspace.ErrInvalidTransformation
	if !errors.As(err, &invalid) || invalid.Field != "display_name" {
		t.Errorf("create: err = %v, want a display_name refusal", err)
	}
}
