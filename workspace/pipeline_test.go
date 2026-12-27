package workspace_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// --- Mock implementations ---

type mockPipelineRepo struct {
	createPipelineFn          func(ctx context.Context, p *workspace.Pipeline) error
	getPipelineFn             func(ctx context.Context, id workspace.PipelineID) (*workspace.Pipeline, error)
	getPipelineByNameFn       func(ctx context.Context, customerSlug, name string) (*workspace.Pipeline, error)
	listPipelinesByCustomerFn func(ctx context.Context, customerSlug string) ([]workspace.Pipeline, error)
	updatePipelineFn          func(ctx context.Context, p *workspace.Pipeline) error
	deletePipelineFn          func(ctx context.Context, id workspace.PipelineID) error
	getEnabledPipelinesFn     func(ctx context.Context, customerSlug string) ([]workspace.Pipeline, error)
	createPipelineRunFn       func(ctx context.Context, run *workspace.PipelineRun) error
	updatePipelineRunFn       func(ctx context.Context, run *workspace.PipelineRun) error
	listRecentRunsFn          func(ctx context.Context, pipelineID workspace.PipelineID, limit int) ([]workspace.PipelineRun, error)
	getActiveRunFn            func(ctx context.Context, pipelineID workspace.PipelineID) (*workspace.PipelineRun, error)
	listArchivedFn            func(ctx context.Context, customerSlug string) ([]workspace.Pipeline, error)
	archivePipelineFn         func(ctx context.Context, id workspace.PipelineID) error
	pipelineDependantsFn      func(ctx context.Context, id workspace.PipelineID) ([]workspace.Dependant, error)
	unarchivePipelineFn       func(ctx context.Context, p *workspace.Pipeline) error
	movePipelineFn            func(ctx context.Context, p *workspace.Pipeline) error
	purgePipelineFn           func(ctx context.Context, id workspace.PipelineID) error
	claimed                   claimedRuns
	// written is each pipeline as its last create or update left it: what
	// GetPipeline then returns, as a store would (a save answers with its
	// read-back).
	written map[workspace.PipelineID]*workspace.Pipeline
}

// remember keeps a copy of a row a write stored.
func (m *mockPipelineRepo) remember(p *workspace.Pipeline) {
	if m.written == nil {
		m.written = map[workspace.PipelineID]*workspace.Pipeline{}
	}
	cp := *p
	m.written[p.ID] = &cp
}

// recalled is the row a write stored for id, as a fresh copy.
func (m *mockPipelineRepo) recalled(id workspace.PipelineID) (*workspace.Pipeline, bool) {
	p, ok := m.written[id]
	if !ok {
		return nil, false
	}
	cp := *p
	return &cp, true
}

// GetPipelineIncludingArchived is getPipelineFn: a mock row is archived
// when its ArchivedAt says so.
func (m *mockPipelineRepo) GetPipelineIncludingArchived(ctx context.Context, id workspace.PipelineID) (*workspace.Pipeline, error) {
	return m.getPipelineFn(ctx, id)
}

func (m *mockPipelineRepo) ListArchivedPipelinesByCustomer(ctx context.Context, customerSlug string) ([]workspace.Pipeline, error) {
	if m.listArchivedFn == nil {
		return nil, nil
	}
	return m.listArchivedFn(ctx, customerSlug)
}

func (m *mockPipelineRepo) PipelineDependants(ctx context.Context, id workspace.PipelineID) ([]workspace.Dependant, error) {
	if m.pipelineDependantsFn == nil {
		return nil, nil
	}
	return m.pipelineDependantsFn(ctx, id)
}

func (m *mockPipelineRepo) ArchivePipeline(ctx context.Context, id workspace.PipelineID, _ time.Time, _ workspace.Precondition) error {
	return m.archivePipelineFn(ctx, id)
}

func (m *mockPipelineRepo) UnarchivePipeline(ctx context.Context, p *workspace.Pipeline) error {
	return m.unarchivePipelineFn(ctx, p)
}

func (m *mockPipelineRepo) MovePipeline(ctx context.Context, p *workspace.Pipeline) error {
	return m.movePipelineFn(ctx, p)
}

func (m *mockPipelineRepo) PurgePipeline(ctx context.Context, id workspace.PipelineID, _ workspace.Precondition) error {
	return m.purgePipelineFn(ctx, id)
}

func (m *mockPipelineRepo) CreatePipeline(ctx context.Context, p *workspace.Pipeline) error {
	if err := m.createPipelineFn(ctx, p); err != nil {
		return err
	}
	m.remember(p)
	return nil
}

// GetPipeline defaults to a scan of listPipelinesByCustomerFn (whose slug
// argument the mocks ignore).
func (m *mockPipelineRepo) GetPipeline(ctx context.Context, id workspace.PipelineID) (*workspace.Pipeline, error) {
	if p, ok := m.recalled(id); ok {
		return p, nil
	}
	if m.getPipelineFn != nil || m.listPipelinesByCustomerFn == nil {
		return m.getPipelineFn(ctx, id)
	}
	ps, err := m.listPipelinesByCustomerFn(ctx, "")
	if err != nil {
		return nil, err
	}
	for i := range ps {
		if ps[i].ID == id {
			return &ps[i], nil
		}
	}
	return nil, workspace.ErrPipelineNotFound
}

// GetPipelineByName defaults to a scan of listPipelinesByCustomerFn.
func (m *mockPipelineRepo) GetPipelineByName(ctx context.Context, customerSlug, name string) (*workspace.Pipeline, error) {
	if m.getPipelineByNameFn != nil {
		return m.getPipelineByNameFn(ctx, customerSlug, name)
	}
	if m.listPipelinesByCustomerFn == nil {
		return nil, workspace.ErrPipelineNotFound
	}
	ps, err := m.listPipelinesByCustomerFn(ctx, customerSlug)
	if err != nil {
		return nil, err
	}
	for i := range ps {
		if ps[i].Name == name {
			return &ps[i], nil
		}
	}
	return nil, workspace.ErrPipelineNotFound
}

// GetPipelineByDltName scans listPipelinesByCustomerFn (the mock has no
// archived rows).
func (m *mockPipelineRepo) GetPipelineByDltName(ctx context.Context, customerSlug, dltName string) (*workspace.Pipeline, error) {
	ps, err := m.ListPipelinesByCustomer(ctx, customerSlug)
	if err != nil {
		return nil, err
	}
	for i := range ps {
		if ps[i].DltName == dltName {
			return &ps[i], nil
		}
	}
	return nil, workspace.ErrPipelineNotFound
}

// ListPipelinesByCustomer is empty when no function is set: a create looks
// the taken names up. Like Postgres's list it carries no credentials; the
// Get methods' defaults return the rows whole.
func (m *mockPipelineRepo) ListPipelinesByCustomer(ctx context.Context, customerSlug string) ([]workspace.Pipeline, error) {
	if m.listPipelinesByCustomerFn == nil {
		return nil, nil
	}
	ps, err := m.listPipelinesByCustomerFn(ctx, customerSlug)
	out := make([]workspace.Pipeline, len(ps))
	for i, p := range ps {
		p.SourceCredentials = nil
		out[i] = p
	}
	return out, err
}

func (m *mockPipelineRepo) UpdatePipeline(ctx context.Context, p *workspace.Pipeline) error {
	if err := m.updatePipelineFn(ctx, p); err != nil {
		return err
	}
	m.remember(p)
	return nil
}

// SetPipelineEnabled writes the flag onto the row GetPipeline reads and
// remembers it, a version further on.
func (m *mockPipelineRepo) SetPipelineEnabled(ctx context.Context, id workspace.PipelineID, enabled bool, at time.Time, pre workspace.Precondition) (int64, error) {
	p, err := m.GetPipeline(ctx, id)
	if err != nil {
		return 0, err
	}
	if err := pre.Check("pipeline", p.Version); err != nil {
		return 0, err
	}
	p.Enabled, p.UpdatedAt = enabled, at
	p.Version++
	m.remember(p)
	return p.Version, nil
}

func (m *mockPipelineRepo) DeletePipeline(ctx context.Context, id workspace.PipelineID) error {
	return m.deletePipelineFn(ctx, id)
}

func (m *mockPipelineRepo) GetEnabledPipelines(ctx context.Context, customerSlug string) ([]workspace.Pipeline, error) {
	return m.getEnabledPipelinesFn(ctx, customerSlug)
}

func (m *mockPipelineRepo) CreatePipelineRun(ctx context.Context, run *workspace.PipelineRun) error {
	return m.createPipelineRunFn(ctx, run)
}

func (m *mockPipelineRepo) UpdatePipelineRun(ctx context.Context, run *workspace.PipelineRun) error {
	return m.updatePipelineRunFn(ctx, run)
}

func (m *mockPipelineRepo) ClaimPipelineRunFailure(_ context.Context, runID string) (bool, error) {
	return m.claimed.claim(runID), nil
}

func (m *mockPipelineRepo) ClaimPipelineRunSuccess(_ context.Context, runID string) (bool, error) {
	return m.claimed.claim(successClaim(runID)), nil
}

// successClaim keys a success claim apart from the run's failure claim: each
// outcome is claimed on its own, as in Postgres. An empty id stays empty.
func successClaim(runID string) string {
	if runID == "" {
		return ""
	}
	return "success:" + runID
}

// claimedRuns is the repositories' Claim*RunFailure as Postgres answers
// it: true the first time a run id is claimed, false after; an empty id (a
// mock that mints none) is always true.
type claimedRuns struct {
	mu   sync.Mutex
	seen map[string]bool
}

func (c *claimedRuns) claim(runID string) bool {
	if runID == "" {
		return true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.seen[runID] {
		return false
	}
	if c.seen == nil {
		c.seen = map[string]bool{}
	}
	c.seen[runID] = true
	return true
}

func (m *mockPipelineRepo) GetActiveRun(ctx context.Context, pipelineID workspace.PipelineID) (*workspace.PipelineRun, error) {
	if m.getActiveRunFn == nil {
		return nil, nil
	}
	return m.getActiveRunFn(ctx, pipelineID)
}

func (m *mockPipelineRepo) ListRecentRuns(ctx context.Context, pipelineID workspace.PipelineID, limit int) ([]workspace.PipelineRun, error) {
	if m.listRecentRunsFn == nil {
		return nil, nil // no runs: a save's answer reads them too
	}
	return m.listRecentRunsFn(ctx, pipelineID, limit)
}

type mockCustomerReader struct {
	getByUserIDFn func(ctx context.Context, userID core.UserID) (*workspace.Workspace, error)
	getBySlugFn   func(ctx context.Context, slug string) (*workspace.Workspace, error)
}

func (m *mockCustomerReader) GetWorkspace(ctx context.Context, slug string) (*workspace.Workspace, error) {
	if m.getBySlugFn == nil {
		return nil, errors.New("not implemented")
	}
	return m.getBySlugFn(ctx, slug)
}

func (m *mockCustomerReader) GetWorkspaceByUser(ctx context.Context, userID core.UserID) (*workspace.Workspace, error) {
	return m.getByUserIDFn(ctx, userID)
}

// --- Tests ---

func TestPipelineService_CreatePipeline(t *testing.T) {
	t.Run("defaults append and enabled", func(t *testing.T) {
		var created *workspace.Pipeline

		svc := &workspace.PipelineService{
			Workspaces: &mockCustomerReader{
				getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
					return &workspace.Workspace{Slug: "acme"}, nil
				},
			},
			Pipelines: &mockPipelineRepo{
				createPipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
					created = p
					return nil
				},
			},
			Logger: slog.Default(),
		}

		p := &workspace.Pipeline{
			Name: "test", DisplayName: "test",
			SourceType:        "sql_database",
			DatasetName:       "d",
			SourceCredentials: json.RawMessage(`{"connection_string":"postgres://u:p@localhost/db"}`),
		}
		result, err := svc.CreatePipeline(context.Background(), "user-1", p)
		if err != nil {
			t.Fatalf("CreatePipeline() error = %v", err)
		}
		if result.CustomerSlug != "acme" {
			t.Errorf("CustomerSlug = %q, want %q", result.CustomerSlug, "acme")
		}
		if created.WriteDisposition != "append" {
			t.Errorf("WriteDisposition = %q, want %q", created.WriteDisposition, "append")
		}
		if !created.Enabled {
			t.Error("Enabled should be true by default")
		}
		if created.CreatedAt.IsZero() {
			t.Error("CreatedAt should be set")
		}
	})

	t.Run("created disabled when asked", func(t *testing.T) {
		var created *workspace.Pipeline
		svc := &workspace.PipelineService{
			Workspaces: &mockCustomerReader{
				getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
					return &workspace.Workspace{Slug: "acme"}, nil
				},
			},
			Pipelines: &mockPipelineRepo{
				createPipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
					created = p
					return nil
				},
			},
			Logger: slog.Default(),
		}
		p := &workspace.Pipeline{
			Name: "test", DisplayName: "test", SourceType: "sql_database", DatasetName: "d",
			Schedule: "0 * * * *", CreateDisabled: true,
			SourceCredentials: json.RawMessage(`{"connection_string":"postgres://u:p@localhost/db"}`),
		}
		if _, err := svc.CreatePipeline(context.Background(), "user-1", p); err != nil {
			t.Fatalf("CreatePipeline() error = %v", err)
		}
		if created.Enabled {
			t.Error("Enabled = true, want false: the create asked for a disabled pipeline")
		}
	})

	t.Run("preserves explicit write_disposition", func(t *testing.T) {
		var created *workspace.Pipeline

		svc := &workspace.PipelineService{
			Workspaces: &mockCustomerReader{
				getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
					return &workspace.Workspace{Slug: "acme"}, nil
				},
			},
			Pipelines: &mockPipelineRepo{
				createPipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
					created = p
					return nil
				},
			},
			Logger: slog.Default(),
		}

		p := &workspace.Pipeline{
			Name: "test", DisplayName: "test",
			SourceType:        "sql_database",
			DatasetName:       "d",
			SourceCredentials: json.RawMessage(`{"connection_string":"postgres://u:p@localhost/db"}`),
			WriteDisposition:  "replace",
		}
		_, err := svc.CreatePipeline(context.Background(), "user-1", p)
		if err != nil {
			t.Fatalf("CreatePipeline() error = %v", err)
		}
		if created.WriteDisposition != "replace" {
			t.Errorf("WriteDisposition = %q, want %q", created.WriteDisposition, "replace")
		}
	})

	t.Run("sql_database backend", func(t *testing.T) {
		tests := []struct {
			name       string
			sourceType string
			config     string
			want       string
		}{
			{"no config gets pyarrow", "sql_database", ``, `{"backend":"pyarrow"}`},
			{"empty object gets pyarrow", "sql_database", `{}`, `{"backend":"pyarrow"}`},
			{"null config gets pyarrow", "sql_database", `null`, `{"backend":"pyarrow"}`},
			{"null backend gets pyarrow", "sql_database", `{"backend":null}`, `{"backend":"pyarrow"}`},
			{
				"other keys are kept", "sql_database", `{"tables":["orders", "users"],"tables_config":[{"name":"orders","incremental":{"cursor_path":"updated_at"}}]}`,
				`{"backend":"pyarrow","tables":["orders","users"],"tables_config":[{"name":"orders","incremental":{"cursor_path":"updated_at"}}]}`,
			},
			{"explicit sqlalchemy is kept", "sql_database", `{"backend":"sqlalchemy","tables":["t"]}`, `{"backend":"sqlalchemy","tables":["t"]}`},
			{"explicit pyarrow is kept as sent", "sql_database", `{"tables":["t"],"backend":"pyarrow"}`, `{"tables":["t"],"backend":"pyarrow"}`},
			{"other source types are untouched", "filesystem", `{"bucket_url":"s3://my-bucket"}`, `{"bucket_url":"s3://my-bucket"}`},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				var created *workspace.Pipeline
				svc := &workspace.PipelineService{
					Workspaces: &mockCustomerReader{
						getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
							return &workspace.Workspace{Slug: "acme"}, nil
						},
					},
					Pipelines: &mockPipelineRepo{
						createPipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
							created = p
							return nil
						},
					},
					Logger: slog.Default(),
				}
				creds := `{"connection_string":"postgres://u:p@localhost/db"}`
				if tt.sourceType == "filesystem" {
					creds = `{"access_key_id":"k","secret_access_key":"s"}`
				}
				p := &workspace.Pipeline{
					Name: "test", DisplayName: "test",
					SourceType:        tt.sourceType,
					DatasetName:       "d",
					SourceConfig:      json.RawMessage(tt.config),
					SourceCredentials: json.RawMessage(creds),
				}
				if tt.config == "" {
					p.SourceConfig = nil
				}
				if _, err := svc.CreatePipeline(context.Background(), "user-1", p); err != nil {
					t.Fatalf("CreatePipeline() error = %v", err)
				}
				if got := string(created.SourceConfig); got != tt.want {
					t.Errorf("SourceConfig = %s, want %s", got, tt.want)
				}
			})
		}
	})

	t.Run("sql_database unknown backend is refused", func(t *testing.T) {
		svc := &workspace.PipelineService{
			Workspaces: &mockCustomerReader{
				getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
					return &workspace.Workspace{Slug: "acme"}, nil
				},
			},
			Pipelines: &mockPipelineRepo{
				createPipelineFn: func(context.Context, *workspace.Pipeline) error {
					t.Fatal("an invalid pipeline was stored")
					return nil
				},
			},
			Logger: slog.Default(),
		}
		_, err := svc.CreatePipeline(context.Background(), "user-1", &workspace.Pipeline{
			Name: "test", DisplayName: "test",
			SourceType:        "sql_database",
			DatasetName:       "d",
			SourceConfig:      json.RawMessage(`{"backend":"connectorx"}`),
			SourceCredentials: json.RawMessage(`{"connection_string":"postgres://u:p@localhost/db"}`),
		})
		var cfgErr *workspace.ErrInvalidSourceConfig
		if !errors.As(err, &cfgErr) || cfgErr.Field != "backend" {
			t.Fatalf("CreatePipeline() error = %v, want an ErrInvalidSourceConfig on backend", err)
		}
	})

	t.Run("customer not found", func(t *testing.T) {
		errNotFound := errors.New("customer not found")
		svc := &workspace.PipelineService{
			Workspaces: &mockCustomerReader{
				getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
					return nil, errNotFound
				},
			},
			Pipelines: &mockPipelineRepo{},
			Logger:    slog.Default(),
		}

		_, err := svc.CreatePipeline(context.Background(), "user-1", &workspace.Pipeline{})
		if !errors.Is(err, errNotFound) {
			t.Fatalf("CreatePipeline() error = %v, want %v", err, errNotFound)
		}
	})
}

func TestPipelineService_UpdatePipeline(t *testing.T) {
	existingCreds := json.RawMessage(`{"password":"secret"}`)

	existing := &workspace.Pipeline{
		ID:                "pipe-1",
		CustomerSlug:      "acme",
		SourceType:        "sql_database",
		DatasetName:       "d",
		SourceCredentials: existingCreds,
	}

	newCustomerReader := func() *mockCustomerReader {
		return &mockCustomerReader{
			getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
				return &workspace.Workspace{Slug: "acme"}, nil
			},
		}
	}

	t.Run("refuses another source type", func(t *testing.T) {
		svc := &workspace.PipelineService{
			Workspaces: newCustomerReader(),
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return existing, nil
				},
				updatePipelineFn: func(context.Context, *workspace.Pipeline) error {
					t.Fatal("an update to another source type was written")
					return nil
				},
			},
			Logger: slog.Default(),
		}
		for _, st := range []string{"filesystem", "rest_api"} {
			p := &workspace.Pipeline{ID: "pipe-1", SourceType: st, DatasetName: "d", SourceConfig: json.RawMessage(`{"bucket_url":"s3://b/p/"}`)}
			_, err := svc.UpdatePipeline(context.Background(), "user-1", p)
			var invalid *workspace.ErrInvalidSourceConfig
			if !errors.As(err, &invalid) || invalid.Field != "source_type" || !strings.Contains(invalid.Msg, `cannot change (it is "sql_database")`) {
				t.Fatalf("source type %q: err = %v, want a source_type refusal", st, err)
			}
		}
	})

	t.Run("an empty source type keeps the pipeline's", func(t *testing.T) {
		var updated *workspace.Pipeline
		svc := &workspace.PipelineService{
			Workspaces: newCustomerReader(),
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return existing, nil
				},
				updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
					updated = p
					return nil
				},
			},
			Logger: slog.Default(),
		}
		if _, err := svc.UpdatePipeline(context.Background(), "user-1", &workspace.Pipeline{ID: "pipe-1", DatasetName: "d"}); err != nil {
			t.Fatalf("UpdatePipeline() error = %v", err)
		}
		if updated.SourceType != "sql_database" {
			t.Errorf("SourceType = %q, want the stored sql_database", updated.SourceType)
		}
	})

	t.Run("refuses a schedule that is not five cron fields", func(t *testing.T) {
		svc := &workspace.PipelineService{
			Workspaces: newCustomerReader(),
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return existing, nil
				},
				updatePipelineFn: func(context.Context, *workspace.Pipeline) error {
					t.Fatal("an update with a bad schedule was written")
					return nil
				},
			},
			Logger: slog.Default(),
		}
		for _, sched := range []string{"@daily", "0 0 6 * * *", "0 25 * * *", "0 6-2 * * *"} {
			p := &workspace.Pipeline{ID: "pipe-1", SourceType: "sql_database", DatasetName: "d", Schedule: sched}
			_, err := svc.UpdatePipeline(context.Background(), "user-1", p)
			var invalid *workspace.ErrInvalidSourceConfig
			if !errors.As(err, &invalid) || invalid.Field != "schedule" {
				t.Errorf("schedule %q: err = %v, want a schedule refusal", sched, err)
			}
		}
	})

	t.Run("preserves creds when empty", func(t *testing.T) {
		var updated *workspace.Pipeline

		svc := &workspace.PipelineService{
			Workspaces: newCustomerReader(),
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return existing, nil
				},
				updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
					updated = p
					return nil
				},
			},
			Logger: slog.Default(),
		}

		p := &workspace.Pipeline{ID: "pipe-1", SourceType: "sql_database", DatasetName: "d", SourceCredentials: nil}
		_, err := svc.UpdatePipeline(context.Background(), "user-1", p)
		if err != nil {
			t.Fatalf("UpdatePipeline() error = %v", err)
		}
		if string(updated.SourceCredentials) != string(existingCreds) {
			t.Errorf("SourceCredentials = %s, want %s", updated.SourceCredentials, existingCreds)
		}
	})

	t.Run("sql_database config without backend stays without one", func(t *testing.T) {
		var updated *workspace.Pipeline

		svc := &workspace.PipelineService{
			Workspaces: newCustomerReader(),
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return existing, nil
				},
				updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
					updated = p
					return nil
				},
			},
			Logger: slog.Default(),
		}

		cfg := `{"tables":["orders"]}`
		p := &workspace.Pipeline{ID: "pipe-1", SourceType: "sql_database", DatasetName: "d", SourceConfig: json.RawMessage(cfg)}
		if _, err := svc.UpdatePipeline(context.Background(), "user-1", p); err != nil {
			t.Fatalf("UpdatePipeline() error = %v", err)
		}
		if string(updated.SourceConfig) != cfg {
			t.Errorf("SourceConfig = %s, want %s: an update must never add a backend", updated.SourceConfig, cfg)
		}
	})

	t.Run("sql_database keeps a stored backend the config does not name", func(t *testing.T) {
		tests := []struct {
			name     string
			stored   string
			incoming string
			want     string
		}{
			{"absent keeps pyarrow", `{"backend":"pyarrow","tables":["a"]}`, `{"tables":["a","b"]}`, `{"backend":"pyarrow","tables":["a","b"]}`},
			{"null keeps pyarrow", `{"backend":"pyarrow"}`, `{"backend":null,"tables":["a"]}`, `{"backend":"pyarrow","tables":["a"]}`},
			{"empty config keeps pyarrow", `{"backend":"pyarrow"}`, ``, `{"backend":"pyarrow"}`},
			{"absent keeps sqlalchemy", `{"backend":"sqlalchemy"}`, `{"tables":["a"]}`, `{"backend":"sqlalchemy","tables":["a"]}`},
			{"explicit sqlalchemy switches", `{"backend":"pyarrow"}`, `{"backend":"sqlalchemy","tables":["a"]}`, `{"backend":"sqlalchemy","tables":["a"]}`},
			{"explicit pyarrow switches", `{"tables":["a"]}`, `{"tables":["a"],"backend":"pyarrow"}`, `{"tables":["a"],"backend":"pyarrow"}`},
			{"stored without backend stays without", `{"tables":["a"]}`, `{"tables":["b"]}`, `{"tables":["b"]}`},
			{"stored null backend stays without", `{"backend":null}`, `{"tables":["b"]}`, `{"tables":["b"]}`},
			{"stored invalid backend is not carried", `{"backend":"pandas"}`, `{"tables":["b"]}`, `{"tables":["b"]}`},
			{"stored empty backend is not carried", `{"backend":""}`, `{"tables":["b"]}`, `{"tables":["b"]}`},
			{"unreadable stored config is left alone", `["not","an","object"]`, `{"tables":["b"]}`, `{"tables":["b"]}`},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				var updated *workspace.Pipeline
				stored := *existing
				stored.SourceConfig = json.RawMessage(tt.stored)
				svc := &workspace.PipelineService{
					Workspaces: newCustomerReader(),
					Pipelines: &mockPipelineRepo{
						getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
							return &stored, nil
						},
						updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
							updated = p
							return nil
						},
					},
					Logger: slog.Default(),
				}
				p := &workspace.Pipeline{ID: "pipe-1", SourceType: "sql_database", DatasetName: "d"}
				if tt.incoming != "" {
					p.SourceConfig = json.RawMessage(tt.incoming)
				}
				if _, err := svc.UpdatePipeline(context.Background(), "user-1", p); err != nil {
					t.Fatalf("UpdatePipeline() error = %v", err)
				}
				if got := string(updated.SourceConfig); got != tt.want {
					t.Errorf("SourceConfig = %s, want %s", got, tt.want)
				}
			})
		}
	})

	t.Run("another source type is never given a backend", func(t *testing.T) {
		var updated *workspace.Pipeline
		stored := &workspace.Pipeline{
			ID: "pipe-1", CustomerSlug: "acme", SourceType: "filesystem",
			SourceConfig:      json.RawMessage(`{"bucket_url":"s3://my-bucket","backend":"pyarrow"}`),
			SourceCredentials: json.RawMessage(`{"access_key_id":"k","secret_access_key":"s"}`),
		}
		svc := &workspace.PipelineService{
			Workspaces: newCustomerReader(),
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return stored, nil
				},
				updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
					updated = p
					return nil
				},
			},
			Logger: slog.Default(),
		}
		cfg := `{"bucket_url":"s3://my-bucket"}`
		p := &workspace.Pipeline{ID: "pipe-1", SourceType: "filesystem", DatasetName: "d", SourceConfig: json.RawMessage(cfg)}
		if _, err := svc.UpdatePipeline(context.Background(), "user-1", p); err != nil {
			t.Fatalf("UpdatePipeline() error = %v", err)
		}
		if got := string(updated.SourceConfig); got != cfg {
			t.Errorf("SourceConfig = %s, want %s", got, cfg)
		}
	})

	t.Run("restoring a version without a backend keeps the current one", func(t *testing.T) {
		var updated *workspace.Pipeline
		stored := *existing
		stored.SourceConfig = json.RawMessage(`{"backend":"pyarrow","tables":["a"]}`)
		svc := &workspace.PipelineService{
			Workspaces: newCustomerReader(),
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return &stored, nil
				},
				updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
					updated = p
					return nil
				},
			},
			Versions: fixedVersion{&workspace.Pipeline{ID: "pipe-1", SourceType: "sql_database", DatasetName: "d", SourceConfig: json.RawMessage(`{"tables":["old"]}`)}},
			Logger:   slog.Default(),
		}
		if _, err := svc.RestorePipelineVersion(context.Background(), "user-1", "pipe-1", "c0ffee1", workspace.Precondition{}); err != nil {
			t.Fatalf("RestorePipelineVersion() error = %v", err)
		}
		if got, want := string(updated.SourceConfig), `{"backend":"pyarrow","tables":["old"]}`; got != want {
			t.Errorf("SourceConfig = %s, want %s", got, want)
		}
	})

	t.Run("preserves creds when empty object", func(t *testing.T) {
		var updated *workspace.Pipeline

		svc := &workspace.PipelineService{
			Workspaces: newCustomerReader(),
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return existing, nil
				},
				updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
					updated = p
					return nil
				},
			},
			Logger: slog.Default(),
		}

		p := &workspace.Pipeline{ID: "pipe-1", SourceType: "sql_database", DatasetName: "d", SourceCredentials: json.RawMessage(`{}`)}
		_, err := svc.UpdatePipeline(context.Background(), "user-1", p)
		if err != nil {
			t.Fatalf("UpdatePipeline() error = %v", err)
		}
		if string(updated.SourceCredentials) != string(existingCreds) {
			t.Errorf("SourceCredentials = %s, want %s", updated.SourceCredentials, existingCreds)
		}
	})

	t.Run("preserves creds when null", func(t *testing.T) {
		var updated *workspace.Pipeline

		svc := &workspace.PipelineService{
			Workspaces: newCustomerReader(),
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return existing, nil
				},
				updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
					updated = p
					return nil
				},
			},
			Logger: slog.Default(),
		}

		p := &workspace.Pipeline{ID: "pipe-1", SourceType: "sql_database", DatasetName: "d", SourceCredentials: json.RawMessage(`null`)}
		_, err := svc.UpdatePipeline(context.Background(), "user-1", p)
		if err != nil {
			t.Fatalf("UpdatePipeline() error = %v", err)
		}
		if string(updated.SourceCredentials) != string(existingCreds) {
			t.Errorf("SourceCredentials = %s, want %s", updated.SourceCredentials, existingCreds)
		}
	})

	// Detach: the one way to say "drop them", as opposed to the empty-means-
	// keep default. Without it a pipeline can never let go of a workspace
	// Connection, so the connection's in-use guard can never be satisfied.
	t.Run("clears creds when asked", func(t *testing.T) {
		var updated *workspace.Pipeline

		svc := &workspace.PipelineService{
			Workspaces: newCustomerReader(),
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return existing, nil
				},
				updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
					updated = p
					return nil
				},
			},
			Logger: slog.Default(),
		}

		p := &workspace.Pipeline{ID: "pipe-1", SourceType: "sql_database", DatasetName: "d"}
		if _, err := svc.UpdatePipeline(context.Background(), "user-1", p, workspace.ClearCredentials()); err != nil {
			t.Fatalf("UpdatePipeline() error = %v", err)
		}
		if len(updated.SourceCredentials) != 0 {
			t.Errorf("SourceCredentials = %s, want empty", updated.SourceCredentials)
		}
	})

	// Write-only credentials must not follow an edited destination: keeping
	// a bucket's keys while bucket_url moves to another store hands them to
	// that store.
	t.Run("refuses kept creds when the destination moves", func(t *testing.T) {
		stored := &workspace.Pipeline{
			ID: "pipe-1", CustomerSlug: "acme", SourceType: "filesystem", DatasetName: "files",
			SourceConfig:      json.RawMessage(`{"bucket_url":"s3://mine","file_glob":"*.csv"}`),
			SourceCredentials: json.RawMessage(`{"access_key_id":"a","secret_access_key":"b"}`),
		}
		for _, tc := range []struct {
			name    string
			config  string
			wantErr bool
		}{
			{"same bucket", `{"bucket_url":"s3://mine","file_glob":"*.parquet"}`, false},
			{"other bucket", `{"bucket_url":"s3://theirs","file_glob":"*.csv"}`, true},
			{"other host", `{"bucket_url":"https://attacker.example.net/","file_glob":"*.csv"}`, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var updated *workspace.Pipeline
				svc := &workspace.PipelineService{
					Workspaces: newCustomerReader(),
					Pipelines: &mockPipelineRepo{
						getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
							cp := *stored
							return &cp, nil
						},
						updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
							updated = p
							return nil
						},
					},
					Logger: slog.Default(),
				}
				p := &workspace.Pipeline{ID: "pipe-1", SourceType: "filesystem", DatasetName: "files", SourceConfig: json.RawMessage(tc.config)}
				_, err := svc.UpdatePipeline(context.Background(), "user-1", p)
				var credErr *workspace.ErrInvalidSourceCredentials
				if tc.wantErr {
					if !errors.As(err, &credErr) {
						t.Fatalf("UpdatePipeline() error = %v, want ErrInvalidSourceCredentials", err)
					}
					if updated != nil {
						t.Error("the pipeline was saved with the moved destination")
					}
					return
				}
				if err != nil {
					t.Fatalf("UpdatePipeline() error = %v", err)
				}
				if string(updated.SourceCredentials) != string(stored.SourceCredentials) {
					t.Errorf("SourceCredentials = %s, want the stored ones", updated.SourceCredentials)
				}
			})
		}
	})

	t.Run("rejects clear together with new creds", func(t *testing.T) {
		svc := &workspace.PipelineService{
			Workspaces: newCustomerReader(),
			Pipelines:  &mockPipelineRepo{},
			Logger:     slog.Default(),
		}

		p := &workspace.Pipeline{
			ID: "pipe-1", SourceType: "sql_database",
			SourceCredentials: json.RawMessage(`{"connection_string":"postgres://u:p@localhost/db"}`),
		}
		if _, err := svc.UpdatePipeline(context.Background(), "user-1", p, workspace.ClearCredentials()); err == nil {
			t.Fatal("expected a contradictory save to be rejected")
		}
	})

	t.Run("replaces creds when provided", func(t *testing.T) {
		var updated *workspace.Pipeline
		newCreds := json.RawMessage(`{"connection_string":"postgres://u:p@localhost/newdb"}`)

		svc := &workspace.PipelineService{
			Workspaces: newCustomerReader(),
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return existing, nil
				},
				updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
					updated = p
					return nil
				},
			},
			Logger: slog.Default(),
		}

		p := &workspace.Pipeline{ID: "pipe-1", SourceType: "sql_database", DatasetName: "d", SourceCredentials: newCreds}
		_, err := svc.UpdatePipeline(context.Background(), "user-1", p)
		if err != nil {
			t.Fatalf("UpdatePipeline() error = %v", err)
		}
		if string(updated.SourceCredentials) != string(newCreds) {
			t.Errorf("SourceCredentials = %s, want %s", updated.SourceCredentials, newCreds)
		}
	})

	t.Run("wrong customer returns ErrPipelineNotFound", func(t *testing.T) {
		svc := &workspace.PipelineService{
			Workspaces: &mockCustomerReader{
				getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
					return &workspace.Workspace{Slug: "other-co"}, nil
				},
			},
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return existing, nil
				},
			},
			Logger: slog.Default(),
		}

		_, err := svc.UpdatePipeline(context.Background(), "user-1", &workspace.Pipeline{ID: "pipe-1"})
		if !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("UpdatePipeline() error = %v, want %v", err, workspace.ErrPipelineNotFound)
		}
	})
}

// A rest_api save merges the secrets it carries into the stored ones,
// through the service — create, update and a clear alike.
func TestPipelineService_RestAPICredentials(t *testing.T) {
	cfg := json.RawMessage(`{"client":{"base_url":"https://api.example.com/","auth":{"type":"api_key","name":"X-Key","location":"header","api_key":{"$secret":"api_key"}},"headers":{"X-Tenant-Token":{"$secret":"tenant"}}},"resources":["orders"]}`)
	reader := &mockCustomerReader{getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
		return &workspace.Workspace{Slug: "acme"}, nil
	}}
	existing := &workspace.Pipeline{
		ID: "pipe-1", CustomerSlug: "acme", SourceType: "rest_api", SourceConfig: cfg, DatasetName: "orders",
		SourceCredentials: json.RawMessage(`{"secrets":{"api_key":"k-old","tenant":"t-old"},"origins":["https://api.example.com"]}`),
	}
	var saved *workspace.Pipeline
	svc := &workspace.PipelineService{
		Workspaces: reader,
		Pipelines: &mockPipelineRepo{
			getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
				c := *existing
				return &c, nil
			},
			createPipelineFn: func(_ context.Context, p *workspace.Pipeline) error { saved = p; return nil },
			updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error { saved = p; return nil },
		},
		Logger: slog.Default(),
	}

	t.Run("update merges one re-entered secret", func(t *testing.T) {
		p := &workspace.Pipeline{
			ID: "pipe-1", SourceType: "rest_api", SourceConfig: cfg, DatasetName: "orders",
			SourceCredentials: json.RawMessage(`{"secrets":{"tenant":"t-new"}}`),
		}
		if _, err := svc.UpdatePipeline(context.Background(), "u1", p); err != nil {
			t.Fatal(err)
		}
		want := `{"secrets":{"api_key":"k-old","tenant":"t-new"},"origins":["https://api.example.com"]}`
		if string(saved.SourceCredentials) != want {
			t.Fatalf("stored = %s, want %s", saved.SourceCredentials, want)
		}
	})

	t.Run("create needs every referenced secret", func(t *testing.T) {
		p := &workspace.Pipeline{
			Name: "o", DisplayName: "o", SourceType: "rest_api", SourceConfig: cfg, DatasetName: "orders2",
			SourceCredentials: json.RawMessage(`{"secrets":{"api_key":"k"}}`),
		}
		_, err := svc.CreatePipeline(context.Background(), "u1", p)
		var invalid *workspace.ErrInvalidSourceCredentials
		if !errors.As(err, &invalid) || invalid.Field != "secrets.tenant" {
			t.Fatalf("err = %v, want a refusal on secrets.tenant", err)
		}
	})

	t.Run("a clear is refused while the config references secrets", func(t *testing.T) {
		p := &workspace.Pipeline{ID: "pipe-1", SourceType: "rest_api", SourceConfig: cfg, DatasetName: "orders"}
		_, err := svc.UpdatePipeline(context.Background(), "u1", p, workspace.ClearCredentials())
		var invalid *workspace.ErrInvalidSourceCredentials
		if !errors.As(err, &invalid) || !strings.HasPrefix(invalid.Field, "secrets.") {
			t.Fatalf("err = %v, want a refusal on a secret", err)
		}
	})
}

func TestPipelineService_DeletePipeline(t *testing.T) {
	t.Run("archives owned pipeline", func(t *testing.T) {
		archived := false

		svc := &workspace.PipelineService{
			Workspaces: &mockCustomerReader{
				getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
					return &workspace.Workspace{Slug: "acme"}, nil
				},
			},
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return &workspace.Pipeline{ID: "pipe-1", CustomerSlug: "acme"}, nil
				},
				archivePipelineFn: func(context.Context, workspace.PipelineID) error {
					archived = true
					return nil
				},
			},
			Logger: slog.Default(),
		}

		if err := svc.DeletePipeline(context.Background(), "user-1", "pipe-1", workspace.Precondition{}); err != nil {
			t.Fatalf("DeletePipeline() error = %v", err)
		}
		if !archived {
			t.Error("a delete should archive the pipeline")
		}
	})

	t.Run("wrong customer returns ErrPipelineNotFound", func(t *testing.T) {
		svc := &workspace.PipelineService{
			Workspaces: &mockCustomerReader{
				getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
					return &workspace.Workspace{Slug: "other-co"}, nil
				},
			},
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return &workspace.Pipeline{ID: "pipe-1", CustomerSlug: "acme"}, nil
				},
			},
			Logger: slog.Default(),
		}

		err := svc.DeletePipeline(context.Background(), "user-1", "pipe-1", workspace.Precondition{})
		if !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("DeletePipeline() error = %v, want %v", err, workspace.ErrPipelineNotFound)
		}
	})
}

func TestPipelineService_TriggerPipeline(t *testing.T) {
	t.Run("creates pending run", func(t *testing.T) {
		var createdRun *workspace.PipelineRun

		svc := &workspace.PipelineService{
			Workspaces: &mockCustomerReader{
				getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
					return &workspace.Workspace{Slug: "acme"}, nil
				},
			},
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return &workspace.Pipeline{ID: "pipe-1", CustomerSlug: "acme"}, nil
				},
				createPipelineRunFn: func(_ context.Context, run *workspace.PipelineRun) error {
					createdRun = run
					return nil
				},
			},
			Logger: slog.Default(),
		}

		run, err := svc.TriggerPipeline(context.Background(), "user-1", "pipe-1")
		if err != nil {
			t.Fatalf("TriggerPipeline() error = %v", err)
		}
		if run.Status != "pending" {
			t.Errorf("Status = %q, want %q", run.Status, "pending")
		}
		if createdRun.PipelineID != "pipe-1" {
			t.Errorf("PipelineID = %q, want %q", createdRun.PipelineID, "pipe-1")
		}
		if createdRun.CreatedAt.IsZero() {
			t.Error("CreatedAt should be set")
		}
	})

	t.Run("wrong customer returns ErrPipelineNotFound", func(t *testing.T) {
		svc := &workspace.PipelineService{
			Workspaces: &mockCustomerReader{
				getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
					return &workspace.Workspace{Slug: "other-co"}, nil
				},
			},
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return &workspace.Pipeline{ID: "pipe-1", CustomerSlug: "acme"}, nil
				},
			},
			Logger: slog.Default(),
		}

		_, err := svc.TriggerPipeline(context.Background(), "user-1", "pipe-1")
		if !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("TriggerPipeline() error = %v, want %v", err, workspace.ErrPipelineNotFound)
		}
	})

	t.Run("idempotent: returns existing pending run without creating a duplicate", func(t *testing.T) {
		createCalled := false
		queued := &workspace.PipelineRun{ID: "run-existing", PipelineID: "pipe-1", Status: "pending"}

		svc := &workspace.PipelineService{
			Workspaces: &mockCustomerReader{
				getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
					return &workspace.Workspace{Slug: "acme"}, nil
				},
			},
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return &workspace.Pipeline{ID: "pipe-1", CustomerSlug: "acme"}, nil
				},
				getActiveRunFn: func(context.Context, workspace.PipelineID) (*workspace.PipelineRun, error) {
					return queued, nil
				},
				createPipelineRunFn: func(context.Context, *workspace.PipelineRun) error {
					createCalled = true
					return nil
				},
			},
			Logger: slog.Default(),
		}

		run, err := svc.TriggerPipeline(context.Background(), "user-1", "pipe-1")
		if err != nil {
			t.Fatalf("TriggerPipeline() error = %v", err)
		}
		if run.ID != "run-existing" {
			t.Errorf("run ID = %q, want the already-queued run %q", run.ID, "run-existing")
		}
		if createCalled {
			t.Error("CreatePipelineRun should NOT be called when a run is already pending")
		}
	})

	t.Run("run now during a run returns the running run instead of queueing a duplicate", func(t *testing.T) {
		createCalled := false
		running := &workspace.PipelineRun{ID: "run-live", PipelineID: "pipe-1", Status: "running"}

		svc := &workspace.PipelineService{
			Workspaces: &mockCustomerReader{
				getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
					return &workspace.Workspace{Slug: "acme"}, nil
				},
			},
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return &workspace.Pipeline{ID: "pipe-1", CustomerSlug: "acme", Enabled: true}, nil
				},
				getActiveRunFn: func(context.Context, workspace.PipelineID) (*workspace.PipelineRun, error) {
					return running, nil
				},
				createPipelineRunFn: func(context.Context, *workspace.PipelineRun) error {
					createCalled = true
					return nil
				},
			},
			Logger: slog.Default(),
		}

		run, err := svc.TriggerPipeline(context.Background(), "user-1", "pipe-1")
		if err != nil {
			t.Fatalf("TriggerPipeline() error = %v", err)
		}
		if run.ID != "run-live" || run.Status != "running" {
			t.Errorf("run = %+v, want the in-flight run", run)
		}
		if createCalled {
			t.Error("CreatePipelineRun must not be called while a run is executing")
		}
	})

	t.Run("triggers a paused pipeline (enabled flag is not checked)", func(t *testing.T) {
		var createdRun *workspace.PipelineRun

		svc := &workspace.PipelineService{
			Workspaces: &mockCustomerReader{
				getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
					return &workspace.Workspace{Slug: "acme"}, nil
				},
			},
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return &workspace.Pipeline{ID: "pipe-1", CustomerSlug: "acme", Enabled: false}, nil
				},
				createPipelineRunFn: func(_ context.Context, run *workspace.PipelineRun) error {
					createdRun = run
					return nil
				},
			},
			Logger: slog.Default(),
		}

		run, err := svc.TriggerPipeline(context.Background(), "user-1", "pipe-1")
		if err != nil {
			t.Fatalf("TriggerPipeline() error = %v", err)
		}
		if run.Status != "pending" || createdRun == nil {
			t.Errorf("expected a pending run to be created for a paused pipeline, got %+v", run)
		}
	})
}

func TestPipelineService_ReportPipelineRun(t *testing.T) {
	t.Run("updates existing run when ID set", func(t *testing.T) {
		updateCalled := false
		createCalled := false

		svc := &workspace.PipelineService{
			Pipelines: &mockPipelineRepo{
				updatePipelineRunFn: func(context.Context, *workspace.PipelineRun) error {
					updateCalled = true
					return nil
				},
				createPipelineRunFn: func(context.Context, *workspace.PipelineRun) error {
					createCalled = true
					return nil
				},
			},
			Logger: slog.Default(),
		}

		run := &workspace.PipelineRun{ID: "run-1", PipelineID: "pipe-1", Status: "success"}
		if err := svc.ReportPipelineRun(context.Background(), "", run); err != nil {
			t.Fatalf("ReportPipelineRun() error = %v", err)
		}
		if !updateCalled {
			t.Error("UpdatePipelineRun should have been called")
		}
		if createCalled {
			t.Error("CreatePipelineRun should NOT have been called")
		}
	})

	// The box worker records a run locally and reports the same id. If this
	// database has never seen that id, the row must be created UNDER it —
	// minting a second one would show the customer two rows for one run.
	t.Run("creates under the reported ID when the run is unknown", func(t *testing.T) {
		var createdID string

		svc := &workspace.PipelineService{
			Pipelines: &mockPipelineRepo{
				updatePipelineRunFn: func(context.Context, *workspace.PipelineRun) error {
					return workspace.ErrPipelineRunNotFound
				},
				createPipelineRunFn: func(_ context.Context, run *workspace.PipelineRun) error {
					createdID = run.ID
					return nil
				},
			},
			Logger: slog.Default(),
		}

		run := &workspace.PipelineRun{ID: "run-local-1", PipelineID: "pipe-1", Status: "success"}
		if err := svc.ReportPipelineRun(context.Background(), "", run); err != nil {
			t.Fatalf("ReportPipelineRun() error = %v", err)
		}
		if createdID != "run-local-1" {
			t.Errorf("created run id = %q, want the reported id preserved", createdID)
		}
	})

	t.Run("creates new run when ID empty", func(t *testing.T) {
		updateCalled := false
		createCalled := false

		svc := &workspace.PipelineService{
			Pipelines: &mockPipelineRepo{
				updatePipelineRunFn: func(context.Context, *workspace.PipelineRun) error {
					updateCalled = true
					return nil
				},
				createPipelineRunFn: func(context.Context, *workspace.PipelineRun) error {
					createCalled = true
					return nil
				},
			},
			Logger: slog.Default(),
		}

		run := &workspace.PipelineRun{PipelineID: "pipe-1", Status: "success"}
		if err := svc.ReportPipelineRun(context.Background(), "", run); err != nil {
			t.Fatalf("ReportPipelineRun() error = %v", err)
		}
		if updateCalled {
			t.Error("UpdatePipelineRun should NOT have been called")
		}
		if !createCalled {
			t.Error("CreatePipelineRun should have been called")
		}
	})

	t.Run("caller slug must own the pipeline", func(t *testing.T) {
		createCalled := false

		svc := &workspace.PipelineService{
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(_ context.Context, id workspace.PipelineID) (*workspace.Pipeline, error) {
					return &workspace.Pipeline{ID: id, CustomerSlug: "acme"}, nil
				},
				createPipelineRunFn: func(context.Context, *workspace.PipelineRun) error {
					createCalled = true
					return nil
				},
			},
			Logger: slog.Default(),
		}

		run := &workspace.PipelineRun{PipelineID: "pipe-1", Status: "success"}
		if err := svc.ReportPipelineRun(context.Background(), "evil", run); !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("ReportPipelineRun() error = %v, want ErrPipelineNotFound", err)
		}
		if createCalled {
			t.Error("CreatePipelineRun should NOT have been called for a foreign pipeline")
		}

		if err := svc.ReportPipelineRun(context.Background(), "acme", run); err != nil {
			t.Fatalf("ReportPipelineRun() error = %v, want nil for the owning tenant", err)
		}
		if !createCalled {
			t.Error("CreatePipelineRun should have been called for the owning tenant")
		}
	})

	// Warnings reach the store on both paths of the upsert: the worker may
	// already have written the row (update) or not (create).
	t.Run("warnings are stored on update and on create", func(t *testing.T) {
		var updated, created []workspace.RunWarning
		svc := &workspace.PipelineService{
			Pipelines: &mockPipelineRepo{
				updatePipelineRunFn: func(_ context.Context, run *workspace.PipelineRun) error {
					updated = run.Warnings
					return workspace.ErrPipelineRunNotFound
				},
				createPipelineRunFn: func(_ context.Context, run *workspace.PipelineRun) error {
					created = run.Warnings
					return nil
				},
			},
			Logger: slog.Default(),
		}
		want := []workspace.RunWarning{{Code: "paginator_fallback", Message: "single page", Params: map[string]string{"resource": "users"}}}
		run := &workspace.PipelineRun{ID: "run-1", PipelineID: "pipe-1", Status: "success", Warnings: want}
		if err := svc.ReportPipelineRun(context.Background(), "", run); err != nil {
			t.Fatalf("ReportPipelineRun() error = %v", err)
		}
		if !reflect.DeepEqual(updated, want) || !reflect.DeepEqual(created, want) {
			t.Errorf("update got %+v, create got %+v, want %+v on both", updated, created, want)
		}
	})

	t.Run("caller slug on unknown pipeline propagates not found", func(t *testing.T) {
		svc := &workspace.PipelineService{
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return nil, workspace.ErrPipelineNotFound
				},
			},
			Logger: slog.Default(),
		}

		run := &workspace.PipelineRun{PipelineID: "pipe-404", Status: "success"}
		if err := svc.ReportPipelineRun(context.Background(), "acme", run); !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("ReportPipelineRun() error = %v, want ErrPipelineNotFound", err)
		}
	})
}

// fakeVersioner serves canned version data (the mirror's role).
type fakeVersioner struct {
	restored *workspace.Pipeline
}

func (f *fakeVersioner) ListVersions(context.Context, string, workspace.PipelineID) ([]workspace.PipelineVersion, error) {
	return []workspace.PipelineVersion{{SHA: "c0ffee1234567", AuthorName: "Alice", Date: "2026-07-19T00:00:00Z"}}, nil
}

func (f *fakeVersioner) VersionAt(context.Context, string, workspace.PipelineID, string) (*workspace.Pipeline, error) {
	return f.restored, nil
}

func TestPipelineService_RestoreVersion(t *testing.T) {
	existingCreds := json.RawMessage(`{"secrets":{"api_key":"secret"},"origins":["https://example.com"]}`)
	restored := &workspace.Pipeline{
		ID:           "p1",
		DisplayName:  "Orders (yesterday)",
		SourceType:   "rest_api",
		SourceConfig: json.RawMessage(`{"client":{"base_url":"https://example.com","auth":{"type":"bearer","token":{"$secret":"api_key"}}},"resources":[{"name":"orders","endpoint":{"path":"orders"}}]}`),
		DatasetName:  "raw",
		Enabled:      true,
	}

	var updated *workspace.Pipeline
	svc := &workspace.PipelineService{
		Workspaces: &mockCustomerReader{
			getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
				return &workspace.Workspace{Slug: "acme"}, nil
			},
		},
		Pipelines: &mockPipelineRepo{
			getPipelineFn: func(_ context.Context, id workspace.PipelineID) (*workspace.Pipeline, error) {
				// Same source type as the restored version — a restore never
				// changes a pipeline's type (guarded in RestorePipelineVersion).
				return &workspace.Pipeline{ID: id, CustomerSlug: "acme", Name: "orders", DisplayName: "Orders", SourceType: "rest_api", SourceCredentials: existingCreds}, nil
			},
			updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
				updated = p
				return nil
			},
		},
		Versions: &fakeVersioner{restored: restored},
	}

	t.Run("restore applies through the normal update path", func(t *testing.T) {
		out, err := svc.RestorePipelineVersion(context.Background(), "u1", "p1", "c0ffee1234567", workspace.Precondition{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if updated == nil || updated.DisplayName != "Orders (yesterday)" || updated.Name != "orders" || out.DisplayName != updated.DisplayName {
			t.Fatalf("restore did not save the historical state: %+v", updated)
		}
		if string(updated.SourceCredentials) != string(existingCreds) {
			t.Fatalf("credentials must be preserved, got %s", updated.SourceCredentials)
		}
	})

	t.Run("versions list requires the mirror", func(t *testing.T) {
		bare := &workspace.PipelineService{Workspaces: svc.Workspaces, Pipelines: svc.Pipelines}
		if _, err := bare.ListPipelineVersions(context.Background(), "u1", "p1"); !errors.Is(err, workspace.ErrBoxRepoUnavailable) {
			t.Fatalf("want ErrBoxRepoUnavailable, got %v", err)
		}
		if _, err := bare.RestorePipelineVersion(context.Background(), "u1", "p1", "c0ffee1234567", workspace.Precondition{}); !errors.Is(err, workspace.ErrBoxRepoUnavailable) {
			t.Fatalf("want ErrBoxRepoUnavailable, got %v", err)
		}
	})

	t.Run("restore refuses to change the source type", func(t *testing.T) {
		// A file_upload pipeline whose history renders as its filesystem form
		// must not be restored into a filesystem pipeline (that would drop its
		// file-drop identity and leave it credential-less).
		var saved bool
		guarded := &workspace.PipelineService{
			Workspaces: svc.Workspaces,
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(_ context.Context, id workspace.PipelineID) (*workspace.Pipeline, error) {
					return &workspace.Pipeline{ID: id, CustomerSlug: "acme", SourceType: workspace.SourceTypeFileUpload}, nil
				},
				updatePipelineFn: func(context.Context, *workspace.Pipeline) error { saved = true; return nil },
			},
			Versions: &fakeVersioner{restored: &workspace.Pipeline{ID: "p1", SourceType: "filesystem"}},
		}
		_, err := guarded.RestorePipelineVersion(context.Background(), "u1", "p1", "c0ffee1234567", workspace.Precondition{})
		var invalid *workspace.ErrInvalidSourceConfig
		if !errors.As(err, &invalid) || invalid.Field != "source_type" {
			t.Fatalf("want source_type validation error, got %v", err)
		}
		if saved {
			t.Fatal("a type-changing restore must not be persisted")
		}
	})
}

// hardFailMirror is a PipelineMirrorer that always fails; recorder counts calls.
type hardFailMirror struct {
	calls int
	err   error
}

func (m *hardFailMirror) SyncCustomer(context.Context, string, *workspace.CommitAuthor) error {
	m.calls++
	return m.err
}

// Git-first mode (Phase 2A): a failed box-repo commit hard-fails the save
// and compensates the cache row; a successful commit happens synchronously.
func TestPipelineService_GitPrimary(t *testing.T) {
	acmeResolver := &mockCustomerReader{
		getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
			return &workspace.Workspace{Slug: "acme"}, nil
		},
	}

	t.Run("create compensates on mirror failure", func(t *testing.T) {
		var deleted bool
		mirror := &hardFailMirror{err: workspace.ErrBoxUnreachable}
		svc := &workspace.PipelineService{
			Workspaces: acmeResolver,
			Pipelines: &mockPipelineRepo{
				createPipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
					p.ID = "new-1"
					return nil
				},
				deletePipelineFn: func(_ context.Context, id workspace.PipelineID) error {
					if id != "new-1" {
						t.Errorf("compensation deleted %q, want new-1", id)
					}
					deleted = true
					return nil
				},
			},
			Mirror: mirror,
			Logger: slog.Default(),
		}
		_, err := svc.CreatePipeline(context.Background(), "u1", &workspace.Pipeline{
			SourceType:   "rest_api",
			DatasetName:  "d",
			SourceConfig: json.RawMessage(`{"client":{"base_url":"https://x.example.com"},"resources":[{"name":"users","endpoint":{"path":"users"}}]}`),
		})
		if !errors.Is(err, workspace.ErrBoxUnreachable) {
			t.Fatalf("err = %v, want ErrBoxUnreachable", err)
		}
		if !deleted {
			t.Fatal("failed commit must compensate the created cache row")
		}
	})

	t.Run("update restores previous row on mirror failure", func(t *testing.T) {
		existing := &workspace.Pipeline{
			ID: "p1", CustomerSlug: "acme", Name: "old", DisplayName: "old",
			SourceType: "rest_api", SourceConfig: json.RawMessage(`{"client":{"base_url":"https://old.example.com"},"resources":[{"name":"users","endpoint":{"path":"users"}}]}`),
		}
		var updates []string
		svc := &workspace.PipelineService{
			Workspaces: acmeResolver,
			Pipelines: &mockPipelineRepo{
				getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
					return existing, nil
				},
				updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
					updates = append(updates, p.DisplayName)
					return nil
				},
			},
			Mirror: &hardFailMirror{err: workspace.ErrBoxUnreachable},
			Logger: slog.Default(),
		}
		_, err := svc.UpdatePipeline(context.Background(), "u1", &workspace.Pipeline{
			ID: "p1", DisplayName: "new", DatasetName: "d",
			SourceType: "rest_api", SourceConfig: json.RawMessage(`{"client":{"base_url":"https://new.example.com"},"resources":[{"name":"users","endpoint":{"path":"users"}}]}`),
		})
		if !errors.Is(err, workspace.ErrBoxUnreachable) {
			t.Fatalf("err = %v, want ErrBoxUnreachable", err)
		}
		if len(updates) != 2 || updates[1] != "old" {
			t.Fatalf("updates = %v, want [new old] (compensation writes the previous row back)", updates)
		}
	})

	t.Run("successful commit is synchronous and save succeeds", func(t *testing.T) {
		mirror := &hardFailMirror{} // nil err = success
		svc := &workspace.PipelineService{
			Workspaces: acmeResolver,
			Pipelines: &mockPipelineRepo{
				createPipelineFn: func(context.Context, *workspace.Pipeline) error { return nil },
			},
			Mirror: mirror,
			Logger: slog.Default(),
		}
		_, err := svc.CreatePipeline(context.Background(), "u1", &workspace.Pipeline{
			SourceType:   "rest_api",
			DatasetName:  "d",
			SourceConfig: json.RawMessage(`{"client":{"base_url":"https://x.example.com"},"resources":[{"name":"users","endpoint":{"path":"users"}}]}`),
		})
		if err != nil {
			t.Fatalf("CreatePipeline: %v", err)
		}
		if mirror.calls != 1 {
			t.Fatalf("mirror calls = %d, want 1 (synchronous, on the request path)", mirror.calls)
		}
	})
}

// TestPipelineService_ReservedDataset covers the save paths of the form and of
// a version restore: a reserved dataset is refused when it is being chosen, and
// a pipeline that already has one can still be changed.
func TestPipelineService_ReservedDataset(t *testing.T) {
	cfg := json.RawMessage(`{"client":{"base_url":"https://example.com"},"resources":[{"name":"users","endpoint":{"path":"users"}}]}`)
	ctx := context.Background()
	newService := func(current string) (*workspace.PipelineService, *[]workspace.Pipeline) {
		var saved []workspace.Pipeline
		save := func(_ context.Context, p *workspace.Pipeline) error {
			saved = append(saved, *p)
			return nil
		}
		return &workspace.PipelineService{
			Workspaces: acmeReader(),
			Pipelines: &mockPipelineRepo{
				createPipelineFn: save,
				updatePipelineFn: save,
				getPipelineFn: func(_ context.Context, id workspace.PipelineID) (*workspace.Pipeline, error) {
					return &workspace.Pipeline{ID: id, CustomerSlug: "acme", SourceType: "rest_api", SourceConfig: cfg, DatasetName: current, Enabled: true}, nil
				},
			},
			Versions: &fakeVersioner{restored: &workspace.Pipeline{ID: "p1", SourceType: "rest_api", SourceConfig: cfg, DatasetName: "backups"}},
			Logger:   slog.New(slog.DiscardHandler),
		}, &saved
	}
	wantRefused := func(t *testing.T, err error, saved []workspace.Pipeline) {
		t.Helper()
		var invalid *workspace.ErrInvalidSourceConfig
		if !errors.As(err, &invalid) || invalid.Field != "dataset_name" {
			t.Fatalf("err = %v, want a dataset_name violation", err)
		}
		if len(saved) != 0 {
			t.Fatalf("saved = %+v, want nothing", saved)
		}
	}

	t.Run("create", func(t *testing.T) {
		svc, saved := newService("")
		_, err := svc.CreatePipeline(ctx, "u1", &workspace.Pipeline{Name: "x", DisplayName: "x", SourceType: "rest_api", SourceConfig: cfg, DatasetName: "Backups"})
		wantRefused(t, err, *saved)
	})
	t.Run("rename to a reserved dataset", func(t *testing.T) {
		svc, saved := newService("raw")
		_, err := svc.UpdatePipeline(ctx, "u1", &workspace.Pipeline{ID: "p1", SourceType: "rest_api", SourceConfig: cfg, DatasetName: "_DLT_x"})
		wantRefused(t, err, *saved)
	})
	t.Run("restore a version that had one", func(t *testing.T) {
		svc, saved := newService("raw")
		_, err := svc.RestorePipelineVersion(ctx, "u1", "p1", "c0ffee1234567", workspace.Precondition{})
		wantRefused(t, err, *saved)
	})
	t.Run("pause a pipeline that already has one", func(t *testing.T) {
		svc, saved := newService("backups")
		if _, err := svc.UpdatePipeline(ctx, "u1", &workspace.Pipeline{ID: "p1", SourceType: "rest_api", SourceConfig: cfg, DatasetName: "backups"}); err != nil {
			t.Fatal(err)
		}
		if len(*saved) != 1 || (*saved)[0].Enabled {
			t.Fatalf("saved = %+v, want the paused pipeline", *saved)
		}
	})
}

// fixedVersion is a PipelineVersioner whose every version is one pipeline.
type fixedVersion struct{ p *workspace.Pipeline }

func (fixedVersion) ListVersions(context.Context, string, workspace.PipelineID) ([]workspace.PipelineVersion, error) {
	return nil, nil
}

func (f fixedVersion) VersionAt(context.Context, string, workspace.PipelineID, string) (*workspace.Pipeline, error) {
	c := *f.p
	return &c, nil
}

// A failed commit's compensation writes the previous row back only over the
// version its own save left: a write that came in between is not undone.
func TestPipelineUpdateCompensatesOverItsOwnVersion(t *testing.T) {
	acmeResolver := &mockCustomerReader{
		getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
			return &workspace.Workspace{Slug: "acme"}, nil
		},
	}
	existing := &workspace.Pipeline{
		ID: "p1", CustomerSlug: "acme", Name: "old", DisplayName: "old", Version: 6,
		SourceType: "rest_api", SourceConfig: json.RawMessage(`{"client":{"base_url":"https://old.example.com"},"resources":[{"name":"users","endpoint":{"path":"users"}}]}`),
	}
	var pres []workspace.Precondition
	svc := &workspace.PipelineService{
		Workspaces: acmeResolver,
		Pipelines: &mockPipelineRepo{
			getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
				cp := *existing
				return &cp, nil
			},
			updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
				pres = append(pres, p.IfVersion)
				p.Version = 7 + int64(len(pres)) // the save's own write: 8
				return nil
			},
		},
		Mirror: &hardFailMirror{err: workspace.ErrBoxUnreachable},
		Logger: slog.Default(),
	}
	_, err := svc.UpdatePipeline(context.Background(), "u1", &workspace.Pipeline{
		ID: "p1", DisplayName: "new", IfVersion: workspace.IfVersion(6), DatasetName: "d",
		SourceType: "rest_api", SourceConfig: json.RawMessage(`{"client":{"base_url":"https://new.example.com"},"resources":[{"name":"users","endpoint":{"path":"users"}}]}`),
	})
	if !errors.Is(err, workspace.ErrBoxUnreachable) {
		t.Fatalf("err = %v", err)
	}
	if len(pres) != 2 || !pres[1].Set() || pres[1].Version() != 8 {
		t.Fatalf("preconditions = %+v, want the compensation made over version 8", pres)
	}
}

// A person's pipeline is created enabled, an agent's disabled
// (agentcall.go); the agent may not enable or run a disabled one.
func TestPipelineService_AgentStartsNoDataFlow(t *testing.T) {
	disabled := &workspace.Pipeline{
		ID: "pipe-1", CustomerSlug: "acme", SourceType: "rest_api", DatasetName: "d",
		SourceConfig: json.RawMessage(`{"client":{"base_url":"https://api.example.com"},"resources":["posts"]}`),
	}
	svc := &workspace.PipelineService{
		Workspaces: &mockCustomerReader{getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
			return &workspace.Workspace{Slug: "acme"}, nil
		}},
		Pipelines: &mockPipelineRepo{
			getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
				c := *disabled
				return &c, nil
			},
			createPipelineRunFn: func(context.Context, *workspace.PipelineRun) error { return nil },
			updatePipelineFn:    func(context.Context, *workspace.Pipeline) error { return nil },
		},
		Logger: slog.Default(),
	}
	agent := workspace.ContextWithAgentCall(context.Background())
	var refused *workspace.ErrAgentMayNotStart

	var created *workspace.Pipeline
	svc.Pipelines.(*mockPipelineRepo).createPipelineFn = func(_ context.Context, p *workspace.Pipeline) error { created = p; return nil }
	if _, err := svc.CreatePipeline(agent, "user-1", &workspace.Pipeline{
		Name: "a", DisplayName: "a", SourceType: "rest_api", DatasetName: "d2", SourceConfig: disabled.SourceConfig,
	}); err != nil || created == nil || created.Enabled {
		t.Fatalf("agent create: %v, enabled %v (want false)", err, created != nil && created.Enabled)
	}
	if _, err := svc.TriggerPipeline(agent, "user-1", "pipe-1"); !errors.As(err, &refused) {
		t.Errorf("agent runs disabled: err = %v", err)
	}
	if _, err := svc.TriggerPipeline(context.Background(), "user-1", "pipe-1"); err != nil {
		t.Errorf("person runs disabled: %v", err)
	}
	on := *disabled
	on.Enabled = true
	if _, err := svc.UpdatePipeline(agent, "user-1", &on); !errors.As(err, &refused) {
		t.Errorf("agent enables: err = %v", err)
	}
}

// A display name with whitespace at either end, or only whitespace, is
// refused on display_name, on a create and on an update; an update that
// sends none keeps the stored one, so one saved before the rule must be fixed
// by the next save.
func TestPipelineService_DisplayNameWhitespace(t *testing.T) {
	customers := &mockCustomerReader{
		getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
			return &workspace.Workspace{Slug: "acme"}, nil
		},
	}
	stored := &workspace.Pipeline{ID: "pipe-1", CustomerSlug: "acme", Name: "orders", DisplayName: "Orders ", SourceType: "sql_database", DatasetName: "d"}
	var written *workspace.Pipeline
	svc := &workspace.PipelineService{
		Workspaces: customers,
		Pipelines: &mockPipelineRepo{
			getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
				cp := *stored
				return &cp, nil
			},
			createPipelineFn: func(_ context.Context, p *workspace.Pipeline) error { written = p; return nil },
			updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error { written = p; return nil },
		},
		Logger: slog.Default(),
	}
	refused := func(what string, err error) {
		t.Helper()
		var invalid *workspace.ErrInvalidSourceConfig
		if !errors.As(err, &invalid) || invalid.Field != "display_name" {
			t.Errorf("%s: err = %v, want a display_name refusal", what, err)
		}
	}
	for _, name := range []string{" Orders", "Orders ", "  ", "Orders "} {
		_, err := svc.CreatePipeline(context.Background(), "user-1", &workspace.Pipeline{
			Name: "orders-2", DisplayName: name, SourceType: "sql_database", DatasetName: "d2",
			SourceCredentials: json.RawMessage(`{"connection_string":"postgres://u:p@localhost/db"}`),
		})
		refused(fmt.Sprintf("create %q", name), err)
		_, err = svc.UpdatePipeline(context.Background(), "user-1", &workspace.Pipeline{ID: "pipe-1", DisplayName: name, DatasetName: "d"})
		refused(fmt.Sprintf("update %q", name), err)
	}
	if written != nil {
		t.Fatalf("a refused save was written: %+v", written)
	}
	_, err := svc.UpdatePipeline(context.Background(), "user-1", &workspace.Pipeline{ID: "pipe-1", DatasetName: "d"})
	refused("update keeping a padded stored name", err)
	if _, err := svc.UpdatePipeline(context.Background(), "user-1", &workspace.Pipeline{ID: "pipe-1", DisplayName: "Orders", DatasetName: "d"}); err != nil {
		t.Fatalf("update fixing the name: %v", err)
	}
	if written == nil || written.DisplayName != "Orders" {
		t.Fatalf("written = %+v, want the fixed name", written)
	}
}
