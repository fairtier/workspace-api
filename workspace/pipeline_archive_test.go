package workspace_test

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// archiveStore is a stateful in-memory pipeline store with Postgres's archive
// semantics (migration 000017): live reads skip archived rows, a live name is
// unique, a dlt_name is unique across live and archived rows.
type archiveStore struct {
	workspace.PipelineRepository // the run methods are not reached

	rows     map[workspace.PipelineID]*workspace.Pipeline
	renders  *fakeDefRenderStore
	unarch   []workspace.Pipeline
	moves    []workspace.Pipeline
	purged   []workspace.PipelineID
	archived []workspace.PipelineID
}

func newArchiveStore(renders *fakeDefRenderStore, rows ...workspace.Pipeline) *archiveStore {
	s := &archiveStore{rows: map[workspace.PipelineID]*workspace.Pipeline{}, renders: renders}
	for i := range rows {
		p := rows[i]
		s.rows[p.ID] = &p
	}
	return s
}

func (s *archiveStore) list(archived bool) []workspace.Pipeline {
	var out []workspace.Pipeline
	for _, p := range s.rows {
		if (p.ArchivedAt != nil) == archived {
			out = append(out, *p)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (s *archiveStore) ListPipelinesByCustomer(context.Context, string) ([]workspace.Pipeline, error) {
	return s.list(false), nil
}

func (s *archiveStore) ListArchivedPipelinesByCustomer(context.Context, string) ([]workspace.Pipeline, error) {
	return s.list(true), nil
}

func (s *archiveStore) GetPipelineIncludingArchived(_ context.Context, id workspace.PipelineID) (*workspace.Pipeline, error) {
	p, ok := s.rows[id]
	if !ok {
		return nil, workspace.ErrPipelineNotFound
	}
	cp := *p
	return &cp, nil
}

func (s *archiveStore) GetPipeline(ctx context.Context, id workspace.PipelineID) (*workspace.Pipeline, error) {
	p, err := s.GetPipelineIncludingArchived(ctx, id)
	if err == nil && p.ArchivedAt != nil {
		return nil, workspace.ErrPipelineNotFound
	}
	return p, err
}

func (s *archiveStore) GetPipelineByName(_ context.Context, _, name string) (*workspace.Pipeline, error) {
	for _, p := range s.list(false) {
		if p.Name == name {
			return &p, nil
		}
	}
	return nil, workspace.ErrPipelineNotFound
}

func (s *archiveStore) GetPipelineByDltName(_ context.Context, _, dltName string) (*workspace.Pipeline, error) {
	for _, p := range append(s.list(false), s.list(true)...) {
		if p.DltName == dltName {
			return &p, nil
		}
	}
	return nil, workspace.ErrPipelineNotFound
}

func (s *archiveStore) taken(p *workspace.Pipeline) bool {
	for _, o := range s.rows {
		if o.ID == p.ID {
			continue
		}
		if o.DltName == p.DltName || o.ArchivedAt == nil && (o.Name == p.Name || o.DisplayName == p.DisplayName) {
			return true
		}
	}
	return false
}

func (s *archiveStore) CreatePipeline(_ context.Context, p *workspace.Pipeline) error {
	if p.ID == "" {
		p.ID = workspace.PipelineID("new-" + p.Name)
	}
	if p.DltName == "" {
		p.DltName = workspace.IDDltName(p.ID)
	}
	if s.taken(p) {
		return workspace.ErrPipelineAlreadyExists
	}
	cp := *p
	s.rows[p.ID] = &cp
	return nil
}

func (s *archiveStore) UpdatePipeline(_ context.Context, p *workspace.Pipeline) error {
	cur, ok := s.rows[p.ID]
	if !ok || cur.ArchivedAt != nil {
		return workspace.ErrPipelineNotFound
	}
	cp := *p
	cp.DltName, cp.Name = cur.DltName, cur.Name
	s.rows[p.ID] = &cp
	return nil
}

func (s *archiveStore) DeletePipeline(_ context.Context, id workspace.PipelineID) error {
	delete(s.rows, id)
	return nil
}

func (s *archiveStore) PipelineDependants(context.Context, workspace.PipelineID) ([]workspace.Dependant, error) {
	return nil, nil
}

func (s *archiveStore) ArchivePipeline(_ context.Context, id workspace.PipelineID, at time.Time, _ workspace.Precondition) error {
	p, ok := s.rows[id]
	if !ok || p.ArchivedAt != nil {
		return workspace.ErrPipelineNotFound
	}
	p.ArchivedAt = &at
	if s.renders != nil {
		delete(s.renders.rows, id)
	}
	s.archived = append(s.archived, id)
	return nil
}

func (s *archiveStore) restore(p *workspace.Pipeline, wantArchived bool) error {
	cur, ok := s.rows[p.ID]
	if !ok || (cur.ArchivedAt != nil) != wantArchived {
		return workspace.ErrPipelineNotFound
	}
	cp := *p
	cp.DltName, cp.ArchivedAt = cur.DltName, nil
	if s.taken(&cp) {
		return workspace.ErrPipelineAlreadyExists
	}
	s.rows[p.ID] = &cp
	return nil
}

func (s *archiveStore) UnarchivePipeline(_ context.Context, p *workspace.Pipeline) error {
	if err := s.restore(p, true); err != nil {
		return err
	}
	s.unarch = append(s.unarch, *p)
	return nil
}

func (s *archiveStore) MovePipeline(_ context.Context, p *workspace.Pipeline) error {
	if err := s.restore(p, false); err != nil {
		return err
	}
	s.moves = append(s.moves, *p)
	return nil
}

func (s *archiveStore) PurgePipeline(_ context.Context, id workspace.PipelineID, _ workspace.Precondition) error {
	p, ok := s.rows[id]
	if !ok || p.ArchivedAt == nil {
		return workspace.ErrPipelineNotFound
	}
	delete(s.rows, id)
	s.purged = append(s.purged, id)
	return nil
}

func (s *archiveStore) GetEnabledPipelines(context.Context, string) ([]workspace.Pipeline, error) {
	var out []workspace.Pipeline
	for _, p := range s.list(false) {
		if p.Enabled {
			out = append(out, p)
		}
	}
	return out, nil
}

// archivedOrders is importPipeline after a delete: archived, its files gone
// from the repo by the converge that followed, its render bookkeeping gone.
func archivedOrders() workspace.Pipeline {
	p := importPipeline()
	p.CustomerSlug = "acme"
	p.DltName = "orders_state"
	p.SourceConfig = []byte(`{"client":{"base_url":"https://example.com","auth":{"type":"bearer","token":{"$secret":"token"}}},"resources":[{"name":"users","endpoint":{"path":"users"}}]}`)
	p.SourceCredentials = []byte(`{"secrets":{"token":"t0k"},"origins":["https://example.com"]}`)
	at := time.Now().Add(-time.Hour)
	p.ArchivedAt = &at
	return p
}

// restoreMirror is the box's mirror (importer wired) over store, with the
// repo holding orders' rendered file at path.
func restoreMirror(t *testing.T, store *archiveStore, files map[string]workspace.Pipeline) (*workspace.PipelineMirror, *fakeMirrorRepo, *fakeImporter, *fakeNotifier) {
	t.Helper()
	repo := newFakeMirrorRepo(nil)
	for path, p := range files {
		content := renderFile(t, p)
		repo.files[path] = content
		repo.seq++
		repo.shas[path] = "sha-" + path
	}
	imp, notifier := &fakeImporter{}, &fakeNotifier{}
	m := mirrorFor(boxCustomer(), repo, nil)
	m.Pipelines = store
	m.DefinitionRenders = store.renders
	m.Importer = imp
	m.Notifications = notifier
	m.Logger = slog.New(slog.DiscardHandler)
	return m, repo, imp, notifier
}

// renderFile is the definition file the mirror renders for p.
func renderFile(t *testing.T, p workspace.Pipeline) string {
	t.Helper()
	p.ArchivedAt = nil
	repo := newFakeMirrorRepo(nil)
	m := mirrorFor(boxCustomer(), repo, []workspace.Pipeline{p})
	if err := m.SyncCustomer(context.Background(), "acme", nil); err != nil {
		t.Fatal(err)
	}
	content, ok := repo.files["pipelines/"+p.Name+".yaml"]
	if !ok {
		t.Fatalf("no file rendered for %s: %v", p.Name, repo.files)
	}
	return content
}

func TestPipelineMirror_RestoreByDltName(t *testing.T) {
	ctx := context.Background()

	t.Run("a file that comes back un-archives its pipeline", func(t *testing.T) {
		orders := archivedOrders()
		renders := newFakeDefRenderStore()
		store := newArchiveStore(renders, orders)
		m, repo, imp, notifier := restoreMirror(t, store, map[string]workspace.Pipeline{"pipelines/orders.yaml": orders})
		writes := repo.puts + repo.deletes

		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		got := store.rows[orders.ID]
		if len(store.unarch) != 1 || got.ArchivedAt != nil || got.Name != "orders" || got.DltName != "orders_state" {
			t.Fatalf("row after the file came back: %+v (un-archived %d)", got, len(store.unarch))
		}
		if !strings.Contains(string(got.SourceCredentials), "t0k") {
			t.Errorf("stored credentials not kept: %s", got.SourceCredentials)
		}
		if len(imp.imported) != 0 {
			t.Fatalf("imported %+v: a returning file is its old pipeline, not a new one", imp.imported)
		}
		if row := renders.rows[orders.ID]; row.Path != "pipelines/orders.yaml" || row.BlobSHA != repo.shas["pipelines/orders.yaml"] {
			t.Errorf("render bookkeeping: %+v", row)
		}
		if len(notifier.notes) != 1 || !strings.Contains(notifier.notes[0].Title, "restored") {
			t.Errorf("notifications: %+v", notifier.notes)
		}
		if repo.puts+repo.deletes != writes {
			t.Error("the adopt pass must stay read-only toward the repo")
		}

		// The next sweep finds the file tracked: nothing more to do.
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if len(store.unarch) != 1 || len(imp.imported) != 0 || len(notifier.notes) != 1 {
			t.Fatalf("second sweep acted again: un-archived %d, imported %d, notes %d", len(store.unarch), len(imp.imported), len(notifier.notes))
		}
	})

	t.Run("under another path it comes back under that name", func(t *testing.T) {
		orders := archivedOrders()
		store := newArchiveStore(newFakeDefRenderStore(), orders)
		m, _, imp, _ := restoreMirror(t, store, map[string]workspace.Pipeline{"pipelines/orders-eu.yaml": orders})

		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		got := store.rows[orders.ID]
		if got.ArchivedAt != nil || got.Name != "orders-eu" || got.ID != orders.ID || len(imp.imported) != 0 {
			t.Fatalf("row %+v, imported %d", got, len(imp.imported))
		}
	})

	t.Run("a moved file moves its live pipeline", func(t *testing.T) {
		orders := archivedOrders()
		orders.ArchivedAt = nil
		renders := newFakeDefRenderStore()
		renders.rows[orders.ID] = workspace.PipelineDefinitionRender{PipelineID: orders.ID, Path: "pipelines/orders.yaml", BlobSHA: "old"}
		store := newArchiveStore(renders, orders)
		// git mv pipelines/orders.yaml pipelines/sales.yaml
		m, _, imp, notifier := restoreMirror(t, store, map[string]workspace.Pipeline{"pipelines/sales.yaml": orders})

		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		got := store.rows[orders.ID]
		if len(store.moves) != 1 || got.Name != "sales" || got.DltName != "orders_state" || got.ArchivedAt != nil {
			t.Fatalf("row after the move: %+v (moves %d)", got, len(store.moves))
		}
		if len(imp.imported) != 0 || len(store.archived) != 0 {
			t.Fatalf("a move is neither an import (%d) nor an archive (%d)", len(imp.imported), len(store.archived))
		}
		if renders.rows[orders.ID].Path != "pipelines/sales.yaml" {
			t.Errorf("render bookkeeping still at %s", renders.rows[orders.ID].Path)
		}
		if len(notifier.notes) != 1 || !strings.Contains(notifier.notes[0].Body, "pipelines/sales.yaml") {
			t.Errorf("notifications: %+v", notifier.notes)
		}
	})

	t.Run("a copy moves nothing, and imports nothing", func(t *testing.T) {
		orders := archivedOrders()
		orders.ArchivedAt = nil
		renders := newFakeDefRenderStore()
		store := newArchiveStore(renders, orders)
		m, repo, imp, _ := restoreMirror(t, store, map[string]workspace.Pipeline{
			"pipelines/orders.yaml": orders, "pipelines/sales.yaml": orders,
		})
		renders.rows[orders.ID] = workspace.PipelineDefinitionRender{PipelineID: orders.ID, Path: "pipelines/orders.yaml", BlobSHA: repo.shas["pipelines/orders.yaml"]}

		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if len(store.moves) != 0 || len(imp.imported) != 0 || store.rows[orders.ID].Name != "orders" {
			t.Fatalf("moves %d, imports %d, name %s", len(store.moves), len(imp.imported), store.rows[orders.ID].Name)
		}
	})

	t.Run("of two files with one dlt_name, one brings the row back", func(t *testing.T) {
		for _, archived := range []bool{true, false} {
			orders := archivedOrders()
			renders := newFakeDefRenderStore()
			if !archived {
				orders.ArchivedAt = nil
				renders.rows[orders.ID] = workspace.PipelineDefinitionRender{PipelineID: orders.ID, Path: "pipelines/orders.yaml", BlobSHA: "old"}
			}
			store := newArchiveStore(renders, orders)
			m, _, _, _ := restoreMirror(t, store, map[string]workspace.Pipeline{
				"pipelines/eu.yaml": orders, "pipelines/us.yaml": orders,
			})
			if err := m.AdoptCustomer(ctx, "acme"); err != nil {
				t.Fatal(err)
			}
			if n := len(store.moves) + len(store.unarch); n != 1 {
				t.Fatalf("archived=%v: the row was brought back %d times", archived, n)
			}
			if got := store.rows[orders.ID]; got.ArchivedAt != nil || renders.rows[orders.ID].Path != "pipelines/"+got.Name+".yaml" {
				t.Fatalf("archived=%v: row %+v, render %+v", archived, got, renders.rows[orders.ID])
			}
		}
	})

	t.Run("a name a live pipeline has is refused, and nothing is imported", func(t *testing.T) {
		orders := archivedOrders()
		reports := workspace.Pipeline{ID: "5b1c7d2e-1f3a-4c6b-8e9d-0a1b2c3d4e5f", CustomerSlug: "acme", Name: "reports", DisplayName: "Reports", DltName: "reports_state", SourceType: "rest_api"}
		store := newArchiveStore(newFakeDefRenderStore(), orders, reports)
		m, _, imp, notifier := restoreMirror(t, store, map[string]workspace.Pipeline{"pipelines/reports.yaml": orders})
		// The file carries orders' id; without it the stem is reports' own file.
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if store.rows[orders.ID].ArchivedAt == nil || len(imp.imported) != 0 {
			t.Fatalf("orders %+v, imported %d", store.rows[orders.ID], len(imp.imported))
		}
		if len(notifier.notes) != 1 || !strings.Contains(notifier.notes[0].Body, "another pipeline already has the name reports") {
			t.Errorf("notifications: %+v", notifier.notes)
		}
	})

	t.Run("a returning file may not change the source type", func(t *testing.T) {
		orders := archivedOrders()
		changed := orders
		changed.SourceType = "filesystem"
		changed.SourceConfig = []byte(`{"bucket_url":"s3://b/x/","file_glob":"*.csv"}`)
		store := newArchiveStore(newFakeDefRenderStore(), orders)
		m, _, imp, notifier := restoreMirror(t, store, map[string]workspace.Pipeline{"pipelines/orders.yaml": changed})

		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if store.rows[orders.ID].ArchivedAt == nil || len(imp.imported) != 0 {
			t.Fatalf("restored or imported a type change: %+v, %d", store.rows[orders.ID], len(imp.imported))
		}
		if len(notifier.notes) != 1 || !strings.Contains(notifier.notes[0].Body, "source type") {
			t.Errorf("notifications: %+v", notifier.notes)
		}
	})

	t.Run("without an importer (central) nothing comes back", func(t *testing.T) {
		orders := archivedOrders()
		store := newArchiveStore(newFakeDefRenderStore(), orders)
		m, _, _, _ := restoreMirror(t, store, map[string]workspace.Pipeline{"pipelines/orders.yaml": orders})
		m.Importer = nil

		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if store.rows[orders.ID].ArchivedAt == nil {
			t.Fatal("un-archived without the import pass")
		}
	})
}

// adminDirectory marks "admin-1" an administrator and "user-1" a member.
func adminDirectory() *workspace.StaticMemberDirectory {
	return &workspace.StaticMemberDirectory{Members: []workspace.Member{
		{Subject: "admin-1", Admin: true},
		{Subject: "user-1"},
	}}
}

func TestPipelineService_Archive(t *testing.T) {
	ctx := context.Background()
	acme := &mockCustomerReader{
		getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
			return &workspace.Workspace{Slug: "acme"}, nil
		},
	}
	live := func() workspace.Pipeline {
		p := archivedOrders()
		p.ArchivedAt = nil
		return p
	}

	t.Run("delete archives, and the converge drops the files", func(t *testing.T) {
		store := newArchiveStore(nil, live())
		repo := newFakeMirrorRepo(nil)
		mirror := mirrorFor(boxCustomer(), repo, nil)
		mirror.Pipelines = store
		if err := mirror.SyncCustomer(ctx, "acme", nil); err != nil {
			t.Fatal(err)
		}
		if _, ok := repo.files["pipelines/orders.yaml"]; !ok {
			t.Fatal("fixture: no rendered file")
		}
		svc := &workspace.PipelineService{Workspaces: acme, Pipelines: store, Mirror: mirror, Logger: slog.Default()}

		if err := svc.DeletePipeline(ctx, "user-1", importPipelineID, workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
		row := store.rows[importPipelineID]
		if row == nil || row.ArchivedAt == nil {
			t.Fatalf("row after delete: %+v", row)
		}
		if _, ok := repo.files["pipelines/orders.yaml"]; ok {
			t.Error("an archived pipeline's file stays in the repo")
		}
		served, _ := svc.GetEnabledPipelines(ctx, "acme")
		if len(served) != 0 {
			t.Errorf("the worker is served an archived pipeline: %+v", served)
		}
		if _, _, err := svc.GetPipelineByName(ctx, "user-1", "orders"); !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Errorf("by slug: err = %v", err)
		}
		if _, err := svc.TriggerPipeline(ctx, "user-1", importPipelineID); !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Errorf("trigger of an archived pipeline: err = %v", err)
		}
		archived, err := svc.ListArchivedPipelines(ctx, "user-1")
		if err != nil || len(archived) != 1 {
			t.Fatalf("archived list: %+v, %v", archived, err)
		}

		// Delete again: nothing to do.
		if err := svc.DeletePipeline(ctx, "user-1", importPipelineID, workspace.Precondition{}); err != nil {
			t.Fatalf("delete of an archived pipeline: %v", err)
		}
		if len(store.archived) != 1 {
			t.Fatalf("archived %d times", len(store.archived))
		}
	})

	t.Run("a failed commit un-archives the row", func(t *testing.T) {
		store := newArchiveStore(nil, live())
		svc := &workspace.PipelineService{Workspaces: acme, Pipelines: store, Mirror: &hardFailMirror{err: workspace.ErrBoxUnreachable}, Logger: slog.Default()}

		if err := svc.DeletePipeline(ctx, "user-1", importPipelineID, workspace.Precondition{}); !errors.Is(err, workspace.ErrBoxUnreachable) {
			t.Fatalf("err = %v", err)
		}
		if row := store.rows[importPipelineID]; row.ArchivedAt != nil || row.Name != "orders" {
			t.Fatalf("row after the compensation: %+v", row)
		}
	})

	t.Run("the slug is free again, with fresh load state", func(t *testing.T) {
		store := newArchiveStore(nil, live())
		svc := &workspace.PipelineService{Workspaces: acme, Pipelines: store, Logger: slog.Default()}
		if err := svc.DeletePipeline(ctx, "user-1", importPipelineID, workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
		again := &workspace.Pipeline{
			Name: "orders", DisplayName: "Orders", SourceType: "rest_api",
			SourceConfig: []byte(`{"client":{"base_url":"https://example.com"},"resources":[{"name":"users","endpoint":{"path":"users"}}]}`), DatasetName: "raw",
		}
		created, err := svc.CreatePipeline(ctx, "user-1", again)
		if err != nil {
			t.Fatal(err)
		}
		if created.ID == importPipelineID || created.DltName == "orders_state" {
			t.Fatalf("the new orders inherits the archived one: %s/%s", created.ID, created.DltName)
		}
	})

	t.Run("purge is an administrator's, of an archived pipeline only", func(t *testing.T) {
		store := newArchiveStore(nil, live())
		svc := &workspace.PipelineService{Workspaces: acme, Pipelines: store, Logger: slog.Default()}
		if err := svc.PurgePipeline(ctx, "admin-1", importPipelineID, workspace.Precondition{}); !errors.Is(err, workspace.ErrMembersUnavailable) {
			t.Fatalf("no directory: err = %v", err)
		}
		svc.Members = adminDirectory()
		if err := svc.PurgePipeline(ctx, "admin-1", importPipelineID, workspace.Precondition{}); !errors.Is(err, workspace.ErrPipelineNotArchived) {
			t.Fatalf("live pipeline: err = %v", err)
		}
		if err := svc.DeletePipeline(ctx, "user-1", importPipelineID, workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
		for _, who := range []core.UserID{"user-1", "stranger"} {
			if err := svc.PurgePipeline(ctx, who, importPipelineID, workspace.Precondition{}); !errors.Is(err, workspace.ErrPurgeNotAdmin) {
				t.Fatalf("%s: err = %v", who, err)
			}
		}
		if err := svc.PurgePipeline(ctx, "admin-1", importPipelineID, workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
		if len(store.purged) != 1 || store.rows[importPipelineID] != nil {
			t.Fatalf("purged %v, row %+v", store.purged, store.rows[importPipelineID])
		}
	})

	t.Run("the workspace's own pipeline is discarded for good, by anyone", func(t *testing.T) {
		p := live()
		p.UpdatedAt = p.CreatedAt
		store := newArchiveStore(nil, p)
		svc := &workspace.PipelineService{Workspaces: acme, Pipelines: store, Logger: slog.Default()}
		if err := svc.DiscardPipeline(ctx, "user-1", importPipelineID); err != nil {
			t.Fatal(err)
		}
		if len(store.purged) != 1 || store.rows[importPipelineID] != nil {
			t.Fatalf("purged %v, row %+v", store.purged, store.rows[importPipelineID])
		}
		if err := svc.DiscardPipeline(ctx, "user-1", importPipelineID); !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("again: err = %v", err)
		}
	})

	t.Run("an edited one is only archived: it may be the user's by now", func(t *testing.T) {
		p := live()
		p.UpdatedAt = p.CreatedAt.Add(time.Minute)
		store := newArchiveStore(nil, p)
		svc := &workspace.PipelineService{Workspaces: acme, Pipelines: store, Logger: slog.Default()}
		if err := svc.DiscardPipeline(ctx, "user-1", importPipelineID); err != nil {
			t.Fatal(err)
		}
		if len(store.purged) != 0 || store.rows[importPipelineID] == nil || store.rows[importPipelineID].ArchivedAt == nil {
			t.Fatalf("purged %v, row %+v", store.purged, store.rows[importPipelineID])
		}
	})

	t.Run("a run of an archived pipeline still reports by id", func(t *testing.T) {
		store := newArchiveStore(nil, live())
		var recorded []workspace.PipelineRun
		repo := &reportStore{archiveStore: store, created: &recorded}
		svc := &workspace.PipelineService{Workspaces: acme, Pipelines: repo, Logger: slog.Default()}
		if err := svc.DeletePipeline(ctx, "user-1", importPipelineID, workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
		if err := svc.ReportPipelineRun(ctx, "acme", &workspace.PipelineRun{PipelineID: importPipelineID, Status: "success"}); err != nil {
			t.Fatalf("report by id: %v", err)
		}
		if err := svc.ReportPipelineRun(ctx, "acme", &workspace.PipelineRun{Status: "success"}); !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("report by nothing: err = %v", err)
		}
		if len(recorded) != 1 {
			t.Fatalf("recorded %d runs", len(recorded))
		}
	})

	t.Run("a late report of a deleted pipeline never lands on a new one of its name", func(t *testing.T) {
		store := newArchiveStore(nil, live())
		var recorded []workspace.PipelineRun
		repo := &reportStore{archiveStore: store, created: &recorded}
		svc := &workspace.PipelineService{Workspaces: acme, Pipelines: repo, Logger: slog.Default()}
		started := time.Now().Add(-time.Minute) // the run began before the delete
		if err := svc.DeletePipeline(ctx, "user-1", importPipelineID, workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
		again, err := svc.CreatePipeline(ctx, "user-1", &workspace.Pipeline{
			Name: "orders", DisplayName: "Orders", SourceType: "rest_api",
			SourceConfig: []byte(`{"client":{"base_url":"https://example.com"},"resources":[{"name":"users","endpoint":{"path":"users"}}]}`), DatasetName: "raw",
		})
		if err != nil {
			t.Fatal(err)
		}

		store.rows[again.ID].DltName = "orders_fresh" // the fake's ids are no UUIDs

		// By dlt_name: the deleted pipeline's history.
		if err := svc.ReportPipelineRun(ctx, "acme", &workspace.PipelineRun{PipelineDltName: "orders_state", Status: "success", StartedAt: &started}); err != nil {
			t.Fatalf("report by dlt_name: %v", err)
		}
		if len(recorded) != 1 || recorded[0].PipelineID != importPipelineID {
			t.Fatalf("recorded %+v, want the run on the archived pipeline", recorded)
		}
		// The new orders' id with the deleted one's dlt_name (a worker that
		// asked the API for the id by name) is refused.
		if err := svc.ReportPipelineRun(ctx, "acme", &workspace.PipelineRun{PipelineID: again.ID, PipelineDltName: "orders_state", Status: "success"}); !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("id and dlt_name of two pipelines: err = %v", err)
		}
		// A run of the new orders, by its dlt_name or its id, is its own.
		for _, run := range []workspace.PipelineRun{
			{PipelineDltName: "orders_fresh", Status: "success"},
			{PipelineID: again.ID, Status: "success"},
		} {
			if err := svc.ReportPipelineRun(ctx, "acme", &run); err != nil {
				t.Fatalf("report %+v: %v", run, err)
			}
		}
		if len(recorded) != 3 || recorded[1].PipelineID != again.ID || recorded[2].PipelineID != again.ID {
			t.Fatalf("recorded %+v, want two runs on the new orders", recorded)
		}
	})
}

// reportStore records the runs a report creates.
type reportStore struct {
	*archiveStore
	created *[]workspace.PipelineRun
}

func (r *reportStore) CreatePipelineRun(_ context.Context, run *workspace.PipelineRun) error {
	*r.created = append(*r.created, *run)
	return nil
}

// ListRecentRuns: no runs (a save's answer reads them as a Get does).
func (s *archiveStore) ListRecentRuns(context.Context, workspace.PipelineID, int) ([]workspace.PipelineRun, error) {
	return nil, nil
}
