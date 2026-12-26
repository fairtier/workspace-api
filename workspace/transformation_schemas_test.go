package workspace_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// fakeCatalog is an in-memory Lakekeeper: case-insensitive top-level
// namespaces with properties, tables, and the grants of roles on them.
type fakeCatalog struct {
	mu         sync.Mutex
	roles      map[string]string // lower name -> id
	namespaces map[string]*fakeNamespace
	order      []string
	down       bool
	roleCalls  int
	seq        int
	// members: the role has an assignee (dbt runs with its own identity).
	members bool
}

func (c *fakeCatalog) RoleHasMembers(context.Context, string, string, string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.down {
		return false, errCatalogDown
	}
	return c.members, nil
}

type fakeNamespace struct {
	name   string
	id     string
	props  map[string]string
	tables []string
	grants map[string][]string // role id -> relations
}

func newFakeCatalog() *fakeCatalog {
	return &fakeCatalog{roles: map[string]string{}, namespaces: map[string]*fakeNamespace{}}
}

func (c *fakeCatalog) add(name string, props map[string]string, tables ...string) *fakeNamespace {
	c.seq++
	ns := &fakeNamespace{name: name, id: fmt.Sprintf("ns-%s-%d", strings.ToLower(name), c.seq), props: props, tables: tables, grants: map[string][]string{}}
	if ns.props == nil {
		ns.props = map[string]string{}
	}
	c.namespaces[strings.ToLower(name)] = ns
	c.order = append(c.order, strings.ToLower(name))
	return ns
}

var errCatalogDown = errors.New("catalog down")

func (c *fakeCatalog) GetWarehouseID(context.Context, string, string, string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.down {
		return "", errCatalogDown
	}
	return "wh-1", nil
}

func (c *fakeCatalog) EnsureRole(_ context.Context, _, _, name, _ string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.roleCalls++
	if id, ok := c.roles[strings.ToLower(name)]; ok {
		return id, nil
	}
	c.roles[strings.ToLower(name)] = "role-" + name
	return "role-" + name, nil
}

func (c *fakeCatalog) ListNamespaces(context.Context, string, string, string) ([]core.CatalogNamespace, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []core.CatalogNamespace
	for _, k := range c.order {
		ns := c.namespaces[k]
		out = append(out, core.CatalogNamespace{Name: ns.name, ID: ns.id})
	}
	return out, nil
}

func (c *fakeCatalog) GetNamespace(_ context.Context, _, _, _, name string) (*core.CatalogNamespace, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.down {
		return nil, errCatalogDown
	}
	ns, ok := c.namespaces[strings.ToLower(name)]
	if !ok {
		return nil, nil
	}
	props := map[string]string{}
	for k, v := range ns.props {
		props[k] = v
	}
	return &core.CatalogNamespace{Name: ns.name, ID: ns.id, Properties: props}, nil
}

func (c *fakeCatalog) CreateNamespaceWithProperties(_ context.Context, _, _, _, name string, props map[string]string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.namespaces[strings.ToLower(name)]; ok {
		return core.ErrNamespaceExists
	}
	c.add(name, props)
	return nil
}

func (c *fakeCatalog) SetNamespaceProperties(_ context.Context, _, _, _, name string, updates map[string]string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, v := range updates {
		c.namespaces[strings.ToLower(name)].props[k] = v
	}
	return nil
}

func (c *fakeCatalog) ListTabulars(_ context.Context, _, _, _, ns string) ([]string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.namespaces[strings.ToLower(ns)].tables, nil
}

func (c *fakeCatalog) byID(id string) *fakeNamespace {
	for _, ns := range c.namespaces {
		if ns.id == id {
			return ns
		}
	}
	return nil
}

func (c *fakeCatalog) RoleNamespaceGrants(_ context.Context, _, _, nsID, roleID string) ([]string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.byID(nsID).grants[roleID]), nil
}

func (c *fakeCatalog) ChangeRoleNamespaceGrants(_ context.Context, _, _, nsID, roleID string, add, remove []string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	ns := c.byID(nsID)
	have := slices.DeleteFunc(ns.grants[roleID], func(r string) bool { return slices.Contains(remove, r) })
	for _, a := range add {
		if !slices.Contains(have, a) {
			have = append(have, a)
		}
	}
	sort.Strings(have)
	ns.grants[roleID] = have
	return nil
}

func (c *fakeCatalog) grantsOf(name string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.namespaces[name].grants["role-"+workspace.TransformationsRole]
}

var marked = map[string]string{workspace.TransformationNamespaceMark: "transformations"}

type fakePipelineList []workspace.Pipeline

func (f fakePipelineList) ListPipelinesByCustomer(context.Context, string) ([]workspace.Pipeline, error) {
	return f, nil
}

// fakeImports is the namespace record (TransformationNamespaceStore).
type fakeImports struct {
	mu    sync.Mutex
	names []string          // in the order recorded
	ids   map[string]string // name -> namespace id
	// closed: the import is closed for good.
	closed bool
}

func (f *fakeImports) ReserveTransformationNamespace(_ context.Context, _, name, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ids == nil {
		f.ids = map[string]string{}
	}
	if _, ok := f.ids[name]; !ok {
		f.names = append(f.names, name)
	}
	f.ids[name] = id
	return nil
}

func (f *fakeImports) TransformationImportClosed(context.Context, string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed, nil
}

func (f *fakeImports) CloseTransformationImport(context.Context, string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}

func (f *fakeImports) ReservedTransformationNamespaces(context.Context, string) (map[string]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]string{}
	for k, v := range f.ids {
		out[k] = v
	}
	return out, nil
}

// memTransformations is a mockTransformationRepo over a slice.
func memTransformations(ts *[]workspace.Transformation, runs map[workspace.TransformationID][]workspace.TransformationRun) *mockTransformationRepo {
	return &mockTransformationRepo{
		listTransformationsByCustomerFn: func(context.Context, string) ([]workspace.Transformation, error) {
			return slices.Clone(*ts), nil
		},
		getTransformationFn: func(_ context.Context, id workspace.TransformationID) (*workspace.Transformation, error) {
			for _, t := range *ts {
				if t.ID == id {
					c := t
					return &c, nil
				}
			}
			return nil, workspace.ErrTransformationNotFound
		},
		updateTransformationFn: func(_ context.Context, t *workspace.Transformation) error {
			for i := range *ts {
				if (*ts)[i].ID == t.ID {
					(*ts)[i] = *t
				}
			}
			return nil
		},
		listRecentTransformationRunsFn: func(_ context.Context, id workspace.TransformationID, _ int) ([]workspace.TransformationRun, error) {
			return runs[id], nil
		},
	}
}

func catalogWorkspace() *workspace.Workspace {
	return &workspace.Workspace{Slug: "acme", LakekeeperURL: "https://catalog.example.com", LakekeeperWarehouse: "default", OIDCClientID: "admin", OIDCClientSecret: "s"}
}

func newSchemas(cat *fakeCatalog, ts *[]workspace.Transformation, pipelines []workspace.Pipeline, imports *fakeImports, runs map[workspace.TransformationID][]workspace.TransformationRun) *workspace.TransformationSchemas {
	return &workspace.TransformationSchemas{
		Workspaces: &mockCustomerReader{
			getBySlugFn:   func(context.Context, string) (*workspace.Workspace, error) { return catalogWorkspace(), nil },
			getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) { return catalogWorkspace(), nil },
		},
		Catalog:         cat,
		Tokens:          &mockTokenProvider{},
		Transformations: memTransformations(ts, runs),
		Pipelines:       fakePipelineList(pipelines),
		Reserved:        imports,
		Logger:          slog.Default(),
	}
}

func TestNormalizeSchemas(t *testing.T) {
	got, err := workspace.NormalizeSchemas([]string{" Marts ", "staging", "marts", ""})
	if err != nil || !slices.Equal(got, []string{"marts", "staging"}) {
		t.Fatalf("NormalizeSchemas = %v, %v", got, err)
	}
	for _, bad := range []string{"main", "MAIN", "a-b", "1abc", "a.b", strings.Repeat("a", 64), "naïve"} {
		_, err := workspace.NormalizeSchemas([]string{bad})
		var inv *workspace.ErrInvalidTransformation
		if !errors.As(err, &inv) || inv.Field != "schemas" {
			t.Errorf("NormalizeSchemas(%q) error = %v, want ErrInvalidTransformation on schemas", bad, err)
		}
	}
	if got, err := workspace.NormalizeSchemas(nil); err != nil || got != nil {
		t.Errorf("NormalizeSchemas(nil) = %v, %v", got, err)
	}
}

func TestTransformationSchemas_Reconcile(t *testing.T) {
	cat := newFakeCatalog()
	cat.add("nyc_taxi", nil, "trips", "_dlt_loads") // a pipeline's
	cat.add("raw_stripe", nil, "charges")           // listed, but someone else's
	old := cat.add("old_marts", marked, "x")        // was listed, no longer
	old.grants["role-transformations"] = []string{"create", "modify"}
	cat.add("Marts", marked) // listed, exists, marked
	ts := []workspace.Transformation{
		{ID: "t1", Name: "a", Schemas: []string{"marts", "staging"}},
		{ID: "t2", Name: "b", Schemas: []string{"marts", "raw_stripe", "nyc_taxi"}},
	}
	pipelines := []workspace.Pipeline{{Name: "taxi", DisplayName: "taxi", DatasetName: "NYC Taxi"}}
	s := newSchemas(cat, &ts, pipelines, &fakeImports{}, nil)

	res, err := s.Reconcile(context.Background(), "acme")
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !slices.Equal(res.Created, []string{"staging"}) {
		t.Errorf("Created = %v", res.Created)
	}
	if got := cat.namespaces["staging"].props[workspace.TransformationNamespaceMark]; got != "transformations" {
		t.Errorf("staging not marked: %v", cat.namespaces["staging"].props)
	}
	for _, ns := range []string{"marts", "staging"} {
		if !slices.Equal(cat.grantsOf(ns), []string{"create", "modify"}) {
			t.Errorf("grants on %s = %v, want create+modify", ns, cat.grantsOf(ns))
		}
	}
	for _, ns := range []string{"nyc_taxi", "raw_stripe", "old_marts"} {
		if len(cat.grantsOf(ns)) != 0 {
			t.Errorf("grants on %s = %v, want none", ns, cat.grantsOf(ns))
		}
	}
	sort.Strings(res.Withheld)
	if !slices.Equal(res.Withheld, []string{"nyc_taxi", "raw_stripe"}) {
		t.Errorf("Withheld = %v", res.Withheld)
	}
	if !slices.Equal(res.Revoked, []string{"old_marts"}) {
		t.Errorf("Revoked = %v", res.Revoked)
	}

	// A second pass changes nothing.
	res, err = s.Reconcile(context.Background(), "acme")
	if err != nil || len(res.Created)+len(res.Granted)+len(res.Revoked) != 0 {
		t.Errorf("second pass = %+v, %v; want no changes", res, err)
	}

	// A grant of a relation the role shouldn't hold is taken away.
	cat.namespaces["marts"].grants["role-transformations"] = []string{"create", "modify", "ownership"}
	if _, err := s.Reconcile(context.Background(), "acme"); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(cat.grantsOf("marts"), []string{"create", "modify"}) {
		t.Errorf("grants on marts = %v, want create+modify only", cat.grantsOf("marts"))
	}
}

func TestTransformationSchemas_ReconcileWithoutCatalogDoesNothing(t *testing.T) {
	cat := newFakeCatalog()
	ts := []workspace.Transformation{{ID: "t1", Schemas: []string{"marts"}}}
	s := newSchemas(cat, &ts, nil, &fakeImports{}, nil)
	s.Workspaces = &mockCustomerReader{getBySlugFn: func(context.Context, string) (*workspace.Workspace, error) {
		return &workspace.Workspace{Slug: "acme"}, nil
	}}
	if _, err := s.Reconcile(context.Background(), "acme"); err != nil {
		t.Fatal(err)
	}
	if cat.roleCalls != 0 || len(cat.namespaces) != 0 {
		t.Errorf("touched the catalog: %d role calls, %d namespaces", cat.roleCalls, len(cat.namespaces))
	}
}

func runWith(nodes ...map[string]string) workspace.TransformationRun {
	b, _ := json.Marshal(nodes)
	return workspace.TransformationRun{Status: "success", ModelResults: b}
}

func TestTransformationSchemas_ImportEarlierNamespaces(t *testing.T) {
	cat := newFakeCatalog()
	cat.add("nyc_taxi", nil, "trips")                        // pipeline dataset
	cat.add("staging", nil, "stg_trips", "stg_zones")        // dbt's
	cat.add("marts", nil, "fct_trips", "agg_daily__dbt_tmp") // dbt's, with a leftover
	cat.add("scratch", nil, "fct_trips", "my_notes")         // a table no model built
	cat.add("old_dataset", nil, "stg_trips", "_dlt_version") // a deleted pipeline's
	cat.add("empty", nil)                                    // nothing in it
	cat.add("Main", nil, "stg_trips")                        // never a schema
	ts := []workspace.Transformation{
		{ID: "t1", Name: "pulse", Schemas: []string{"extra"}},
		{ID: "t2", Name: "other"},
	}
	runs := map[workspace.TransformationID][]workspace.TransformationRun{
		"t1": {runWith(
			map[string]string{"name": "stg_trips", "resource_type": "model", "status": "success"},
			map[string]string{"name": "stg_zones", "resource_type": "seed", "status": "success"},
			map[string]string{"name": "fct_trips", "resource_type": "model", "status": "success"},
			map[string]string{"name": "agg_daily", "resource_type": "model", "status": "success"},
			map[string]string{"name": "my_notes", "resource_type": "test", "status": "success"},
		)},
		"t2": {runWith(map[string]string{"name": "my_notes", "resource_type": "model", "status": "error"})},
	}
	imports := &fakeImports{}
	s := newSchemas(cat, &ts, []workspace.Pipeline{{Name: "taxi", DisplayName: "taxi", DatasetName: "nyc_taxi"}}, imports, runs)

	res, err := s.Reconcile(context.Background(), "acme")
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(res.Imported)
	if !slices.Equal(res.Imported, []string{"marts", "staging"}) {
		t.Errorf("Imported = %v, want marts and staging", res.Imported)
	}
	if got := slices.Sorted(slices.Values(imports.names)); !slices.Equal(got, []string{"extra", "marts", "staging"}) {
		t.Errorf("recorded = %v, want extra (created), marts and staging (imported)", got)
	}
	if !slices.Equal(ts[0].Schemas, []string{"extra", "staging", "marts"}) {
		t.Errorf("t1 schemas = %v", ts[0].Schemas)
	}
	if len(ts[1].Schemas) != 0 {
		t.Errorf("t2 schemas = %v, want none", ts[1].Schemas)
	}
	for _, ns := range []string{"marts", "staging"} {
		if cat.namespaces[ns].props[workspace.TransformationNamespaceMark] != "transformations" {
			t.Errorf("%s not marked", ns)
		}
		if !slices.Equal(cat.grantsOf(ns), []string{"create", "modify"}) {
			t.Errorf("grants on %s = %v", ns, cat.grantsOf(ns))
		}
	}
	for _, ns := range []string{"nyc_taxi", "scratch", "old_dataset", "empty", "main"} {
		if len(cat.namespaces[ns].props) != 0 || len(cat.grantsOf(ns)) != 0 {
			t.Errorf("%s was touched: %v %v", ns, cat.namespaces[ns].props, cat.grantsOf(ns))
		}
	}

	// Every pass: a namespace dbt made later (with the worker's client) is
	// taken over too, but one taken off the list stays off.
	cat.add("later", nil, "stg_trips")
	ts[0].Schemas = []string{"extra", "staging"}
	res, err = s.Reconcile(context.Background(), "acme")
	if err != nil || !slices.Equal(res.Imported, []string{"later"}) {
		t.Errorf("second pass imported %v (%v), want only later", res.Imported, err)
	}
	if slices.Contains(ts[0].Schemas, "marts") {
		t.Errorf("marts came back: %v", ts[0].Schemas)
	}
}

func TestTransformationSchemas_ImportWaitsForTransformations(t *testing.T) {
	cat := newFakeCatalog()
	cat.add("marts", nil, "fct")
	var ts []workspace.Transformation
	imports := &fakeImports{}
	s := newSchemas(cat, &ts, nil, imports, nil)
	if _, err := s.Reconcile(context.Background(), "acme"); err != nil {
		t.Fatal(err)
	}
	if len(imports.names) != 0 || cat.namespaces["marts"].props[workspace.TransformationNamespaceMark] != "" {
		t.Error("imported with no transformations to give namespaces to")
	}
}

func TestTransformationService_SchemasOnSave(t *testing.T) {
	newSvc := func(cat *fakeCatalog, ts *[]workspace.Transformation, pipelines []workspace.Pipeline) (*workspace.TransformationService, *[]*workspace.Transformation) {
		var saved []*workspace.Transformation
		repo := memTransformations(ts, nil)
		repo.createTransformationFn = func(_ context.Context, t *workspace.Transformation) error {
			saved = append(saved, t)
			return nil
		}
		repo.updateTransformationFn = func(_ context.Context, t *workspace.Transformation) error {
			saved = append(saved, t)
			return nil
		}
		schemas := newSchemas(cat, ts, pipelines, &fakeImports{}, nil)
		return &workspace.TransformationService{
			Workspaces:      schemas.Workspaces,
			Transformations: repo,
			Pipelines:       &mockPipelineReader{pipelines: pipelines},
			Schemas:         schemas,
			Logger:          slog.Default(),
		}, &saved
	}
	ctx := context.Background()

	t.Run("refuses a pipeline's dataset", func(t *testing.T) {
		svc, _ := newSvc(newFakeCatalog(), &[]workspace.Transformation{}, []workspace.Pipeline{{Name: "stripe", DisplayName: "Stripe", DatasetName: "Raw-Stripe"}})
		_, err := svc.CreateTransformation(ctx, "u", &workspace.Transformation{Name: "x", Schemas: []string{"raw_stripe"}})
		var inv *workspace.ErrInvalidTransformation
		if !errors.As(err, &inv) || !strings.Contains(inv.Msg, `pipeline "Stripe"`) {
			t.Fatalf("error = %v, want a refusal naming the pipeline", err)
		}
	})

	t.Run("refuses a namespace made by something else", func(t *testing.T) {
		cat := newFakeCatalog()
		cat.add("Reports", nil, "t")
		svc, _ := newSvc(cat, &[]workspace.Transformation{}, nil)
		_, err := svc.CreateTransformation(ctx, "u", &workspace.Transformation{Name: "x", Schemas: []string{"reports"}})
		var inv *workspace.ErrInvalidTransformation
		if !errors.As(err, &inv) || !strings.Contains(inv.Msg, "already exists") {
			t.Fatalf("error = %v, want the exists refusal", err)
		}
	})

	t.Run("accepts a new name and a marked namespace", func(t *testing.T) {
		cat := newFakeCatalog()
		cat.add("marts", marked)
		svc, saved := newSvc(cat, &[]workspace.Transformation{}, nil)
		_, err := svc.CreateTransformation(ctx, "u", &workspace.Transformation{Name: "x", Schemas: []string{"Marts", "fresh"}})
		if err != nil {
			t.Fatal(err)
		}
		if got := (*saved)[0].Schemas; !slices.Equal(got, []string{"marts", "fresh"}) {
			t.Errorf("saved schemas = %v", got)
		}
	})

	t.Run("fails when the catalog can't be read", func(t *testing.T) {
		cat := newFakeCatalog()
		cat.down = true
		svc, _ := newSvc(cat, &[]workspace.Transformation{}, nil)
		_, err := svc.CreateTransformation(ctx, "u", &workspace.Transformation{Name: "x", Schemas: []string{"fresh"}})
		if !errors.Is(err, workspace.ErrCatalogUnavailable) {
			t.Fatalf("error = %v, want ErrCatalogUnavailable", err)
		}
	})

	t.Run("update keeps schemas it isn't sent and checks only new ones", func(t *testing.T) {
		cat := newFakeCatalog()
		cat.add("legacy", nil) // unmarked, but already listed: not looked at again
		cat.down = false
		ts := []workspace.Transformation{{ID: "t1", CustomerSlug: "acme", Name: "x", Schemas: []string{"legacy"}}}
		svc, saved := newSvc(cat, &ts, []workspace.Pipeline{{Name: "p", DisplayName: "p", DatasetName: "legacy"}})
		if _, err := svc.UpdateTransformation(ctx, "u", &workspace.Transformation{ID: "t1", DisplayName: "y", KeepSchemas: true}); err != nil {
			t.Fatal(err)
		}
		if got := (*saved)[0].Schemas; !slices.Equal(got, []string{"legacy"}) {
			t.Errorf("schemas = %v, want kept", got)
		}
		if _, err := svc.UpdateTransformation(ctx, "u", &workspace.Transformation{ID: "t1", DisplayName: "y"}); err != nil {
			t.Fatal(err)
		}
		if got := (*saved)[1].Schemas; len(got) != 0 {
			t.Errorf("schemas = %v, want cleared", got)
		}
	})
}

func TestPipelineService_RefusesTransformationSchema(t *testing.T) {
	ts := []workspace.Transformation{{ID: "t1", Name: "pulse", DisplayName: "Pulse", Schemas: []string{"marts"}}}
	svc := &workspace.PipelineService{
		Workspaces:      acmeCustomerReader(),
		Pipelines:       &mockPipelineRepo{},
		Transformations: memTransformations(&ts, nil),
		Logger:          slog.Default(),
	}
	_, err := svc.CreatePipeline(context.Background(), "u", &workspace.Pipeline{
		Name: "p", DisplayName: "p", SourceType: "sql_database", DatasetName: " Marts ",
		SourceCredentials: json.RawMessage(`{"connection_string":"postgres://u:p@localhost/db"}`),
	})
	var inv *workspace.ErrInvalidSourceConfig
	if !errors.As(err, &inv) || inv.Field != "dataset_name" || !strings.Contains(inv.Msg, `transformation "Pulse"`) {
		t.Fatalf("error = %v, want a dataset_name refusal naming the transformation", err)
	}
}

// A namespace made for transformations stays theirs after every
// transformation dropped it: dbt still owns the tables in it.
func TestPipelineService_RefusesNamespaceMadeForTransformations(t *testing.T) {
	cat := &fakeCatalog{roles: map[string]string{}, namespaces: map[string]*fakeNamespace{}}
	cat.namespaces["sales"] = &fakeNamespace{name: "sales", id: "ns-sales", props: map[string]string{workspace.TransformationNamespaceMark: "transformations"}, grants: map[string][]string{}}
	cat.namespaces["raw"] = &fakeNamespace{name: "raw", id: "ns-raw", props: map[string]string{}, grants: map[string][]string{}}
	cat.order = []string{"sales", "raw"}
	var ts []workspace.Transformation
	schemas := newSchemas(cat, &ts, nil, &fakeImports{}, nil)
	passes := make(chan struct{}, 4)
	workspace.SetAfterSave(schemas, func() { passes <- struct{}{} })
	svc := &workspace.PipelineService{
		Workspaces:      acmeCustomerReader(),
		Pipelines:       &mockPipelineRepo{createPipelineFn: func(context.Context, *workspace.Pipeline) error { return nil }},
		Transformations: memTransformations(&ts, nil),
		Schemas:         schemas,
		Logger:          slog.Default(),
	}
	create := func(dataset string) error {
		_, err := svc.CreatePipeline(context.Background(), "u", &workspace.Pipeline{
			Name: "p", DisplayName: "p", SourceType: "sql_database", DatasetName: dataset,
			SourceCredentials: json.RawMessage(`{"connection_string":"postgres://u:p@localhost/db"}`),
		})
		return err
	}
	var inv *workspace.ErrInvalidSourceConfig
	if err := create("Sales"); !errors.As(err, &inv) || inv.Field != "dataset_name" || !strings.Contains(inv.Msg, "made for transformations") {
		t.Fatalf("marked namespace: error = %v, want a dataset_name refusal", err)
	}
	if err := create("raw"); err != nil {
		t.Fatalf("unmarked namespace: %v", err)
	}
	<-passes // a saved pipeline starts a reconcile pass
	cat.mu.Lock()
	cat.down = true
	cat.mu.Unlock()
	if err := create("other"); !errors.Is(err, workspace.ErrCatalogUnavailable) {
		t.Fatalf("catalog down: error = %v, want ErrCatalogUnavailable", err)
	}
}

// dbt holds modify on its schemas, so it can remove the catalog's mark. The
// record in the database still says the namespace was made for
// transformations: the mark is put back, and pipelines stay out after the
// schema is taken off the list.
func TestTransformationSchemas_MarkRemovedByDbt(t *testing.T) {
	cat := newFakeCatalog()
	ts := []workspace.Transformation{{ID: "t1", Name: "a", Schemas: []string{"sales"}}}
	imports := &fakeImports{}
	s := newSchemas(cat, &ts, nil, imports, nil)
	ctx := context.Background()
	if _, err := s.Reconcile(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(imports.names, []string{"sales"}) {
		t.Fatalf("recorded = %v, want sales", imports.names)
	}

	delete(cat.namespaces["sales"].props, workspace.TransformationNamespaceMark)
	res, err := s.Reconcile(ctx, "acme")
	if err != nil || len(res.Withheld) != 0 {
		t.Fatalf("pass = %+v, %v; want nothing withheld", res, err)
	}
	if cat.namespaces["sales"].props[workspace.TransformationNamespaceMark] != "transformations" {
		t.Error("mark not put back")
	}
	if !slices.Equal(cat.grantsOf("sales"), []string{"create", "modify"}) {
		t.Errorf("grants = %v", cat.grantsOf("sales"))
	}

	ts[0].Schemas = nil
	delete(cat.namespaces["sales"].props, workspace.TransformationNamespaceMark)
	if _, err := s.Reconcile(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	msg, err := s.DatasetReserved(ctx, "acme", "Sales")
	if err != nil || !strings.Contains(msg, "made for transformations") {
		t.Errorf("DatasetReserved = %q, %v; want a refusal", msg, err)
	}
	cat.mu.Lock()
	cat.down = true
	cat.mu.Unlock()
	if msg, err := s.DatasetReserved(ctx, "acme", "sales"); err != nil || msg == "" {
		t.Errorf("catalog down: DatasetReserved = %q, %v; the record alone decides", msg, err)
	}
}

// With dbt on an identity of its own (the role has a member), the import
// stops: a project could build models named like the tables of someone
// else's namespace to have it handed over.
func TestTransformationSchemas_NoImportOnceDbtHasItsOwnIdentity(t *testing.T) {
	cat := newFakeCatalog()
	cat.members = true
	cat.add("finance", nil, "budget") // a person's
	ts := []workspace.Transformation{{ID: "t1", Name: "a", Schemas: []string{"marts"}}}
	runs := map[workspace.TransformationID][]workspace.TransformationRun{
		"t1": {runWith(map[string]string{"name": "budget", "resource_type": "model", "status": "success"})},
	}
	imports := &fakeImports{}
	s := newSchemas(cat, &ts, nil, imports, runs)
	res, err := s.Reconcile(context.Background(), "acme")
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Imported) != 0 || len(cat.namespaces["finance"].props) != 0 || slices.Contains(imports.names, "finance") {
		t.Errorf("finance taken over: imported %v, props %v, recorded %v", res.Imported, cat.namespaces["finance"].props, imports.names)
	}
	if len(cat.grantsOf("finance")) != 0 {
		t.Errorf("grants on finance = %v", cat.grantsOf("finance"))
	}
	if !imports.closed {
		t.Error("import not closed for good")
	}

	// It stays closed when the role loses its member (a failed job, a
	// catalog restored from a backup).
	cat.mu.Lock()
	cat.members = false
	cat.mu.Unlock()
	if res, err := s.Reconcile(context.Background(), "acme"); err != nil || len(res.Imported) != 0 {
		t.Errorf("after the member went: imported %v, %v", res.Imported, err)
	}
}

// A recorded name whose namespace was deleted and made again by someone else
// isn't handed to dbt; one the pass makes again itself is.
func TestTransformationSchemas_RecordedNameMadeAgain(t *testing.T) {
	cat := newFakeCatalog()
	ts := []workspace.Transformation{{ID: "t1", Name: "a", Schemas: []string{"sales"}}}
	imports := &fakeImports{}
	s := newSchemas(cat, &ts, nil, imports, nil)
	ctx := context.Background()
	if _, err := s.Reconcile(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	first := imports.ids["sales"]

	// dbt drops it; the pass makes it again and records the new id.
	cat.mu.Lock()
	delete(cat.namespaces, "sales")
	cat.order = slices.DeleteFunc(cat.order, func(n string) bool { return n == "sales" })
	cat.mu.Unlock()
	if _, err := s.Reconcile(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	if imports.ids["sales"] == first || imports.ids["sales"] != cat.namespaces["sales"].id {
		t.Fatalf("id after making it again = %q (first %q, now %q)", imports.ids["sales"], first, cat.namespaces["sales"].id)
	}

	// Someone else deletes it and makes it again, unmarked: withheld.
	cat.mu.Lock()
	delete(cat.namespaces, "sales")
	cat.order = slices.DeleteFunc(cat.order, func(n string) bool { return n == "sales" })
	cat.mu.Unlock()
	cat.add("sales", nil, "their_table")
	res, err := s.Reconcile(ctx, "acme")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(res.Withheld, []string{"sales"}) || len(cat.grantsOf("sales")) != 0 || len(cat.namespaces["sales"].props) != 0 {
		t.Errorf("newcomer: withheld %v, grants %v, props %v; want withheld, untouched", res.Withheld, cat.grantsOf("sales"), cat.namespaces["sales"].props)
	}
}

// scopeMirror is a converge that records which audit event each sync runs
// under.
type scopeMirror struct{ scopes []string }

func (m *scopeMirror) SyncCustomer(ctx context.Context, _ string, _ *workspace.CommitAuthor) error {
	m.scopes = append(m.scopes, workspace.AuditScopeFromContext(ctx).ID())
	return nil
}

// The import's converge runs under each transformation's import_schemas
// event, so the commit of its file is listed on that event.
func TestTransformationSchemas_ImportConvergesUnderItsEvent(t *testing.T) {
	cat := newFakeCatalog()
	cat.add("staging", nil, "stg_trips")
	cat.add("marts", nil, "fct_trips")
	ts := []workspace.Transformation{{ID: "t1", Name: "pulse"}, {ID: "t2", Name: "other"}}
	runs := map[workspace.TransformationID][]workspace.TransformationRun{
		"t1": {runWith(map[string]string{"name": "stg_trips", "resource_type": "model", "status": "success"})},
		"t2": {runWith(map[string]string{"name": "fct_trips", "resource_type": "model", "status": "success"})},
	}
	s := newSchemas(cat, &ts, nil, &fakeImports{}, runs)
	mirror := &scopeMirror{}
	s.Mirror = mirror
	log := &workspace.MemoryAuditLog{}
	a := &workspace.Auditor{Log: log}
	ctx := workspace.ContextWithAuditSlug(a.SystemScope(context.Background(), "transformation-schemas", "converge.schemas"), "acme")

	if _, err := s.Reconcile(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	byID := map[string]workspace.AuditEvent{}
	for _, ev := range log.Events() {
		if ev.Action == "transformation.import_schemas" {
			byID[ev.ID] = ev
		}
	}
	if len(byID) != 2 || len(mirror.scopes) != 2 {
		t.Fatalf("%d import events, %d syncs; want one each per transformation", len(byID), len(mirror.scopes))
	}
	seen := map[string]bool{}
	for _, id := range mirror.scopes {
		ev, ok := byID[id]
		if !ok {
			t.Fatalf("a sync ran under %q, not an import_schemas event", id)
		}
		if ev.Outcome != workspace.AuditOK {
			t.Errorf("%s: outcome %s", ev.ResourceName, ev.Outcome)
		}
		seen[ev.ResourceName] = true
	}
	if !seen["pulse"] || !seen["other"] {
		t.Errorf("syncs ran under %v, want pulse's and other's events", seen)
	}
}
