package workspace

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/fairtier/workspace-api/core"
)

// What dbt may write in the catalog.
//
// dbt runs customer code: models from a repository anyone with the Console may
// edit, and packages from the internet. Its catalog identity therefore gets no
// right to create namespaces, and may read every table (describe and select on
// the warehouse, granted on the machine). It writes only to the namespaces
// listed in its transformations' schemas: for each of them the workspace
// creates the namespace as the catalog's administrator and gives the Lakekeeper
// role TransformationsRole create and modify on it. The role's members are kept
// on the machine (the run account of the dbt run pods), not here.
//
// A name can't be in two hands at once:
//   - a transformation may not list a pipeline's dataset, nor a namespace that
//     exists and wasn't made for transformations (TransformationNamespaceMark);
//   - a pipeline may not use a name a transformation lists as its dataset.
//
// Saves check that up front for a readable error; the reconcile pass checks it
// again and grants nothing that breaks it, whatever got into the database
// (a repo edit, two saves at once).

// TransformationsRole is the Lakekeeper role that holds dbt's write grants.
const TransformationsRole = "transformations"

// TransformationNamespaceMark is the namespace property the workspace sets on
// a namespace it made (or took over) for transformations. A namespace that
// exists without it was made by something else (a pipeline, a person, a
// service account) and is never handed to dbt. Only the administrator and
// whoever may already modify the namespace can set it.
const (
	TransformationNamespaceMark      = "fairtier.written-by"
	transformationNamespaceMarkValue = "transformations"
)

const (
	schemasField  = "schemas"
	maxSchemas    = 50
	maxSchemaName = 63
)

var schemaNamePattern = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// ErrInvalidTransformation refuses a transformation setting, naming the field.
type ErrInvalidTransformation struct {
	Field string
	Msg   string
}

func (e *ErrInvalidTransformation) Error() string { return e.Msg }

// ErrCatalogUnavailable means a save that adds schemas could not check them
// against the catalog.
var ErrCatalogUnavailable = errors.New("the catalog could not be reached to check the transformation's schemas; try again in a moment")

// NormalizeSchemas trims, lower-cases and de-duplicates schema names and checks
// them. Lakekeeper compares namespace names without case, so "Marts" and
// "marts" are one namespace and are stored as the second.
func NormalizeSchemas(in []string) ([]string, error) {
	out := make([]string, 0, len(in))
	for _, raw := range in {
		name := strings.ToLower(strings.TrimSpace(raw))
		if name == "" {
			continue
		}
		if len(name) > maxSchemaName || !schemaNamePattern.MatchString(name) {
			return nil, &ErrInvalidTransformation{Field: schemasField, Msg: fmt.Sprintf(
				"%q is not a schema name: use lower-case letters, digits and underscores, not starting with a digit, at most %d characters", raw, maxSchemaName)}
		}
		if name == "main" {
			return nil, &ErrInvalidTransformation{Field: schemasField, Msg: `"main" can't be a transformation's schema: DuckDB reads it as the catalog's default schema, and a model built there fails. Give the models a schema of their own, for example +schema: marts in dbt_project.yml`}
		}
		if !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	if len(out) > maxSchemas {
		return nil, &ErrInvalidTransformation{Field: schemasField, Msg: fmt.Sprintf("a transformation may list at most %d schemas", maxSchemas)}
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// pipelineNamespaces maps each namespace a pipeline writes to (its dataset as
// dlt names the folder) to that pipeline's name.
func pipelineNamespaces(pipelines []Pipeline) map[string]string {
	out := make(map[string]string, len(pipelines))
	for _, p := range pipelines {
		if p.DatasetName == "" {
			continue
		}
		if _, ok := out[dltDatasetFolder(p.DatasetName)]; !ok {
			out[dltDatasetFolder(p.DatasetName)] = p.Name
		}
	}
	return out
}

// transformationSchemaOwners maps each listed schema to the name of a
// transformation that lists it, leaving out the transformation skip.
func transformationSchemaOwners(transformations []Transformation, skip TransformationID) map[string]string {
	out := make(map[string]string)
	for _, t := range transformations {
		if t.ID == skip {
			continue
		}
		for _, s := range t.Schemas {
			if _, ok := out[s]; !ok {
				out[s] = t.Name
			}
		}
	}
	return out
}

// schemaPipelineConflict returns why a transformation can't list one of
// schemas, or "" when no pipeline uses any of them.
func schemaPipelineConflict(schemas []string, pipelines []Pipeline) string {
	used := pipelineNamespaces(pipelines)
	for _, s := range schemas {
		if name, ok := used[s]; ok {
			return fmt.Sprintf("the schema %q is where pipeline %q loads its data (its dataset). A transformation may write only to schemas of its own; choose another name", s, name)
		}
	}
	return ""
}

// datasetTransformationConflict returns why a pipeline can't use dataset, or
// "" when no transformation lists the namespace it would write to.
func datasetTransformationConflict(dataset string, transformations []Transformation) string {
	if dataset == "" {
		return ""
	}
	ns := dltDatasetFolder(dataset)
	if name, ok := transformationSchemaOwners(transformations, "")[ns]; ok {
		return fmt.Sprintf("the dataset name %q is a schema that transformation %q writes to (its Schemas setting). Choose another dataset name, or remove %q from that transformation first", dataset, name, ns)
	}
	return ""
}

// addedSchemas returns the names in next that aren't in prev.
func addedSchemas(next, prev []string) []string {
	var out []string
	for _, s := range next {
		if !slices.Contains(prev, s) {
			out = append(out, s)
		}
	}
	return out
}

// TransformationCatalog is the part of the Lakekeeper API the schema grants
// need. Every call runs as the catalog's administrator.
type TransformationCatalog interface {
	GetWarehouseID(ctx context.Context, lakekeeperURL, token, warehouseName string) (string, error)
	// EnsureRole returns the id of the project role with this name, creating
	// it when there is none.
	EnsureRole(ctx context.Context, lakekeeperURL, token, name, description string) (string, error)
	// ListNamespaces returns the warehouse's top-level namespaces with their
	// ids (properties are not filled).
	ListNamespaces(ctx context.Context, lakekeeperURL, token, warehouseID string) ([]core.CatalogNamespace, error)
	// GetNamespace returns a top-level namespace with its properties, or nil
	// when there is none.
	GetNamespace(ctx context.Context, lakekeeperURL, token, warehouseID, name string) (*core.CatalogNamespace, error)
	// CreateNamespaceWithProperties creates a top-level namespace.
	// core.ErrNamespaceExists when one of that name (any case) exists.
	CreateNamespaceWithProperties(ctx context.Context, lakekeeperURL, token, warehouseID, name string, properties map[string]string) error
	SetNamespaceProperties(ctx context.Context, lakekeeperURL, token, warehouseID, name string, updates map[string]string) error
	// ListTabulars returns the names of the tables and views in a namespace.
	ListTabulars(ctx context.Context, lakekeeperURL, token, warehouseID, namespace string) ([]string, error)
	// RoleNamespaceGrants returns the relations the role holds on a namespace.
	RoleNamespaceGrants(ctx context.Context, lakekeeperURL, token, namespaceID, roleID string) ([]string, error)
	// ChangeRoleNamespaceGrants adds and removes relations of the role on a
	// namespace.
	ChangeRoleNamespaceGrants(ctx context.Context, lakekeeperURL, token, namespaceID, roleID string, add, remove []string) error
}

// TransformationSchemaImportStore remembers, per workspace, that the one-off
// import of earlier dbt namespaces has run.
type TransformationSchemaImportStore interface {
	TransformationSchemaImportDone(ctx context.Context, customerSlug string) (bool, error)
	MarkTransformationSchemaImportDone(ctx context.Context, customerSlug string) error
}

// PipelineLister lists a workspace's pipelines.
type PipelineLister interface {
	ListPipelinesByCustomer(ctx context.Context, customerSlug string) ([]Pipeline, error)
}

// TransformationLister lists a workspace's transformations.
type TransformationLister interface {
	ListTransformationsByCustomer(ctx context.Context, customerSlug string) ([]Transformation, error)
}

// TransformationSchemas keeps the catalog in step with the transformations'
// schemas: the namespaces exist, and role TransformationsRole holds create and
// modify on exactly those.
type TransformationSchemas struct {
	Workspaces      Resolver
	Catalog         TransformationCatalog
	Tokens          TokenProvider
	Transformations TransformationRepository
	Pipelines       PipelineLister
	Imports         TransformationSchemaImportStore
	// Mirror writes schemas taken over by the one-off import to the repo.
	// Optional.
	Mirror TransformationMirrorer
	Logger *slog.Logger

	mu sync.Mutex
	// afterSave, in tests, is called when a background pass ends.
	afterSave func()
}

// catalogSession is one administrator session against a workspace's catalog.
type catalogSession struct {
	url, token, warehouseID string
}

// session logs in. ok is false when this workspace has no catalog to manage
// (no URL or no administrator credentials): there is nothing to grant then.
func (s *TransformationSchemas) session(ctx context.Context, ws *Workspace) (*catalogSession, bool, error) {
	if ws.LakekeeperURL == "" || ws.OIDCClientID == "" || ws.OIDCClientSecret == "" {
		return nil, false, nil
	}
	token, err := s.Tokens.GetClientToken(ctx, ws.CasdoorIssuer, ws.OIDCClientID, ws.OIDCClientSecret)
	if err != nil {
		return nil, true, fmt.Errorf("get catalog token: %w", err)
	}
	url := ws.LakekeeperServiceURL()
	warehouse := ws.LakekeeperWarehouse
	if warehouse == "" {
		warehouse = "default"
	}
	id, err := s.Catalog.GetWarehouseID(ctx, url, token, warehouse)
	if err != nil {
		return nil, true, fmt.Errorf("get warehouse %q: %w", warehouse, err)
	}
	return &catalogSession{url: url, token: token, warehouseID: id}, true, nil
}

// CheckAdded refuses schemas that exist in the catalog and weren't made for
// transformations. Only names that are new to the transformation are looked
// up. Nil receiver: no catalog to check.
func (s *TransformationSchemas) CheckAdded(ctx context.Context, ws *Workspace, added []string) error {
	if s == nil || len(added) == 0 {
		return nil
	}
	sess, ok, err := s.session(ctx, ws)
	if !ok {
		return nil
	}
	if err != nil {
		s.Logger.WarnContext(ctx, "transformation schemas: check against the catalog", "err", err)
		return ErrCatalogUnavailable
	}
	for _, name := range added {
		ns, err := s.Catalog.GetNamespace(ctx, sess.url, sess.token, sess.warehouseID, name)
		if err != nil {
			s.Logger.WarnContext(ctx, "transformation schemas: read namespace", "namespace", name, "err", err)
			return ErrCatalogUnavailable
		}
		if ns != nil && !markedForTransformations(ns) {
			return &ErrInvalidTransformation{Field: schemasField, Msg: fmt.Sprintf(
				"the schema %q already exists in the catalog and wasn't made for transformations (a pipeline, a person or a service account made it). A transformation may only write to a schema it gets new; choose another name", name)}
		}
	}
	return nil
}

// DatasetReserved returns why a pipeline can't load into dataset because its
// namespace was made for transformations, or "". Such a namespace stays
// reserved after every transformation dropped it: the tables dbt made there
// are still its own (Lakekeeper ownership), so a pipeline loading into them
// would hand dbt the pipeline's data. Without a catalog configured it says
// nothing; when the catalog can't be read it returns ErrCatalogUnavailable.
func (s *TransformationSchemas) DatasetReserved(ctx context.Context, slug, dataset string) (string, error) {
	if s == nil {
		return "", nil
	}
	ws, err := s.Workspaces.GetWorkspace(ctx, slug)
	if err != nil {
		return "", fmt.Errorf("get workspace: %w", err)
	}
	sess, ok, err := s.session(ctx, ws)
	if !ok {
		return "", nil
	}
	if err != nil {
		s.Logger.WarnContext(ctx, "transformation schemas: check a dataset against the catalog", "err", err)
		return "", ErrCatalogUnavailable
	}
	name := dltDatasetFolder(dataset)
	ns, err := s.Catalog.GetNamespace(ctx, sess.url, sess.token, sess.warehouseID, name)
	if err != nil {
		s.Logger.WarnContext(ctx, "transformation schemas: read namespace", "namespace", name, "err", err)
		return "", ErrCatalogUnavailable
	}
	if ns != nil && markedForTransformations(ns) {
		return fmt.Sprintf("the schema %q was made for transformations, so a pipeline can't load into it; choose another dataset name", name), nil
	}
	return "", nil
}

func markedForTransformations(ns *core.CatalogNamespace) bool {
	return ns.Properties[TransformationNamespaceMark] == transformationNamespaceMarkValue
}

// ReconcileResult says what one pass did.
type ReconcileResult struct {
	Created  []string // namespaces made
	Granted  []string // namespaces the role got grants on
	Revoked  []string // namespaces the role lost grants on
	Withheld []string // listed, but not granted (with the reason logged)
	Imported []string // namespaces the one-off import took over
}

// Reconcile brings one workspace's catalog in step. Safe to call at any time
// and from several places: passes run one at a time.
func (s *TransformationSchemas) Reconcile(ctx context.Context, slug string) (*ReconcileResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	ws, err := s.Workspaces.GetWorkspace(ctx, slug)
	if err != nil {
		return nil, fmt.Errorf("get workspace: %w", err)
	}
	sess, ok, err := s.session(ctx, ws)
	if !ok {
		return &ReconcileResult{}, nil
	}
	if err != nil {
		return nil, err
	}
	roleID, err := s.Catalog.EnsureRole(ctx, sess.url, sess.token, TransformationsRole,
		"Writes of dbt transformations: create and modify on the schemas they list. Managed by workspace-api; members are managed on the machine.")
	if err != nil {
		return nil, fmt.Errorf("ensure role %q: %w", TransformationsRole, err)
	}

	res := &ReconcileResult{}
	if err := s.importOnce(ctx, slug, sess, res); err != nil {
		// The grants below still run; the import is tried again next pass.
		s.Logger.WarnContext(ctx, "transformation schemas: import of earlier dbt namespaces", "err", err)
	}
	if err := s.converge(ctx, slug, sess, roleID, res); err != nil {
		return res, err
	}
	if len(res.Created)+len(res.Granted)+len(res.Revoked)+len(res.Imported) > 0 {
		s.Logger.InfoContext(ctx, "transformation schemas reconciled", "customer", slug,
			"created", res.Created, "granted", res.Granted, "revoked", res.Revoked, "imported", res.Imported)
	}
	return res, nil
}

// converge grants what the transformations list and revokes the rest.
func (s *TransformationSchemas) converge(ctx context.Context, slug string, sess *catalogSession, roleID string, res *ReconcileResult) error {
	transformations, err := s.Transformations.ListTransformationsByCustomer(ctx, slug)
	if err != nil {
		return fmt.Errorf("list transformations: %w", err)
	}
	pipelines, err := s.Pipelines.ListPipelinesByCustomer(ctx, slug)
	if err != nil {
		return fmt.Errorf("list pipelines: %w", err)
	}
	namespaces, err := s.Catalog.ListNamespaces(ctx, sess.url, sess.token, sess.warehouseID)
	if err != nil {
		return fmt.Errorf("list namespaces: %w", err)
	}
	existing := make(map[string]bool, len(namespaces))
	for _, ns := range namespaces {
		existing[strings.ToLower(ns.Name)] = true
	}

	pipelineNS := pipelineNamespaces(pipelines)
	granted := make(map[string]bool)
	for _, name := range sortedKeys(transformationSchemaOwners(transformations, "")) {
		if p, ok := pipelineNS[name]; ok {
			s.withhold(ctx, res, name, fmt.Sprintf("pipeline %q loads into it", p))
			continue
		}
		ok, err := s.grantOne(ctx, sess, roleID, name, existing[name], res)
		if err != nil {
			return err
		}
		granted[name] = ok
	}
	return s.revokeUnlisted(ctx, sess, roleID, namespaces, granted, res)
}

// grantOne makes one listed schema exist and gives the role exactly create
// and modify on it, unless it exists without the mark. It reports whether the
// schema holds the grants.
func (s *TransformationSchemas) grantOne(ctx context.Context, sess *catalogSession, roleID, name string, exists bool, res *ReconcileResult) (bool, error) {
	if !exists {
		err := s.Catalog.CreateNamespaceWithProperties(ctx, sess.url, sess.token, sess.warehouseID, name,
			map[string]string{TransformationNamespaceMark: transformationNamespaceMarkValue})
		switch {
		case err == nil:
			res.Created = append(res.Created, name)
		case !errors.Is(err, core.ErrNamespaceExists):
			return false, fmt.Errorf("create namespace %q: %w", name, err)
		}
	}
	ns, err := s.Catalog.GetNamespace(ctx, sess.url, sess.token, sess.warehouseID, name)
	if err != nil {
		return false, fmt.Errorf("read namespace %q: %w", name, err)
	}
	if ns == nil {
		s.withhold(ctx, res, name, "it vanished while being created")
		return false, nil
	}
	if !markedForTransformations(ns) {
		s.withhold(ctx, res, name, "it exists and wasn't made for transformations")
		return false, nil
	}
	have, err := s.Catalog.RoleNamespaceGrants(ctx, sess.url, sess.token, ns.ID, roleID)
	if err != nil {
		return false, fmt.Errorf("read grants of namespace %q: %w", name, err)
	}
	want := []string{"create", "modify"}
	add, remove := missing(want, have), missing(have, want)
	if len(add)+len(remove) == 0 {
		return true, nil
	}
	if err := s.Catalog.ChangeRoleNamespaceGrants(ctx, sess.url, sess.token, ns.ID, roleID, add, remove); err != nil {
		return false, fmt.Errorf("grant on namespace %q: %w", name, err)
	}
	res.Granted = append(res.Granted, name)
	return true, nil
}

// revokeUnlisted takes every grant of the role off the namespaces that
// shouldn't hold one.
func (s *TransformationSchemas) revokeUnlisted(ctx context.Context, sess *catalogSession, roleID string, namespaces []core.CatalogNamespace, granted map[string]bool, res *ReconcileResult) error {
	for _, ns := range namespaces {
		if granted[strings.ToLower(ns.Name)] {
			continue
		}
		have, err := s.Catalog.RoleNamespaceGrants(ctx, sess.url, sess.token, ns.ID, roleID)
		if err != nil {
			return fmt.Errorf("read grants of namespace %q: %w", ns.Name, err)
		}
		if len(have) == 0 {
			continue
		}
		if err := s.Catalog.ChangeRoleNamespaceGrants(ctx, sess.url, sess.token, ns.ID, roleID, nil, have); err != nil {
			return fmt.Errorf("revoke on namespace %q: %w", ns.Name, err)
		}
		res.Revoked = append(res.Revoked, ns.Name)
	}
	return nil
}

func (s *TransformationSchemas) withhold(ctx context.Context, res *ReconcileResult, name, why string) {
	res.Withheld = append(res.Withheld, name)
	s.Logger.WarnContext(ctx, "transformation schema not granted", "namespace", name, "reason", why)
}

// missing returns the entries of want that aren't in have.
func missing(want, have []string) []string {
	var out []string
	for _, w := range want {
		if !slices.Contains(have, w) {
			out = append(out, w)
		}
	}
	return out
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// importOnce takes the namespaces dbt wrote before the schemas setting existed
// into the transformations' schemas, once per workspace.
//
// Before this setting dbt could create namespaces itself, so a machine has
// some that no transformation lists. A namespace is taken over when nothing
// but dbt can have written it:
//   - no pipeline loads into it, and it holds none of dlt's own tables
//     (_dlt_*), so it isn't a dataset, current or deleted;
//   - it holds at least one table or view, and every one of them is named
//     like a model, seed or snapshot that a transformation built in a
//     successful run (dbt's __dbt_tmp and __dbt_backup leftovers count as
//     their model).
//
// It is added to the schemas of each transformation that built one of its
// tables, and marked. Anything else stays as it is: an operator can still
// list it by hand after marking it (docs/transformation-schemas.md).
func (s *TransformationSchemas) importOnce(ctx context.Context, slug string, sess *catalogSession, res *ReconcileResult) error {
	if s.Imports == nil {
		return nil
	}
	done, err := s.Imports.TransformationSchemaImportDone(ctx, slug)
	if err != nil || done {
		return err
	}
	transformations, err := s.Transformations.ListTransformationsByCustomer(ctx, slug)
	if err != nil {
		return fmt.Errorf("list transformations: %w", err)
	}
	if len(transformations) == 0 {
		// Nothing to give a namespace to, or the rows aren't read back from
		// the repo yet (a new database): try again next pass.
		return nil
	}
	add, err := s.importCandidates(ctx, slug, sess, transformations, res)
	if err != nil {
		return err
	}
	if err := s.addImported(ctx, slug, add); err != nil {
		return err
	}
	return s.Imports.MarkTransformationSchemaImportDone(ctx, slug)
}

// addImported adds the imported namespaces to their transformations and
// writes them to the repo.
func (s *TransformationSchemas) addImported(ctx context.Context, slug string, add map[TransformationID][]string) error {
	for id, names := range add {
		t, err := s.Transformations.GetTransformation(ctx, id)
		if err != nil {
			return fmt.Errorf("get transformation %s: %w", id, err)
		}
		t.Schemas = append(t.Schemas, addedSchemas(names, t.Schemas)...)
		t.UpdatedAt = time.Now()
		if err := s.Transformations.UpdateTransformation(ctx, t); err != nil {
			return fmt.Errorf("update transformation %s: %w", id, err)
		}
	}
	if len(add) == 0 || s.Mirror == nil {
		return nil
	}
	if err := s.Mirror.SyncCustomer(ctx, slug, nil); err != nil {
		// The rows hold the schemas; the next save or converge writes them.
		s.Logger.WarnContext(ctx, "transformation schemas: write imported schemas to the repo", "err", err)
	}
	return nil
}

// importCandidates finds and marks the namespaces to take over, and returns
// them per transformation.
func (s *TransformationSchemas) importCandidates(ctx context.Context, slug string, sess *catalogSession, transformations []Transformation, res *ReconcileResult) (map[TransformationID][]string, error) {
	pipelines, err := s.Pipelines.ListPipelinesByCustomer(ctx, slug)
	if err != nil {
		return nil, fmt.Errorf("list pipelines: %w", err)
	}
	built, err := s.builtNodes(ctx, transformations)
	if err != nil {
		return nil, err
	}
	namespaces, err := s.Catalog.ListNamespaces(ctx, sess.url, sess.token, sess.warehouseID)
	if err != nil {
		return nil, fmt.Errorf("list namespaces: %w", err)
	}
	pipelineNS := pipelineNamespaces(pipelines)
	listed := transformationSchemaOwners(transformations, "")

	add := make(map[TransformationID][]string)
	for _, ns := range namespaces {
		name := strings.ToLower(ns.Name)
		if !importable(name, pipelineNS, listed) {
			continue
		}
		tables, err := s.Catalog.ListTabulars(ctx, sess.url, sess.token, sess.warehouseID, ns.Name)
		if err != nil {
			return nil, fmt.Errorf("list tables of %q: %w", ns.Name, err)
		}
		owners := dbtOwners(tables, built)
		if len(owners) == 0 {
			continue
		}
		if err := s.Catalog.SetNamespaceProperties(ctx, sess.url, sess.token, sess.warehouseID, ns.Name,
			map[string]string{TransformationNamespaceMark: transformationNamespaceMarkValue}); err != nil {
			return nil, fmt.Errorf("mark namespace %q: %w", ns.Name, err)
		}
		for _, id := range owners {
			add[id] = append(add[id], name)
		}
		res.Imported = append(res.Imported, name)
	}
	return add, nil
}

// importable says whether the import may look at a namespace at all: not a
// pipeline's, not listed already, and a name a transformation may list.
func importable(name string, pipelineNS, listed map[string]string) bool {
	_, isPipeline := pipelineNS[name]
	_, isListed := listed[name]
	return !isPipeline && !isListed && name != "main" && schemaNamePattern.MatchString(name)
}

// builtRunsPerTransformation is how many recent runs the import reads per
// transformation for the names of what it built.
const builtRunsPerTransformation = 50

// builtNodes maps the name of every model, seed and snapshot a transformation
// built successfully to the transformations that built it.
func (s *TransformationSchemas) builtNodes(ctx context.Context, transformations []Transformation) (map[string][]TransformationID, error) {
	out := make(map[string][]TransformationID)
	for _, t := range transformations {
		runs, err := s.Transformations.ListRecentTransformationRuns(ctx, t.ID, builtRunsPerTransformation)
		if err != nil {
			return nil, fmt.Errorf("list runs of %s: %w", t.ID, err)
		}
		for _, r := range runs {
			for _, name := range builtTables(r.ModelResults) {
				if !slices.Contains(out[name], t.ID) {
					out[name] = append(out[name], t.ID)
				}
			}
		}
	}
	return out, nil
}

// builtTables returns the lower-case names of the models, seeds and
// snapshots a run built successfully, from its per-node results.
func builtTables(results json.RawMessage) []string {
	var nodes []struct {
		Name         string `json:"name"`
		ResourceType string `json:"resource_type"`
		Status       string `json:"status"`
	}
	if len(results) == 0 || json.Unmarshal(results, &nodes) != nil {
		return nil
	}
	var out []string
	for _, n := range nodes {
		table := n.ResourceType == "model" || n.ResourceType == "seed" || n.ResourceType == "snapshot"
		if table && n.Status == "success" && n.Name != "" {
			out = append(out, strings.ToLower(n.Name))
		}
	}
	return out
}

// dbtOwners returns the transformations that built the tables of a namespace,
// or nil when any table isn't one of theirs (or the namespace is empty).
func dbtOwners(tables []string, built map[string][]TransformationID) []TransformationID {
	if len(tables) == 0 {
		return nil
	}
	var owners []TransformationID
	for _, table := range tables {
		name := strings.ToLower(table)
		if strings.HasPrefix(name, dltFolderPrefix) {
			return nil
		}
		for _, suffix := range []string{"__dbt_tmp", "__dbt_backup"} {
			name = strings.TrimSuffix(name, suffix)
		}
		ids, ok := built[name]
		if !ok {
			return nil
		}
		for _, id := range ids {
			if !slices.Contains(owners, id) {
				owners = append(owners, id)
			}
		}
	}
	return owners
}

// Run reconciles every reconcile interval, starting now, until ctx ends. A
// failed pass is logged and tried again at the next tick.
func (s *TransformationSchemas) Run(ctx context.Context, slug string, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if _, err := s.Reconcile(ctx, slug); err != nil && ctx.Err() == nil {
			s.Logger.WarnContext(ctx, "transformation schemas: reconcile", "customer", slug, "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// reconcileAfterSave brings the catalog in step right after a save, in the
// background so a slow catalog doesn't hold the save: a run waits for the
// worker's next poll anyway, and a pass takes well under a second.
// Best-effort: the periodic pass retries.
func (s *TransformationSchemas) reconcileAfterSave(ctx context.Context, slug string) {
	if s == nil {
		return
	}
	ctx = context.WithoutCancel(ctx)
	go func() {
		ctx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		if _, err := s.Reconcile(ctx, slug); err != nil {
			s.Logger.WarnContext(ctx, "transformation schemas: reconcile after save", "customer", slug, "err", err)
		}
		if s.afterSave != nil {
			s.afterSave()
		}
	}()
}
