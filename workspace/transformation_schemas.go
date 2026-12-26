package workspace

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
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
			out[dltDatasetFolder(p.DatasetName)] = p.DisplayName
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
				out[s] = t.DisplayName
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
	// RoleHasMembers reports whether anyone is an assignee of the role.
	RoleHasMembers(ctx context.Context, lakekeeperURL, token, roleID string) (bool, error)
	// RoleNamespaceGrants returns the relations the role holds on a namespace.
	RoleNamespaceGrants(ctx context.Context, lakekeeperURL, token, namespaceID, roleID string) ([]string, error)
	// ChangeRoleNamespaceGrants adds and removes relations of the role on a
	// namespace.
	ChangeRoleNamespaceGrants(ctx context.Context, lakekeeperURL, token, namespaceID, roleID string, add, remove []string) error
}

// TransformationNamespaceStore records, per workspace, every namespace that
// was ever made for transformations or handed to them. A name is never taken
// off: dbt owns the tables it made there, and the catalog's own mark is a
// property dbt may change (its grant includes modify).
//
// The record holds the catalog's id of the namespace too, so that one made
// again by someone else under the same name isn't taken for it.
type TransformationNamespaceStore interface {
	// ReserveTransformationNamespace records name with the namespace's id,
	// replacing the id when name is recorded already.
	ReserveTransformationNamespace(ctx context.Context, customerSlug, name, namespaceID string) error
	// ReservedTransformationNamespaces returns the recorded names and ids.
	ReservedTransformationNamespaces(ctx context.Context, customerSlug string) (map[string]string, error)
	// TransformationImportClosed reports whether the import of namespaces dbt
	// made itself has closed for good; CloseTransformationImport closes it.
	TransformationImportClosed(ctx context.Context, customerSlug string) (bool, error)
	CloseTransformationImport(ctx context.Context, customerSlug string) error
}

// namespaceRecord is the record of one workspace: lower-case name -> id.
type namespaceRecord map[string]string

func (r namespaceRecord) has(name string) bool {
	_, ok := r[name]
	return ok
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
	// Reserved records the namespaces made for transformations. Without it
	// only the catalog's mark says so.
	Reserved TransformationNamespaceStore
	// Mirror writes schemas taken over by the one-off import to the repo.
	// Optional.
	Mirror TransformationMirrorer
	Logger *slog.Logger

	mu sync.Mutex
	// saves serialises the writes to definitions (HoldSaves).
	saves sync.Mutex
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

// HoldSaves serialises the writes of one process to pipelines,
// transformations and workflows: the API's saves and the adopt passes that
// take repo commits in. A dataset and a schema of the same name, saved at
// once, can't both pass their check, a delete can't miss a reference a save
// is adding, and a save's converge can't run between an adopt pass's reads
// and its writes. Nil receiver: nothing to lock.
//
// The lock is a plain mutex, so it is not reentrant by itself; the context
// returned carries the hold instead, and HoldSaves on a context that already
// holds the lock (a save's converge running the adopt pass first) takes
// nothing and releases nothing. Pass that context down, and don't hand it to
// a goroutine that outlives the hold (WithoutSavesHold).
func (s *TransformationSchemas) HoldSaves(ctx context.Context) (context.Context, func()) {
	if s == nil {
		return ctx, func() {}
	}
	if h, ok := ctx.Value(savesHoldKey{}).(*savesHold); ok && h != nil && h.s == s && h.held.Load() {
		return ctx, func() {}
	}
	s.saves.Lock()
	h := &savesHold{s: s}
	h.held.Store(true)
	return context.WithValue(ctx, savesHoldKey{}, h), func() {
		h.held.Store(false)
		s.saves.Unlock()
	}
}

// savesHold is one HoldSaves hold, carried by the context of the code that
// runs under it. held turns false on release, so a context that outlived its
// hold takes the lock again rather than run unlocked.
type savesHold struct {
	s    *TransformationSchemas
	held atomic.Bool
}

type savesHoldKey struct{}

// WithoutSavesHold is ctx without the HoldSaves hold it may carry, for work
// started in the background under a hold: it takes the lock for itself.
func WithoutSavesHold(ctx context.Context) context.Context {
	if _, ok := ctx.Value(savesHoldKey{}).(*savesHold); !ok {
		return ctx
	}
	return context.WithValue(ctx, savesHoldKey{}, (*savesHold)(nil))
}

// reserved returns the namespaces recorded as made for transformations.
func (s *TransformationSchemas) reserved(ctx context.Context, slug string) (namespaceRecord, error) {
	out := make(namespaceRecord)
	if s.Reserved == nil {
		return out, nil
	}
	recorded, err := s.Reserved.ReservedTransformationNamespaces(ctx, slug)
	if err != nil {
		return nil, fmt.Errorf("read reserved namespaces: %w", err)
	}
	for name, id := range recorded {
		out[strings.ToLower(name)] = id
	}
	return out, nil
}

func (s *TransformationSchemas) reserve(ctx context.Context, slug string, ns *core.CatalogNamespace) error {
	if s.Reserved == nil {
		return nil
	}
	name := strings.ToLower(ns.Name)
	if err := s.Reserved.ReserveTransformationNamespace(ctx, slug, name, ns.ID); err != nil {
		return fmt.Errorf("reserve namespace %q: %w", name, err)
	}
	return nil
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
	reserved, err := s.reserved(ctx, ws.Slug)
	if err != nil {
		return err
	}
	for _, name := range added {
		if reserved.has(name) {
			continue
		}
		if err := s.checkUnclaimed(ctx, sess, name); err != nil {
			return err
		}
	}
	return nil
}

// checkUnclaimed refuses a namespace that exists without the mark.
func (s *TransformationSchemas) checkUnclaimed(ctx context.Context, sess *catalogSession, name string) error {
	ns, err := s.Catalog.GetNamespace(ctx, sess.url, sess.token, sess.warehouseID, name)
	if err != nil {
		s.Logger.WarnContext(ctx, "transformation schemas: read namespace", "namespace", name, "err", err)
		return ErrCatalogUnavailable
	}
	if ns != nil && !markedForTransformations(ns) {
		return &ErrInvalidTransformation{Field: schemasField, Msg: fmt.Sprintf(
			"the schema %q already exists in the catalog and wasn't made for transformations (a pipeline, a person or a service account made it). A transformation may only write to a schema it gets new; choose another name", name)}
	}
	return nil
}

// DatasetReserved returns why a pipeline can't load into dataset because its
// namespace was made for transformations, or "". Such a namespace stays
// reserved after every transformation dropped it: the tables dbt made there
// are still its own (Lakekeeper ownership), so a pipeline loading into them
// would hand dbt the pipeline's data. The record in the database decides;
// the catalog's mark counts too (a database rebuilt from the repos). Without a
// catalog configured only the record counts; when the catalog can't be read
// it returns ErrCatalogUnavailable.
func (s *TransformationSchemas) DatasetReserved(ctx context.Context, slug, dataset string) (string, error) {
	if s == nil {
		return "", nil
	}
	name := dltDatasetFolder(dataset)
	refused := fmt.Sprintf("the schema %q was made for transformations, so a pipeline can't load into it; choose another dataset name", name)
	reserved, err := s.reserved(ctx, slug)
	if err != nil {
		return "", err
	}
	if reserved.has(name) {
		return refused, nil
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
	ns, err := s.Catalog.GetNamespace(ctx, sess.url, sess.token, sess.warehouseID, name)
	if err != nil {
		s.Logger.WarnContext(ctx, "transformation schemas: read namespace", "namespace", name, "err", err)
		return "", ErrCatalogUnavailable
	}
	if ns != nil && markedForTransformations(ns) {
		return refused, nil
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
	// The import holds the save lock over catalog calls: a hung catalog
	// mustn't hold every save with it.
	ctx, cancel := context.WithTimeout(ctx, reconcileTimeout)
	defer cancel()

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
	if err := s.importEarlier(ctx, slug, sess, roleID, res); err != nil {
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
	reserved, err := s.reserved(ctx, slug)
	if err != nil {
		return err
	}

	pipelineNS := pipelineNamespaces(pipelines)
	granted := make(map[string]bool)
	for _, name := range sortedKeys(transformationSchemaOwners(transformations, "")) {
		if p, ok := pipelineNS[name]; ok {
			s.withhold(ctx, res, name, fmt.Sprintf("pipeline %q loads into it", p))
			continue
		}
		recordedID, recorded := reserved[name]
		ok, err := s.grantOne(ctx, slug, sess, roleID, name, existing[name], recorded, recordedID, res)
		if err != nil {
			return err
		}
		granted[name] = ok
	}
	return s.revokeUnlisted(ctx, sess, roleID, namespaces, granted, res)
}

// grantOne makes one listed schema exist and gives the role exactly create
// and modify on it, unless it exists without being made for transformations.
// It reports whether the schema holds the grants.
//
// A namespace is recorded before the role gets anything on it (admit).
func (s *TransformationSchemas) grantOne(ctx context.Context, slug string, sess *catalogSession, roleID, name string, exists, recorded bool, recordedID string, res *ReconcileResult) (bool, error) {
	ns, created, err := s.ensureNamespace(ctx, sess, name, exists, res)
	if err != nil || ns == nil {
		return false, err
	}
	ok, err := s.admit(ctx, slug, sess, ns, created, recorded, recordedID, res)
	if err != nil || !ok {
		return false, err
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

// ensureNamespace creates a listed namespace, marked, if it doesn't exist,
// and reads it. created says this pass made it. Nil: it is gone again
// (withheld).
func (s *TransformationSchemas) ensureNamespace(ctx context.Context, sess *catalogSession, name string, exists bool, res *ReconcileResult) (*core.CatalogNamespace, bool, error) {
	created := false
	if !exists {
		err := s.Catalog.CreateNamespaceWithProperties(ctx, sess.url, sess.token, sess.warehouseID, name,
			map[string]string{TransformationNamespaceMark: transformationNamespaceMarkValue})
		switch {
		case err == nil:
			created = true
			res.Created = append(res.Created, name)
		case !errors.Is(err, core.ErrNamespaceExists):
			return nil, false, fmt.Errorf("create namespace %q: %w", name, err)
		}
	}
	ns, err := s.Catalog.GetNamespace(ctx, sess.url, sess.token, sess.warehouseID, name)
	if err != nil {
		return nil, false, fmt.Errorf("read namespace %q: %w", name, err)
	}
	if ns == nil {
		s.withhold(ctx, res, name, "it vanished while being created")
	}
	return ns, created, nil
}

// admit decides whether a listed namespace is the one made for
// transformations, recording it where that's new:
//   - made by this pass: recorded with its id (a namespace dbt dropped and
//     this pass made again gets its new id);
//   - recorded with this id: it is; a mark dbt removed is put back;
//   - marked, not recorded (a database rebuilt from the repos): recorded;
//   - anything else, a namespace someone else made again under a recorded
//     name included: withheld.
func (s *TransformationSchemas) admit(ctx context.Context, slug string, sess *catalogSession, ns *core.CatalogNamespace, created, recorded bool, recordedID string, res *ReconcileResult) (bool, error) {
	name := strings.ToLower(ns.Name)
	marked := markedForTransformations(ns)
	switch {
	case created, !recorded && marked:
		if err := s.reserve(ctx, slug, ns); err != nil {
			return false, err
		}
	case recorded && recordedID == ns.ID:
		if !marked {
			if err := s.Catalog.SetNamespaceProperties(ctx, sess.url, sess.token, sess.warehouseID, ns.Name,
				map[string]string{TransformationNamespaceMark: transformationNamespaceMarkValue}); err != nil {
				return false, fmt.Errorf("mark namespace %q again: %w", name, err)
			}
			s.Logger.WarnContext(ctx, "transformation schema had lost its mark; set again", "namespace", name)
		}
	case recorded:
		s.withhold(ctx, res, name, "it was made again by someone else after the transformations' one was deleted")
		return false, nil
	default:
		s.withhold(ctx, res, name, "it exists and wasn't made for transformations")
		return false, nil
	}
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

// importEarlier takes the namespaces dbt made itself into the transformations'
// schemas. It runs on every pass.
//
// dbt could create namespaces itself before this setting, and still can while
// it runs with the worker's own client (workspace-gitops: catalogIdentity off,
// container mode), so a machine has some that no transformation lists. A
// namespace is taken over when nothing but dbt can have written it:
//   - it isn't recorded or marked as made for transformations: one that was
//     (a schema someone took off the list) is left alone;
//   - no pipeline loads into it, and it holds none of dlt's own tables
//     (_dlt_*), so it isn't a dataset, current or deleted;
//   - it holds at least one table or view, and every one of them is named
//     like a model, seed or snapshot that a transformation built in a
//     successful run (dbt's __dbt_tmp and __dbt_backup leftovers count as
//     their model).
//
// It is marked, recorded, and added to the schemas of each transformation
// that built one of its tables. Anything else stays as it is: an operator can
// still list it by hand after marking it (docs/transformation-schemas.md).
//
// Only until the role first has a member: before, dbt runs with the worker's
// client, which may write anywhere, so taking a namespace over gives it
// nothing new. Once dbt runs with an identity of its own (the machine made it
// the role's member) the import closes for good, recorded in the database,
// since a project could otherwise build models named like the tables of
// someone else's namespace and have it handed over.
func (s *TransformationSchemas) importEarlier(ctx context.Context, slug string, sess *catalogSession, roleID string, res *ReconcileResult) error {
	if s.Reserved == nil {
		return nil
	}
	closed, err := s.Reserved.TransformationImportClosed(ctx, slug)
	if err != nil || closed {
		return err
	}
	members, err := s.Catalog.RoleHasMembers(ctx, sess.url, sess.token, roleID)
	if err != nil {
		return fmt.Errorf("read members of role %q: %w", TransformationsRole, err)
	}
	if members {
		s.Logger.InfoContext(ctx, "transformation schemas: dbt has its own catalog identity; the import of namespaces dbt made itself is closed for good", "customer", slug)
		return s.Reserved.CloseTransformationImport(ctx, slug)
	}
	// Read, check and write under the lock of the API's saves, so that no
	// save of a pipeline or a transformation falls between.
	ctx, unlock := s.HoldSaves(ctx)
	defer unlock()
	transformations, err := s.Transformations.ListTransformationsByCustomer(ctx, slug)
	if err != nil {
		return fmt.Errorf("list transformations: %w", err)
	}
	if len(transformations) == 0 {
		// Nothing to give a namespace to, or the rows aren't read back from
		// the repo yet (a new database).
		return nil
	}
	add, err := s.importCandidates(ctx, slug, sess, transformations, res)
	if err != nil {
		return err
	}
	return s.addImported(ctx, slug, add)
}

// addImported adds the imported namespaces to their transformations and
// writes them to the repo, one transformation at a time: each one's
// converge runs under its import_schemas event, so the commit of its file is
// listed on that event (and anything else the converge writes is a child of
// it). The import happens once per workspace, so a converge per
// transformation is cheap enough.
func (s *TransformationSchemas) addImported(ctx context.Context, slug string, add map[TransformationID][]string) error {
	ids := slices.Sorted(maps.Keys(add))
	for _, id := range ids {
		t, err := s.Transformations.GetTransformation(ctx, id)
		if err != nil {
			return fmt.Errorf("get transformation %s: %w", id, err)
		}
		t.Schemas = append(t.Schemas, addedSchemas(add[id], t.Schemas)...)
		t.UpdatedAt = time.Now()
		ectx, ev, err := beginSystemChange(ctx, slug, "transformation.import_schemas", "transformation", t.Name, string(id))
		if err != nil {
			return fmt.Errorf("update transformation %s: %w", id, err)
		}
		if err := s.Transformations.UpdateTransformation(ectx, t); err != nil {
			finishGitChange(ectx, ev, "", err)
			return fmt.Errorf("update transformation %s: %w", id, err)
		}
		if s.Mirror != nil {
			if err := s.Mirror.SyncCustomer(ectx, slug, nil); err != nil {
				// The row holds the schemas; the next save or converge
				// writes them.
				s.Logger.WarnContext(ctx, "transformation schemas: write imported schemas to the repo", "transformation", t.Name, "err", err)
			}
		}
		finishGitChange(ectx, ev, "", nil)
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
	reserved, err := s.reserved(ctx, slug)
	if err != nil {
		return nil, err
	}

	add := make(map[TransformationID][]string)
	for _, ns := range namespaces {
		name := strings.ToLower(ns.Name)
		if !importable(name, pipelineNS, listed, reserved) {
			continue
		}
		owners, err := s.takeOver(ctx, slug, sess, ns.Name, built)
		if err != nil {
			return nil, err
		}
		if len(owners) == 0 {
			continue
		}
		for _, id := range owners {
			add[id] = append(add[id], name)
		}
		res.Imported = append(res.Imported, name)
	}
	return add, nil
}

// takeOver marks and records namespace name if dbt alone made it, returning
// the transformations that did (nil: not taken).
func (s *TransformationSchemas) takeOver(ctx context.Context, slug string, sess *catalogSession, name string, built map[string][]TransformationID) ([]TransformationID, error) {
	ns, owners, err := s.dbtMade(ctx, sess, name, built)
	if err != nil || len(owners) == 0 {
		return nil, err
	}
	if err := s.Catalog.SetNamespaceProperties(ctx, sess.url, sess.token, sess.warehouseID, name,
		map[string]string{TransformationNamespaceMark: transformationNamespaceMarkValue}); err != nil {
		return nil, fmt.Errorf("mark namespace %q: %w", name, err)
	}
	if err := s.reserve(ctx, slug, ns); err != nil {
		return nil, err
	}
	return owners, nil
}

// dbtMade returns the namespace and the transformations that made it, or no
// owners when it is marked already or not dbt's alone (dbtOwners).
func (s *TransformationSchemas) dbtMade(ctx context.Context, sess *catalogSession, name string, built map[string][]TransformationID) (*core.CatalogNamespace, []TransformationID, error) {
	full, err := s.Catalog.GetNamespace(ctx, sess.url, sess.token, sess.warehouseID, name)
	if err != nil {
		return nil, nil, fmt.Errorf("read namespace %q: %w", name, err)
	}
	if full == nil || markedForTransformations(full) {
		return nil, nil, nil
	}
	tables, err := s.Catalog.ListTabulars(ctx, sess.url, sess.token, sess.warehouseID, name)
	if err != nil {
		return nil, nil, fmt.Errorf("list tables of %q: %w", name, err)
	}
	return full, dbtOwners(tables, built), nil
}

// importable says whether the import may look at a namespace at all: not a
// pipeline's, not listed already, never made for transformations, and a name
// a transformation may list.
func importable(name string, pipelineNS, listed map[string]string, reserved namespaceRecord) bool {
	_, isPipeline := pipelineNS[name]
	_, isListed := listed[name]
	return !isPipeline && !isListed && !reserved.has(name) && name != "main" && schemaNamePattern.MatchString(name)
}

// reconcileTimeout bounds one reconcile pass.
const reconcileTimeout = 2 * time.Minute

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
	ctx = WithoutSavesHold(context.WithoutCancel(ctx))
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
