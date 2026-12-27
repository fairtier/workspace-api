package workspace

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/fairtier/workspace-api/core"
)

// TransformationID is a strongly-typed identifier for transformations (UUID).
type TransformationID string

func (id TransformationID) String() string { return string(id) }

// Transformation represents a git-backed dbt project execution config. The
// dbt project itself is code in a git repo; this record only says which
// repo/ref to run and when. RepoURL empty
// means the box-hosted Gitea repo, whose URL and read token live on the box
// only — central never stores box credentials.
type Transformation struct {
	ID           TransformationID
	CustomerSlug string
	// RepoFile is what the adopt pass last made of the resource's file in the
	// box repo (read surfaces only; RepoFiles on the service fills it).
	RepoFile RepoFileState
	// Name is the transformation's name (the API's slug): a lowercase DNS
	// label, unique per workspace and fixed at create (resource_name.go). It
	// is the path of its file in the box repo, transformations/<name>.yaml.
	Name string
	// DisplayName is what the Console shows and renames; unique per
	// workspace (as the name was before migration 000018).
	DisplayName string
	RepoURL     string
	RepoRef     string
	// GitCredentials is a JSON object like {"username","token"} for a
	// connected repo. Encrypted at rest, only ever sent to the box worker.
	GitCredentials json.RawMessage
	Schedule       string
	// TriggerAfterPipelineID runs the transformation after that pipeline
	// reports a successful run. The chaining happens inside the dlt-worker,
	// which executes both.
	TriggerAfterPipelineID PipelineID
	// TriggerAfterPipelineName is that pipeline's name (slug). Filled on
	// every read (the worker knows pipelines by their file names); on a save
	// it may name the pipeline instead of TriggerAfterPipelineID, and must
	// agree with it when both are set.
	TriggerAfterPipelineName string
	DBTSelector              string
	Enabled                  bool
	// CreateDisabled is transient: CreateTransformation starts it disabled
	// (the API's enabled: false on create).
	CreateDisabled bool
	// Schemas are the catalog namespaces the transformation's models are
	// written to, the only ones dbt may write (transformation_schemas.go).
	Schemas   []string
	CreatedAt time.Time
	UpdatedAt time.Time
	// Version moves on every change (resource_version.go).
	Version int64
	// IfVersion is transient: the version an update was made against, checked
	// by the store's write (the zero value checks nothing).
	IfVersion Precondition

	// KeepSchemas, on an update, keeps the stored Schemas instead of
	// replacing them (the caller didn't send any).
	KeepSchemas bool
	// ClearGitCredentials, on an update, drops the stored git credentials
	// instead of keeping them (an empty GitCredentials keeps).
	ClearGitCredentials bool

	// wantedDisplayName: the import pass took the name as the display name
	// because the file's, this, was held by another transformation.
	wantedDisplayName string

	// Transient fields set by GetEnabledTransformations.
	TriggerNow   bool
	PendingRunID string
	LastRunAt    *time.Time // Last successful run time (nil if never run)

	// Transient fields set by ListTransformationsByCustomer /
	// GetTransformation: the most recent run regardless of status.
	LastRunTime   *time.Time
	LastRunStatus string
}

// TransformationRun records the result of a single dbt execution, pinned to
// the commit SHA the repo ref resolved to.
type TransformationRun struct {
	ID               string
	TransformationID TransformationID
	Status           string // "pending", "running", "success", "failed"
	StartedAt        *time.Time
	CompletedAt      *time.Time
	CommitSHA        string
	ModelsTotal      int32
	ModelsFailed     int32
	TestsTotal       int32
	TestsFailed      int32
	// ModelResults is a JSON array of per-node results:
	// [{"name","resource_type","status","execution_time","message"}, ...]
	ModelResults json.RawMessage
	ErrorMessage string
	CreatedAt    time.Time
}

// TransformationRepository persists transformation configurations and runs.
type TransformationRepository interface {
	CreateTransformation(ctx context.Context, t *Transformation) error
	GetTransformation(ctx context.Context, id TransformationID) (*Transformation, error)
	// GetTransformationByName returns a workspace's transformation by its
	// name (slug); ErrTransformationNotFound when there is none.
	GetTransformationByName(ctx context.Context, customerSlug, name string) (*Transformation, error)
	ListTransformationsByCustomer(ctx context.Context, customerSlug string) ([]Transformation, error)
	UpdateTransformation(ctx context.Context, t *Transformation) error
	// SetTransformationEnabled sets only the enabled flag (and updated_at)
	// and returns the version it moved to; ErrTransformationNotFound for no
	// row, *ErrVersionConflict when pre names another version.
	SetTransformationEnabled(ctx context.Context, id TransformationID, enabled bool, at time.Time, pre Precondition) (int64, error)
	// DeleteTransformation deletes the row and its run history; one a
	// workflow step still runs is refused with *ErrInUse.
	DeleteTransformation(ctx context.Context, id TransformationID, pre Precondition) error
	// TransformationDependants lists what still names a transformation (the
	// workflows with a step that runs it), by the same query
	// DeleteTransformation refuses on; empty for none.
	TransformationDependants(ctx context.Context, id TransformationID) ([]Dependant, error)

	// GetEnabledTransformations returns all enabled transformations for a
	// customer (worker-facing).
	GetEnabledTransformations(ctx context.Context, customerSlug string) ([]Transformation, error)

	CreateTransformationRun(ctx context.Context, run *TransformationRun) error
	// UpdateTransformationRun is ErrTransformationRunNotFound for a run the
	// transformation has no row of, and ErrRunFinished (nothing written) for
	// a pending or running report of a run already finished.
	UpdateTransformationRun(ctx context.Context, run *TransformationRun) error
	ListRecentTransformationRuns(ctx context.Context, id TransformationID, limit int) ([]TransformationRun, error)
	// GetPendingTransformationRun returns the oldest queued run, or (nil,
	// nil) when none is queued. Keeps manual triggers idempotent.
	GetPendingTransformationRun(ctx context.Context, id TransformationID) (*TransformationRun, error)
	// FailStuckTransformationRuns marks every run stuck in "running" longer
	// than olderThan (measured from the later of started_at and created_at)
	// as "failed" with message as its error (one whose cancel was
	// requested as "cancelled" with StuckRunCancelledMessage), and returns the
	// runs it ended. A non-empty customerSlug restricts it to that workspace's
	// transformations; empty sweeps all workspaces.
	FailStuckTransformationRuns(ctx context.Context, customerSlug string, olderThan time.Duration, message string) ([]TransformationRun, error)
	// ClaimTransformationRunFailure is PipelineRepository's
	// ClaimPipelineRunFailure for transformation runs.
	ClaimTransformationRunFailure(ctx context.Context, runID string) (bool, error)
	// ClaimTransformationRunSuccess is PipelineRepository's
	// ClaimPipelineRunSuccess for transformation runs.
	ClaimTransformationRunSuccess(ctx context.Context, runID string) (bool, error)
}

// PipelineReader is the narrow pipeline lookup the transformation service
// needs to validate trigger_after_pipeline_id tenant ownership.
type PipelineReader interface {
	GetPipeline(ctx context.Context, id PipelineID) (*Pipeline, error)
}

// PipelineNameReader looks a pipeline up by its name (slug), the way files
// and new clients refer to it.
type PipelineNameReader interface {
	GetPipelineByName(ctx context.Context, customerSlug, name string) (*Pipeline, error)
}

// TransformationPipelines is what transformations need of pipelines: the
// trigger pipeline's owner (by id or by name), and the datasets their
// schemas may not take.
type TransformationPipelines interface {
	PipelineReader
	PipelineNameReader
	PipelineLister
}

// TransformationMirrorer mirrors a customer's transformation execution
// configs into the box's transformations repo (control-plane/workspace-split
// Phase 2F). Implemented by TransformationMirror. author attributes the
// resulting commits to the acting Console user; nil keeps the platform
// attribution.
type TransformationMirrorer interface {
	SyncCustomer(ctx context.Context, customerSlug string, author *CommitAuthor) error
}

// TransformationService orchestrates transformation CRUD and run reporting.
type TransformationService struct {
	Workspaces      Resolver
	Transformations TransformationRepository
	Pipelines       TransformationPipelines
	// Notifications, when set, raises an in-app notification on each
	// completed run reported by the worker. Optional (nil = no notifications).
	Notifications Notifier
	// Alerts, when set, sends a failed run's out-of-band alerts (the failure
	// webhook). Optional (nil = none). See FailureAlerter.
	Alerts FailureAlerter
	// Mirror, when set, writes execution configs to the box's transformations
	// repo on the request path: create/update/delete converge the repo
	// synchronously, and a failed commit hard-fails the save with the row
	// compensated back. Same contract as PipelineService.Mirror, including
	// the retirement of the legacy async dual-write.
	Mirror TransformationMirrorer
	// Users resolves the acting user so mirrored commits carry them as git
	// author. Optional: nil keeps the plain platform attribution.
	Users UserReader
	// Schemas, when set, checks new schemas against the catalog and brings
	// the catalog's grants in step after each save. Optional: nil keeps the
	// setting but grants nothing (a deployment without a catalog to manage).
	Schemas *TransformationSchemas
	// FileStates reads a transformation's file on the default branch for
	// an agent's trigger (agent_run_files.go). Nil: the row decides alone.
	FileStates TransformationFileStates
	// RepoFiles fills the read surfaces' RepoFile from the render
	// bookkeeping. Nil leaves it empty.
	RepoFiles TransformationDefinitionRenderReader
	Logger    *slog.Logger
}

// validateSchemas normalizes t.Schemas and refuses names a pipeline uses or
// that exist in the catalog without being made for transformations. existing
// is the stored transformation (nil for a new one): t.KeepSchemas takes its
// schemas, and only names new to it are checked.
func (s *TransformationService) validateSchemas(ctx context.Context, ws *Workspace, t, existing *Transformation) error {
	var previous []string
	if existing != nil {
		previous = existing.Schemas
		if t.KeepSchemas {
			t.Schemas = existing.Schemas
		}
	}
	schemas, err := NormalizeSchemas(t.Schemas)
	if err != nil {
		return err
	}
	t.Schemas = schemas
	added := addedSchemas(schemas, previous)
	if len(added) == 0 {
		return nil
	}
	pipelines, err := s.Pipelines.ListPipelinesByCustomer(ctx, ws.Slug)
	if err != nil {
		return fmt.Errorf("list pipelines: %w", err)
	}
	if msg := schemaPipelineConflict(added, pipelines); msg != "" {
		return &ErrInvalidTransformation{Field: schemasField, Msg: msg}
	}
	return s.Schemas.CheckAdded(ctx, ws, added)
}

// commitMirror converges the box repo on the request path (git-first mode).
// Out-of-scope customers are a silent no-op inside SyncCustomer.
func (s *TransformationService) commitMirror(ctx context.Context, callerID core.UserID, customerSlug string) error {
	if s.Mirror == nil {
		return nil
	}
	author := resolveCommitAuthor(ctx, s.Users, callerID)
	ctx, cancel := context.WithTimeout(ctx, gitPrimarySyncTimeout)
	defer cancel()
	if err := s.Mirror.SyncCustomer(ctx, customerSlug, author); err != nil {
		return fmt.Errorf("commit definitions to the box repo: %w", err)
	}
	return nil
}

// commitOrCompensate is the git-first save tail: converge the repo, and on
// failure roll the cache row back via compensate so the failed save leaves
// no state. A failed compensation is logged, not returned — the periodic
// converge heals a cache row that ran ahead of the repo.
func (s *TransformationService) commitOrCompensate(ctx context.Context, callerID core.UserID, customerSlug, op string, id TransformationID, name string, compensate func(context.Context) error) error {
	// The saved transformation is newer intent than a commit to its file
	// (PipelineService.commitOrCompensate).
	ctx = withSavedResource(ctx, planeTransformations, string(id), name)
	err := s.commitMirror(ctx, callerID, customerSlug)
	if err == nil {
		return nil
	}
	if compErr := compensate(ctx); compErr != nil && s.Logger != nil {
		s.Logger.ErrorContext(ctx, "git-first "+op+": failed to compensate cache row after mirror failure; converge will heal", "transformation", id, "error", compErr)
	}
	return err
}

// validateTrigger verifies that a non-empty trigger pipeline belongs to the
// caller's ws, so a transformation can't be chained onto another
// tenant's pipeline. A trigger given by name is resolved to its id first; given
// by both, they must name the same pipeline.
func (s *TransformationService) validateTrigger(ctx context.Context, customerSlug string, t *Transformation) error {
	if t.TriggerAfterPipelineName != "" {
		p, err := s.Pipelines.GetPipelineByName(ctx, customerSlug, t.TriggerAfterPipelineName)
		if errors.Is(err, ErrPipelineNotFound) {
			return &ErrInvalidTransformation{Field: "trigger_after_pipeline_slug", Msg: fmt.Sprintf("no pipeline is named %q", t.TriggerAfterPipelineName)}
		}
		if err != nil {
			return fmt.Errorf("get trigger pipeline: %w", err)
		}
		if t.TriggerAfterPipelineID != "" && t.TriggerAfterPipelineID != p.ID {
			return &ErrInvalidTransformation{Field: "trigger_after_pipeline_slug", Msg: "trigger_after_pipeline_id and trigger_after_pipeline_slug name different pipelines"}
		}
		t.TriggerAfterPipelineID = p.ID
		return nil
	}
	if t.TriggerAfterPipelineID == "" {
		return nil
	}
	pipeline, err := s.Pipelines.GetPipeline(ctx, t.TriggerAfterPipelineID)
	if err != nil {
		return fmt.Errorf("get trigger pipeline: %w", err)
	}
	if pipeline.CustomerSlug != customerSlug {
		return ErrPipelineNotFound
	}
	t.TriggerAfterPipelineName = pipeline.Name
	return nil
}

// validateTransformationSchedule holds a transformation's schedule to the
// rule a workflow's has (ValidateCronSchedule), as validatePipelineSchedule
// does a pipeline's; the file's schema carries it as a pattern.
func validateTransformationSchedule(schedule string) error {
	if err := ValidateCronSchedule(trimSchedule(schedule)); err != nil {
		return &ErrInvalidTransformation{Field: "schedule", Msg: err.Error()}
	}
	return nil
}

// validateRepoURL accepts an empty repo_url (the workspace's own
// transformations repository, which the worker reaches by its own in-cluster
// address) or an https:// URL with a host. The worker clones it with the
// transformation's git credentials, so nothing else: file:// or a bare path
// would read the worker's own files, ssh and plain http would carry the token
// elsewhere or in clear, and git's ext:: and option-like strings run commands.
func validateRepoURL(raw string) error {
	if raw == "" {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return &ErrInvalidTransformation{
			Field: "repo_url",
			Msg:   "repo_url must be an https:// git URL; leave it empty for the workspace's own transformations repository",
		}
	}
	return nil
}

// checkKeptGitCredentials refuses to keep existing's stored git credentials
// for repoURL when it is on another origin than existing's own repo_url: the
// worker sends them with every git request to that host, and they are
// write-only to whoever edits the transformation. Another repository on the
// same host keeps them (the token's own scope decides what it reaches there),
// and so does an empty repo_url: the workspace's own repository is cloned
// with the workspace's credentials, never these.
func checkKeptGitCredentials(existing *Transformation, repoURL string) error {
	if repoURL == "" || isEmptyJSON(existing.GitCredentials) || repoOrigin(existing.RepoURL) == repoOrigin(repoURL) {
		return nil
	}
	return &ErrInvalidTransformation{
		Field: "git_credentials",
		Msg:   "the stored git credentials can only be kept while repo_url stays on the same host; enter them again for the new repository",
	}
}

// keepGitCredentials preserves existing's credentials in t unless t carries
// new ones — and only while t's repo_url keeps their destination.
func keepGitCredentials(existing, t *Transformation) error {
	if t.ClearGitCredentials {
		if !isEmptyJSON(t.GitCredentials) {
			return &ErrInvalidSourceCredentials{Field: "clear_git_credentials", Msg: "clear_git_credentials cannot be given with git_credentials"}
		}
		t.GitCredentials = nil
		return nil
	}
	if !isEmptyJSON(t.GitCredentials) {
		return nil
	}
	if err := checkKeptGitCredentials(existing, t.RepoURL); err != nil {
		return err
	}
	t.GitCredentials = existing.GitCredentials
	return nil
}

// repoOrigin is a repo URL's scheme, host and port, or "" for none.
func repoOrigin(repoURL string) string {
	o, _ := restAPIOrigin(repoURL)
	return o
}

// validateRepoAndTrigger runs a save's display name, schedule, repo_url and
// trigger checks. The display name is the one the save stores: an update that
// keeps a name saved before the rule (displayNameProblem) must fix it.
func (s *TransformationService) validateRepoAndTrigger(ctx context.Context, customerSlug string, t *Transformation) error {
	if msg := displayNameProblem(t.DisplayName); msg != "" {
		return &ErrInvalidTransformation{Field: displayNameField, Msg: msg}
	}
	t.Schedule = trimSchedule(t.Schedule)
	if err := validateTransformationSchedule(t.Schedule); err != nil {
		return err
	}
	if err := validateRepoURL(t.RepoURL); err != nil {
		return err
	}
	return s.validateTrigger(ctx, customerSlug, t)
}

// nameTransformation settles a new transformation's name and display name.
// A name given is checked; none is derived from the display name and made
// free with -2, -3 …. An empty display name is the name.
func (s *TransformationService) nameTransformation(ctx context.Context, customerSlug string, t *Transformation) error {
	taken := map[string]bool{}
	if t.Name == "" {
		existing, err := s.Transformations.ListTransformationsByCustomer(ctx, customerSlug)
		if err != nil {
			return fmt.Errorf("list transformations: %w", err)
		}
		for _, e := range existing {
			taken[e.Name] = true
		}
	}
	name, msg := newResourceName(t.Name, t.DisplayName, "transformation", "transformation", func(n string) bool { return taken[n] })
	if msg != "" {
		return &ErrInvalidTransformation{Field: "slug", Msg: msg}
	}
	t.Name = name
	if t.DisplayName == "" {
		t.DisplayName = t.Name
	}
	return nil
}

// existingForUpdate reads the row an update replaces, the caller's own, and
// holds the update to its name.
func (s *TransformationService) existingForUpdate(ctx context.Context, customerSlug string, t *Transformation) (*Transformation, error) {
	existing, err := s.Transformations.GetTransformation(ctx, t.ID)
	if err != nil {
		return nil, fmt.Errorf("get transformation: %w", err)
	}
	if existing.CustomerSlug != customerSlug {
		return nil, ErrTransformationNotFound
	}
	if err := keepTransformationName(t, existing); err != nil {
		return nil, err
	}
	return existing, nil
}

// keepTransformationName holds an update to the transformation's name, which
// is fixed at create: one given must be the transformation's (a
// precondition), and an empty display name keeps the current one.
func keepTransformationName(t, existing *Transformation) error {
	if t.Name != "" && t.Name != existing.Name {
		return &ErrInvalidTransformation{Field: "slug", Msg: nameChangeMsg("transformation", existing.Name)}
	}
	t.Name = existing.Name
	if t.DisplayName == "" {
		t.DisplayName = existing.DisplayName
	}
	return nil
}

// CreateTransformation creates a new transformation for the caller's ws.
func (s *TransformationService) CreateTransformation(ctx context.Context, callerID core.UserID, t *Transformation) (*Transformation, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}

	t.CustomerSlug = ws.Slug
	now := time.Now()
	t.CreatedAt = now
	t.UpdatedAt = now
	if err := newTransformationDefaults(ctx, t); err != nil {
		return nil, err
	}

	// Check and write under one lock with pipeline saves, so that a dataset
	// and a schema of the same name can't both pass, and the trigger
	// pipeline can't be deleted between its check and the write.
	ctx, unlock := s.Schemas.HoldSaves(ctx)
	defer unlock()
	if err := s.nameTransformation(ctx, ws.Slug, t); err != nil {
		return nil, err
	}
	if err := s.validateRepoAndTrigger(ctx, ws.Slug, t); err != nil {
		return nil, err
	}
	if err := s.validateSchemas(ctx, ws, t, nil); err != nil {
		return nil, err
	}

	if err := s.Transformations.CreateTransformation(ctx, t); err != nil {
		return nil, fmt.Errorf("create transformation: %w", err)
	}

	if err := s.commitOrCompensate(ctx, callerID, ws.Slug, "create", t.ID, t.Name, func(ctx context.Context) error {
		return s.Transformations.DeleteTransformation(ctx, t.ID, Precondition{})
	}); err != nil {
		return nil, err
	}
	s.Schemas.reconcileAfterSave(ctx, ws.Slug)
	return s.savedTransformation(ctx, t.ID)
}

// ListTransformations returns all transformations for the caller's ws.
func (s *TransformationService) ListTransformations(ctx context.Context, callerID core.UserID) ([]Transformation, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}

	transformations, err := s.Transformations.ListTransformationsByCustomer(ctx, ws.Slug)
	if err != nil {
		return nil, fmt.Errorf("list transformations: %w", err)
	}
	if err := withTransformationRepoFiles(ctx, s.RepoFiles, ws.Slug, transformations); err != nil {
		return nil, err
	}
	return transformations, nil
}

// GetTransformation returns a transformation by ID, verifying ownership.
func (s *TransformationService) GetTransformation(ctx context.Context, callerID core.UserID, id TransformationID) (*Transformation, []TransformationRun, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, nil, fmt.Errorf("get customer: %w", err)
	}

	t, err := s.Transformations.GetTransformation(ctx, id)
	if err != nil {
		return nil, nil, fmt.Errorf("get transformation: %w", err)
	}
	if t.CustomerSlug != ws.Slug {
		return nil, nil, ErrTransformationNotFound
	}
	runs, err := s.transformationDetail(ctx, t)
	if err != nil {
		return nil, nil, err
	}
	return t, runs, nil
}

// TransformationRunReader reads one transformation run by id.
type TransformationRunReader interface {
	GetTransformationRun(ctx context.Context, id string) (*TransformationRun, error)
}

// GetTransformationRun returns one run of a transformation of the caller's
// workspace by its id (a workflow step's link to its run). Another
// workspace's run is ErrTransformationRunNotFound, as a missing one.
func (s *TransformationService) GetTransformationRun(ctx context.Context, callerID core.UserID, runID string) (*TransformationRun, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}
	reader, ok := s.Transformations.(TransformationRunReader)
	if _, perr := uuid.Parse(runID); perr != nil || !ok {
		return nil, ErrTransformationRunNotFound
	}
	run, err := reader.GetTransformationRun(ctx, runID)
	if err != nil {
		return nil, fmt.Errorf("get transformation run: %w", err)
	}
	t, err := s.Transformations.GetTransformation(ctx, run.TransformationID)
	if errors.Is(err, ErrTransformationNotFound) {
		return nil, ErrTransformationRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get transformation: %w", err)
	}
	if t.CustomerSlug != ws.Slug {
		return nil, ErrTransformationRunNotFound
	}
	return run, nil
}

// GetTransformationByName returns the caller's workspace's transformation by
// its name (slug), with its recent runs.
func (s *TransformationService) GetTransformationByName(ctx context.Context, callerID core.UserID, name string) (*Transformation, []TransformationRun, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, nil, fmt.Errorf("get customer: %w", err)
	}
	if !ValidResourceName(name) {
		return nil, nil, ErrTransformationNotFound
	}
	t, err := s.Transformations.GetTransformationByName(ctx, ws.Slug, name)
	if err != nil {
		return nil, nil, fmt.Errorf("get transformation: %w", err)
	}
	runs, err := s.transformationDetail(ctx, t)
	if err != nil {
		return nil, nil, err
	}
	return t, runs, nil
}

// transformationDetail completes a transformation read from the store into
// what every single-transformation read answers (GetTransformation,
// GetTransformationByName, a save's answer): its file's state in git, and the
// last-run fields the list view shows, from its most recent run. It returns
// the recent runs.
func (s *TransformationService) transformationDetail(ctx context.Context, t *Transformation) ([]TransformationRun, error) {
	if err := s.withRepoFile(ctx, t); err != nil {
		return nil, err
	}
	runs, err := s.Transformations.ListRecentTransformationRuns(ctx, t.ID, 10)
	if err != nil {
		return nil, fmt.Errorf("list recent runs: %w", err)
	}
	if len(runs) > 0 {
		latest := runs[0]
		t.LastRunStatus = latest.Status
		if latest.StartedAt != nil {
			t.LastRunTime = latest.StartedAt
		} else {
			t.LastRunTime = &latest.CreatedAt
		}
	}
	return runs, nil
}

// savedTransformation is a save's answer: the transformation as stored, read
// back the way GetTransformation reads it (transformationDetail), still under
// the saves hold, so that every write answers with what a read then shows.
// The save is done when it is called; a failed read says so.
func (s *TransformationService) savedTransformation(ctx context.Context, id TransformationID) (*Transformation, error) {
	t, err := s.Transformations.GetTransformation(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("transformation saved, but reading it back failed: %w", err)
	}
	if _, err := s.transformationDetail(ctx, t); err != nil {
		return nil, fmt.Errorf("transformation saved, but reading it back failed: %w", err)
	}
	return t, nil
}

// withRepoFile fills t.RepoFile (RepoFiles).
func (s *TransformationService) withRepoFile(ctx context.Context, t *Transformation) error {
	one := []Transformation{*t}
	if err := withTransformationRepoFiles(ctx, s.RepoFiles, t.CustomerSlug, one); err != nil {
		return err
	}
	t.RepoFile = one[0].RepoFile
	return nil
}

// UpdateTransformation updates a transformation, verifying ownership.
func (s *TransformationService) UpdateTransformation(ctx context.Context, callerID core.UserID, t *Transformation) (*Transformation, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}

	// Read, check and write under one lock with pipeline saves, so that a dataset
	// and a schema of the same name can't both pass.
	ctx, unlock := s.Schemas.HoldSaves(ctx)
	defer unlock()
	existing, err := s.existingForUpdate(ctx, ws.Slug, t)
	if err != nil {
		return nil, err
	}
	// Refused before anything is checked or written; the store's write
	// checks again, against writers outside the saves hold.
	if err := t.IfVersion.Check("transformation", existing.Version); err != nil {
		return nil, err
	}

	t.CustomerSlug = ws.Slug
	t.UpdatedAt = time.Now()
	t.RepoRef = cmp.Or(t.RepoRef, "main")
	if err := s.agentMayChangeTransformation(ctx, ws.Slug, existing, t); err != nil {
		return nil, err
	}

	if err := s.validateRepoAndTrigger(ctx, ws.Slug, t); err != nil {
		return nil, err
	}

	if err := s.validateSchemas(ctx, ws, t, existing); err != nil {
		return nil, err
	}

	if err := keepGitCredentials(existing, t); err != nil {
		return nil, err
	}

	if err := s.Transformations.UpdateTransformation(ctx, t); err != nil {
		return nil, fmt.Errorf("update transformation: %w", err)
	}

	if err := s.commitOrCompensate(ctx, callerID, ws.Slug, "update", t.ID, existing.Name, func(ctx context.Context) error {
		// Only over this save's own write (see PipelineService.finishUpdate).
		existing.IfVersion = IfVersion(t.Version)
		return s.Transformations.UpdateTransformation(ctx, existing)
	}); err != nil {
		return nil, err
	}
	s.Schemas.reconcileAfterSave(ctx, ws.Slug)
	return s.savedTransformation(ctx, t.ID)
}

// newTransformationDefaults sets a new transformation's ref (main) and
// enabled: a person's starts enabled unless CreateDisabled asks otherwise,
// an agent's disabled, and an agent's runs the box repo's main
// (agentcall.go). No MCP tool creates one; the rule holds anyway.
func newTransformationDefaults(ctx context.Context, t *Transformation) error {
	t.RepoRef = cmp.Or(t.RepoRef, "main")
	t.Enabled = !IsAgentCall(ctx) && !t.CreateDisabled
	if IsAgentCall(ctx) && (t.RepoURL != "" || t.RepoRef != "main") {
		return &ErrAgentMayNotStart{Msg: msgAgentChangesTransformationCode}
	}
	return nil
}

// agentMayChangeTransformation refuses an agent's update that enables a
// transformation counting as disabled (refuseAgentEnable) or points it at
// other code (agentcall.go).
func (s *TransformationService) agentMayChangeTransformation(ctx context.Context, customerSlug string, existing, t *Transformation) error {
	if err := s.refuseAgentEnable(ctx, customerSlug, existing, t.Enabled); err != nil {
		return err
	}
	if IsAgentCall(ctx) && (t.RepoURL != existing.RepoURL || t.RepoRef != cmp.Or(existing.RepoRef, "main")) {
		return &ErrAgentMayNotStart{Msg: msgAgentChangesTransformationCode}
	}
	return nil
}

// DeleteTransformation deletes a transformation, verifying ownership. One a
// workflow step still runs is refused (*ErrInUse), and so is one not at the
// version pre names, when set (*ErrVersionConflict).
func (s *TransformationService) DeleteTransformation(ctx context.Context, callerID core.UserID, id TransformationID, pre Precondition) error {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return fmt.Errorf("get customer: %w", err)
	}

	// Under the save lock: the import may be adding a schema to this row.
	ctx, unlock := s.Schemas.HoldSaves(ctx)
	defer unlock()
	existing, err := s.Transformations.GetTransformation(ctx, id)
	if err != nil {
		return fmt.Errorf("get transformation: %w", err)
	}
	if existing.CustomerSlug != ws.Slug {
		return ErrTransformationNotFound
	}
	if err := pre.Check("transformation", existing.Version); err != nil {
		return err
	}

	if err := s.Transformations.DeleteTransformation(ctx, id, pre); err != nil {
		if errors.Is(err, ErrResourceInUse) {
			return err // "used by workflow nightly; remove it there first"
		}
		return fmt.Errorf("delete transformation: %w", err)
	}

	// Compensation re-inserts the config under a new row id; the run
	// history is already gone (FK cascade) — same loss as a successful
	// delete, but the config survives, matching the repo state the
	// failed commit left behind.
	if err := s.commitOrCompensate(ctx, callerID, ws.Slug, "delete", id, existing.Name, func(ctx context.Context) error {
		return s.Transformations.CreateTransformation(ctx, existing)
	}); err != nil {
		return err
	}
	s.Schemas.reconcileAfterSave(ctx, ws.Slug)
	return nil
}

// TransformationDependants lists what still names a transformation of the
// caller's workspace, verifying ownership: what a delete would be refused
// for, read by the delete's own query, so a client can say so before asking.
func (s *TransformationService) TransformationDependants(ctx context.Context, callerID core.UserID, id TransformationID) ([]Dependant, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}
	t, err := s.Transformations.GetTransformation(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("get transformation: %w", err)
	}
	if t.CustomerSlug != ws.Slug {
		return nil, ErrTransformationNotFound
	}
	return s.Transformations.TransformationDependants(ctx, id)
}

// refuseAgentRunByFile refuses an agent's run of t, enabled on its row (a
// disabled one is refused for everyone), when its file on the default
// branch disables it (agent_run_files.go).
func (s *TransformationService) refuseAgentRunByFile(ctx context.Context, customerSlug string, t *Transformation) error {
	if !IsAgentCall(ctx) || s.FileStates == nil {
		return nil
	}
	st, err := s.FileStates.TransformationFileState(ctx, customerSlug, t)
	return agentRunVerdict("transformation", st, err)
}

// TriggerTransformation creates a "pending" run entry, verifying ownership.
// The worker picks it up on its next poll (same mechanism as pipelines).
func (s *TransformationService) TriggerTransformation(ctx context.Context, callerID core.UserID, id TransformationID) (*TransformationRun, error) {
	if IsAgentCall(ctx) {
		// A disable a person is saving now is seen before the run is queued.
		var unlock func()
		ctx, unlock = s.Schemas.HoldSaves(ctx)
		defer unlock()
	}
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}

	existing, err := s.Transformations.GetTransformation(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("get transformation: %w", err)
	}
	if existing.CustomerSlug != ws.Slug {
		return nil, ErrTransformationNotFound
	}
	// Unlike a pipeline, a disabled transformation is never served to the
	// worker (GetEnabledTransformations, and the worker's _should_run, agree
	// that disabled means never), so a run queued for it would wait forever.
	if !existing.Enabled {
		return nil, ErrTransformationDisabled
	}
	if err := s.refuseAgentRunByFile(ctx, ws.Slug, existing); err != nil {
		return nil, err
	}

	// Idempotency, as for pipelines and workflows: a run already waiting to
	// be picked up satisfies the trigger.
	if pending, err := s.Transformations.GetPendingTransformationRun(ctx, id); err != nil {
		return nil, fmt.Errorf("get pending transformation run: %w", err)
	} else if pending != nil {
		return pending, nil
	}

	run := &TransformationRun{
		TransformationID: id,
		Status:           "pending",
		CreatedAt:        time.Now(),
	}

	if err := s.Transformations.CreateTransformationRun(ctx, run); err != nil {
		return nil, fmt.Errorf("create transformation run: %w", err)
	}

	return run, nil
}

// GetEnabledTransformations returns all enabled transformations for a
// customer (worker-facing).
func (s *TransformationService) GetEnabledTransformations(ctx context.Context, customerSlug string) ([]Transformation, error) {
	transformations, err := s.Transformations.GetEnabledTransformations(ctx, customerSlug)
	if err != nil {
		return nil, fmt.Errorf("get enabled transformations: %w", err)
	}
	return transformations, nil
}

// ReportTransformationRun records a run result from the dlt-worker.
//
// Like ReportPipelineRun, a report carrying an id is an upsert on that id:
// one run, one identity, whether the row was created here or by the box
// worker recording the run locally first.
//
// callerSlug, when non-empty, is the tenant bound to the caller's service
// token: the reported transformation must belong to that ws. Empty
// skips the check — only possible while the internal mux runs in log mode.
func (s *TransformationService) ReportTransformationRun(ctx context.Context, callerSlug string, run *TransformationRun) error {
	if callerSlug != "" {
		t, err := s.Transformations.GetTransformation(ctx, run.TransformationID)
		if err != nil {
			return fmt.Errorf("get transformation: %w", err)
		}
		if t.CustomerSlug != callerSlug {
			return ErrTransformationNotFound
		}
	}
	if run.ID != "" {
		err := s.Transformations.UpdateTransformationRun(ctx, run)
		if errors.Is(err, ErrTransformationRunNotFound) {
			err = s.Transformations.CreateTransformationRun(ctx, run)
		}
		if errors.Is(err, ErrRunFinished) {
			// A progress report that arrived after the final one, as for
			// pipelines (ReportPipelineRun).
			return nil
		}
		if err != nil {
			return fmt.Errorf("record transformation run: %w", err)
		}
	} else {
		if err := s.Transformations.CreateTransformationRun(ctx, run); err != nil {
			return fmt.Errorf("create transformation run: %w", err)
		}
	}
	recordTransformationRun(ctx, run)
	s.notifyRun(ctx, run)
	return nil
}

// recordTransformationRun is recordPipelineRun's twin for dbt builds — same
// terminal-only rule, same reason. There is no rows counter: a dbt build's
// output is tables in the warehouse, and the worker reports no row count.
func recordTransformationRun(ctx context.Context, run *TransformationRun) {
	span := trace.SpanFromContext(ctx)
	span.SetAttributes(
		attrTransformID.String(string(run.TransformationID)),
		attrRunStatus.String(run.Status),
	)
	// "cancelled" too: a step run a workflow cancel stopped.
	if !RunFinished(run.Status) {
		return
	}

	status := metric.WithAttributes(attrRunStatus.String(run.Status))
	transformationRuns.Add(ctx, 1, status)
	if seconds, ok := runDurationSeconds(run.StartedAt, run.CompletedAt); ok {
		transformationRunDuration.Record(ctx, seconds, status)
	}
}

// notifyRun raises a best-effort in-app notification for a completed run. It
// never fails the report: notification problems are logged, not propagated.
// Each outcome is announced once per run, as for pipelines (claimOutcome).
func (s *TransformationService) notifyRun(ctx context.Context, run *TransformationRun) {
	if s.Notifications == nil && s.Alerts == nil {
		return
	}
	if run.Status != "success" && run.Status != "failed" {
		return
	}
	t, err := s.Transformations.GetTransformation(ctx, run.TransformationID)
	if err != nil {
		if s.Logger != nil {
			s.Logger.WarnContext(ctx, "notify run: get transformation", "transformation_id", run.TransformationID, "err", err)
		}
		return
	}
	// Claimed after the read, as for pipelines.
	if !s.claimOutcome(ctx, run) {
		return
	}

	title, body := transformationRunNotificationText(t.DisplayName, run)
	if run.Status == "failed" {
		s.alertRunFailure(ctx, t, run, body)
	}
	s.publishRunNotification(ctx, t, run, title, body)
}

// claimOutcome is PipelineService.claimOutcome for transformation runs.
func (s *TransformationService) claimOutcome(ctx context.Context, run *TransformationRun) bool {
	if run.ID == "" {
		return true
	}
	claim := s.Transformations.ClaimTransformationRunSuccess
	if run.Status == "failed" {
		claim = s.Transformations.ClaimTransformationRunFailure
	}
	first, err := claim(ctx, run.ID)
	if err != nil {
		if s.Logger != nil {
			s.Logger.WarnContext(ctx, "notify run: claim "+run.Status, "transformation_id", run.TransformationID, "run_id", run.ID, "err", err)
		}
		return true
	}
	return first
}

// publishRunNotification raises the in-app notification for a completed run.
func (s *TransformationService) publishRunNotification(ctx context.Context, t *Transformation, run *TransformationRun, title, body string) {
	if s.Notifications == nil {
		return
	}
	n := Notification{
		CustomerSlug: t.CustomerSlug,
		Type:         "transformation_run",
		Title:        title,
		Body:         body,
		// The Console deep-links ?transformation=<id> to its run history,
		// as ?pipeline=<id> does for a failed pipeline run.
		Link: transformationLink(t.ID),
	}
	if err := s.Notifications.Notify(ctx, n); err != nil && s.Logger != nil {
		s.Logger.WarnContext(ctx, "notify run: publish", "transformation_id", run.TransformationID, "err", err)
	}
}

// alertRunFailure sends the best-effort out-of-band alerts for a failed run;
// errText is the notification's body (the error, or the failed counts).
func (s *TransformationService) alertRunFailure(ctx context.Context, t *Transformation, run *TransformationRun, errText string) {
	if s.Alerts == nil {
		return
	}
	f := RunFailure{
		CustomerSlug: t.CustomerSlug,
		Kind:         RunKindTransformation,
		ID:           string(t.ID),
		Name:         t.Name,
		DisplayName:  t.DisplayName,
		RunID:        run.ID,
		Error:        errText,
		Link:         transformationLink(t.ID),
		FailedAt:     runEnd(run.CompletedAt),
	}
	if err := s.Alerts.AlertRunFailure(ctx, f); err != nil && s.Logger != nil {
		s.Logger.WarnContext(ctx, "notify run: failure alert", "transformation_id", run.TransformationID, "err", err)
	}
}

// transformationLink is the Console path of one transformation's run
// history. Notification links are paths ("/pipelines?pipeline=<id>"); the
// Console still accepts a bare route name from older rows.
func transformationLink(id TransformationID) string {
	return "/transformations?transformation=" + url.QueryEscape(string(id))
}

// transformationRunNotificationText builds the notification title and body for a
// completed transformation run.
func transformationRunNotificationText(name string, run *TransformationRun) (title, body string) {
	title = fmt.Sprintf("Transformation %q succeeded", name)
	if run.Status == "failed" {
		title = fmt.Sprintf("Transformation %q failed", name)
		body = run.ErrorMessage
		if body == "" && run.ModelsFailed+run.TestsFailed > 0 {
			body = fmt.Sprintf("%d models and %d tests failed.", run.ModelsFailed, run.TestsFailed)
		}
	} else if run.ModelsTotal > 0 {
		body = fmt.Sprintf("Built %d models, %d tests passed.", run.ModelsTotal, run.TestsTotal-run.TestsFailed)
	}
	return title, body
}
