package workspace

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/fairtier/workspace-api/core"
)

// PipelineID is a strongly-typed identifier for pipelines (UUID).
type PipelineID string

func (id PipelineID) String() string { return string(id) }

// Pipeline represents a dlt data-loading pipeline configuration.
type Pipeline struct {
	ID           PipelineID
	CustomerSlug string
	// Name is the pipeline's name (the API's slug): a lowercase DNS label,
	// unique per workspace and fixed at create (pipeline_name.go). It is the
	// path of the pipeline's files in the box repo.
	Name string
	// DisplayName is what the Console shows and renames; unique per workspace
	// (as the name was before migration 000015).
	DisplayName string
	// DltName is the name dlt knows the pipeline by: its working directory,
	// the load state it restores from the lake (incremental cursors included)
	// and, for a source without a schema of its own, the schema. Fixed when
	// the pipeline is created (Postgres names a new one after its id, see
	// migration 000013) and never changed, so a rename keeps all of that and
	// the display name needs to be nothing dlt can use. Not editable.
	DltName           string
	SourceType        string
	SourceConfig      json.RawMessage
	SourceCredentials json.RawMessage
	DatasetName       string
	Schedule          string
	WriteDisposition  string
	MergeStrategy     string
	Enabled           bool
	// CredentialsExternal marks the pipeline's .credentials.age file as
	// managed outside the Console (an out-of-band edit in the box repo the
	// central plane cannot decrypt). The mirror leaves the file alone until
	// the next Console credential edit reclaims ownership (Phase 2B).
	CredentialsExternal bool
	// CredentialsExternalSHA is the blob SHA of the box-managed
	// .credentials.age file as the adopt pass last saw it ("" while the file
	// is the workspace's own): those credentials live only in git, so this is
	// what moves the version when they change.
	CredentialsExternalSHA string
	// DestinationUnverified marks a definition created by the import pass
	// from a file in the box repo: its destination is the file's, not one
	// credentials were entered for, so the poll serves no
	// CredentialDestination for it until credentials are entered in the
	// Console (CredentialsEntered on an update clears it).
	DestinationUnverified bool
	// UnresolvedConnection is the connection the pipeline's file names when
	// the workspace has no connection of that name ("needs connection"): the
	// import pass took the file anyway, and the pipeline runs from its
	// .credentials.age file. The mirror renders it as the file's
	// connection: line, so the file keeps it; a connection the pipeline does
	// use is oauth.connection_id in its credentials, never this. Written only
	// by the import pass and SetPipelineUnresolvedConnection, like
	// CredentialsExternal (pipelineconnection.go).
	UnresolvedConnection string
	// ConnectionID is the workspace connection the pipeline's Google
	// credentials use (pipelines.connection_id), "" for none: read on every
	// read, list included, and safe to show (a reference, not credential
	// material; an editor that cannot show which account is attached cannot
	// offer to detach it). The column is the source of truth: a read gives
	// SourceCredentials the reference it names (CredentialsWithConnection),
	// whatever the stored credentials' own copy says, and a write stores the
	// reference SourceCredentials carry (CredentialConnectionRef) in it, a
	// reference to a connection the workspace does not have as "". Since
	// 0.67 the stored credentials keep no copy of it (StoredCredentials).
	ConnectionID string
	// ConnectionName is the name (slug) of the connection ConnectionID
	// names, "" with it: read with it.
	ConnectionName string
	// AttachConnection is transient: the name of the connection a create or
	// update attaches (the API's connection_slug), in place of credentials
	// naming it by id (attachConnectionByName).
	AttachConnection string
	// CreateDisabled is transient: CreatePipeline starts the pipeline
	// disabled (the API's enabled: false on create). Without it a person's
	// pipeline starts enabled; an agent's starts disabled either way.
	CreateDisabled bool
	// fileConnection is transient: the connection: line of the file the
	// pipeline was read from (pipelineFromFile).
	fileConnection string
	// CredentialsEntered is transient: an update that carries credentials
	// typed in this request.
	CredentialsEntered bool
	CreatedAt          time.Time
	UpdatedAt          time.Time
	// Version moves on every change to the pipeline (resource_version.go).
	Version int64
	// IfVersion is transient: the version an update was made against, checked
	// by the store's write (the zero value checks nothing).
	IfVersion Precondition
	// ArchivedAt is when the pipeline was deleted, nil while it is live. An
	// archived pipeline keeps its row and run history; it is never served to
	// the worker or rendered to the box repo, its name and display name are
	// free for a new pipeline, and its dlt_name stays reserved: a file that
	// comes back carrying it un-archives the row (pipelinemirror_restore.go).
	ArchivedAt *time.Time
	// RepoFile is what the adopt pass last made of the resource's file in the
	// box repo (read surfaces only; RepoFiles on the service fills it).
	RepoFile RepoFileState

	// Transient fields set by GetEnabledPipelines.
	TriggerNow   bool
	PendingRunID string
	LastRunAt    *time.Time // Last successful run time (nil if never run)
	// CredentialDestination is where the saved definition sends its
	// credentials (pollDestination: destinationBinding as JSON, or only the
	// source type for a type with no binding; nil for a bound type whose
	// destination cannot be read). Served whether or not the credentials are, so the worker can
	// check a .credentials.age file that carries no binding of its own, or
	// an older one replayed from the repository's history.
	CredentialDestination json.RawMessage

	// Transient fields set by ListPipelinesByCustomer / GetPipeline: the most
	// recent run regardless of status, for the list view.
	LastRunTime   *time.Time
	LastRunStatus string
	// LastRunWarnings are that run's warnings (PipelineRun.Warnings).
	LastRunWarnings []RunWarning
}

// PipelineRun records the result of a single pipeline execution.
type PipelineRun struct {
	ID           string
	PipelineID   PipelineID
	Status       string // "pending", "running", "success", "failed"
	StartedAt    *time.Time
	CompletedAt  *time.Time
	RowsLoaded   int64
	ErrorMessage string
	CreatedAt    time.Time
	// Warnings are what the run noticed without failing: a result that may
	// be incomplete. Never nil once read back; empty for a clean run.
	Warnings []RunWarning
	// PipelineDltName is transient: the dlt_name a worker's report named the
	// pipeline by, resolved into PipelineID (or checked against it) by
	// ReportPipelineRun.
	PipelineDltName string
}

// RunWarning is one warning of a pipeline run. Code is a stable snake_case
// identifier ("paginator_fallback"), Message the worker's English text and
// Params the values the code's description refers to ({"resource": "users"}).
type RunWarning struct {
	Code    string            `json:"code"`
	Message string            `json:"message"`
	Params  map[string]string `json:"params,omitempty"`
}

// PipelineRepository persists pipeline configurations and run results.
//
// Every read and write but the ones that say so sees live pipelines only: an
// archived pipeline is ErrPipelineNotFound to GetPipeline, UpdatePipeline and
// the rest, as a deleted row used to be.
type PipelineRepository interface {
	CreatePipeline(ctx context.Context, p *Pipeline) error
	GetPipeline(ctx context.Context, id PipelineID) (*Pipeline, error)
	// GetPipelineIncludingArchived returns a pipeline by id whether it is
	// live or archived (ArchivedAt says which).
	GetPipelineIncludingArchived(ctx context.Context, id PipelineID) (*Pipeline, error)
	// GetPipelineByName returns a workspace's live pipeline by its name
	// (slug); ErrPipelineNotFound when there is none.
	GetPipelineByName(ctx context.Context, customerSlug, name string) (*Pipeline, error)
	// GetPipelineByDltName returns a workspace's pipeline by its dlt_name,
	// live or archived (a dlt_name stays reserved while its row is archived,
	// so there is at most one); ErrPipelineNotFound when there is none.
	GetPipelineByDltName(ctx context.Context, customerSlug, dltName string) (*Pipeline, error)
	ListPipelinesByCustomer(ctx context.Context, customerSlug string) ([]Pipeline, error)
	// ListArchivedPipelinesByCustomer returns the archived pipelines, the
	// most recently archived first.
	ListArchivedPipelinesByCustomer(ctx context.Context, customerSlug string) ([]Pipeline, error)
	UpdatePipeline(ctx context.Context, p *Pipeline) error
	// SetPipelineEnabled sets only a live pipeline's enabled flag (and
	// updated_at) and returns the version it moved to; ErrPipelineNotFound
	// for no live row, *ErrVersionConflict when pre names another version.
	SetPipelineEnabled(ctx context.Context, id PipelineID, enabled bool, at time.Time, pre Precondition) (int64, error)
	// DeletePipeline removes a row for real, run history included: a
	// create's compensation only. A user's delete is ArchivePipeline.
	DeletePipeline(ctx context.Context, id PipelineID) error

	// ArchivePipeline archives a live pipeline: the row and its run history
	// stay, a pending run fails, and its render bookkeeping goes, so the next
	// converge deletes its files. A pipeline a workflow step or a
	// transformation's trigger names is refused with *ErrInUse, checked in
	// the archive's own transaction. ErrPipelineNotFound when no live
	// pipeline has the id. The service's delete and the adopt pass (a file
	// deleted in git) call it under HoldSaves.
	ArchivePipeline(ctx context.Context, id PipelineID, at time.Time, pre Precondition) error
	// PipelineDependants lists what still names a pipeline (workflows with a
	// step that runs it, transformations triggered after it), by the same
	// query ArchivePipeline refuses on; empty for none.
	PipelineDependants(ctx context.Context, id PipelineID) ([]Dependant, error)
	// UnarchivePipeline makes an archived pipeline live again with p's name
	// and definition, keeping its id, dlt_name and history.
	// ErrPipelineAlreadyExists when a live pipeline has the name or display
	// name; ErrPipelineNotFound when the row is not archived.
	UnarchivePipeline(ctx context.Context, p *Pipeline) error
	// MovePipeline gives a live pipeline p's name and definition: the file
	// it is defined by moved to another path, carrying its dlt_name.
	MovePipeline(ctx context.Context, p *Pipeline) error
	// PurgePipeline deletes an archived pipeline for real, history included.
	// ErrPipelineNotFound when the row is not archived.
	PurgePipeline(ctx context.Context, id PipelineID, pre Precondition) error

	// GetEnabledPipelines returns the pipelines the worker should act on: every
	// enabled pipeline, plus any disabled one with a pending (manually
	// triggered) run (worker-facing).
	GetEnabledPipelines(ctx context.Context, customerSlug string) ([]Pipeline, error)

	CreatePipelineRun(ctx context.Context, run *PipelineRun) error
	// UpdatePipelineRun is ErrPipelineRunNotFound for a run the pipeline
	// has no row of, and ErrRunFinished (nothing written) for a pending or
	// running report of a run already finished.
	UpdatePipelineRun(ctx context.Context, run *PipelineRun) error
	ListRecentRuns(ctx context.Context, pipelineID PipelineID, limit int) ([]PipelineRun, error)
	// ClaimPipelineRunFailure marks a failed run's failure as announced and
	// reports whether this call was the one that marked it: true at most
	// once per run, false when the run is not failed or was claimed before.
	// The failure is announced (notification, alerts) only on true, so a
	// sweep and a late report, or a repeated report, announce it once.
	ClaimPipelineRunFailure(ctx context.Context, runID string) (bool, error)
	// ClaimPipelineRunSuccess is ClaimPipelineRunFailure for a run's
	// success: a success reported twice (a report resent because its answer
	// was lost) is announced once. A run whose failure was announced (the
	// sweep's guess) still announces its real success: each outcome is
	// claimed on its own.
	ClaimPipelineRunSuccess(ctx context.Context, runID string) (bool, error)

	// GetActiveRun returns the run already in flight for a pipeline — the
	// oldest pending one, else the oldest running one — or (nil, nil) when
	// the pipeline is idle. Used to keep manual triggers idempotent.
	GetActiveRun(ctx context.Context, pipelineID PipelineID) (*PipelineRun, error)
}

// PipelineMirrorer mirrors a customer's pipeline definitions into the box's
// pipelines repo (pipelines-as-files Phase 1). Implemented by PipelineMirror.
// author attributes the resulting commits to the acting Console user; nil
// keeps the platform attribution (platform-initiated syncs).
type PipelineMirrorer interface {
	SyncCustomer(ctx context.Context, customerSlug string, author *CommitAuthor) error
}

// PipelineVersioner reads a pipeline's history out of the mirrored box repo
// (git-centric gaps #2). Implemented by PipelineMirror.
type PipelineVersioner interface {
	ListVersions(ctx context.Context, customerSlug string, id PipelineID) ([]PipelineVersion, error)
	VersionAt(ctx context.Context, customerSlug string, id PipelineID, sha string) (*Pipeline, error)
}

// PipelineCredentialOwnershipStore flips a pipeline's credential ownership
// between the Console and the box repo (Phase 2B adopt-on-drift): marking a
// pipeline external stops the mirror re-rendering its .age file; the render
// row delete is the reclaim half — with the row gone, the next converge
// overwrites the foreign file with freshly provided Console credentials.
type PipelineCredentialOwnershipStore interface {
	// SetPipelineCredentialsExternal sets the flag and, with it, the blob
	// SHA of the box-managed .credentials.age file (CredentialsExternalSHA;
	// "" when clearing the flag): a new SHA on an external pipeline moves its
	// version.
	SetPipelineCredentialsExternal(ctx context.Context, id PipelineID, external bool, blobSHA string) error
	DeletePipelineCredentialRender(ctx context.Context, id PipelineID) error
	// SetPipelineUnresolvedConnection records (or, with "", clears) the
	// connection a pipeline's file names that the workspace does not have
	// (Pipeline.UnresolvedConnection).
	SetPipelineUnresolvedConnection(ctx context.Context, id PipelineID, name string) error
}

// PipelineService orchestrates pipeline CRUD and run reporting.
type PipelineService struct {
	Workspaces Resolver
	Pipelines  PipelineRepository
	// Notifications, when set, raises an in-app notification on each completed
	// run reported by the worker. Optional (nil = no notifications).
	Notifications Notifier
	// Alerts, when set, sends an email on a failed run. Optional (nil = disabled).
	Alerts FailureAlerter
	// Mirror, when set, writes definitions to the box's pipelines repo on the
	// request path: create/update/delete converge the repo synchronously, and
	// a failed commit hard-fails the save with the row compensated back. The
	// repo is the source of truth; the row is a cache over it.
	//
	// The legacy async dual-write (row-is-truth, best-effort mirror behind a
	// PIPELINES_GIT_PRIMARY lever) was retired with the pipelines-as-files
	// Phase 2.5 cleanup — with it went the dispatcher whose retry was
	// in-memory, and the "a restart drops pending mirror work" hole that a
	// durable outbox was once meant to close. A save now either commits or
	// fails in front of the user.
	Mirror PipelineMirrorer
	// Users resolves the acting user so mirrored commits carry them as git
	// author. Optional: nil keeps the plain platform attribution.
	Users UserReader
	// Versions surfaces the mirrored repo's per-pipeline history for the
	// Console (implemented by PipelineMirror). Optional: nil means version
	// history is unavailable (mirror not wired).
	Versions PipelineVersioner
	// Ownership, when set, lets a Console credential edit reclaim a pipeline
	// whose .age file went externally-managed (Phase 2B). Optional.
	Ownership PipelineCredentialOwnershipStore
	// GoogleOAuth resolves "Sign in with Google" grants into stored refresh
	// tokens on pipeline create/update. Nil disables the OAuth path: a
	// google_sheets pipeline can then only be created with a service account.
	GoogleOAuth GoogleOAuthGrantStore
	// OAuthClients resolves the CUSTOMER's own Google OAuth app, whose
	// client_id/client_secret are injected into google_sheets OAuth credentials
	// at serve time (GetEnabledPipelines) so the worker can refresh access
	// tokens. Per customer rather than one shared app because the pair travels
	// with the credential onto the customer's own machine. Nil = no injection.
	OAuthClients OAuthClientStore
	// Connections resolves workspace-level Connection references
	// (oauth.connection_id) into their stored refresh tokens at serve time,
	// and validates the reference on create/update. Nil = connection
	// references are rejected on save and left unresolved on serve.
	Connections ConnectionStore
	// StripPollCredentials removes source_credentials from the worker-facing
	// GetEnabledPipelines response (pipelines-as-files Phase 3 kill-switch,
	// env POLL_SOURCE_CREDENTIALS=off) — flip only once the fleet's workers
	// decrypt pipelines/<name>.credentials.age from their checkouts. Strips
	// row-backed pipelines ONLY: synthesized file_upload pipelines keep
	// their injected storage credentials (those are not source_credentials
	// rows and are never rendered as .age files).
	StripPollCredentials bool
	// Transformations, when set, refuses a dataset that a transformation
	// lists among its schemas (transformation_schemas.go). Optional.
	Transformations TransformationLister
	// Schemas refuses a dataset made for transformations and is told about
	// saves (transformation_schemas.go). Nil: neither.
	Schemas *TransformationSchemas
	// FileStates reads a pipeline's file on the default branch for an
	// agent's trigger (agent_run_files.go). Nil: the row decides alone (no
	// box repo).
	FileStates PipelineFileStates
	// Members says who administers the workspace: only an administrator may
	// purge an archived pipeline. Nil refuses every purge as unavailable.
	Members MemberDirectory
	// RepoFiles fills the read surfaces' RepoFile from the render
	// bookkeeping: a refused commit, a held or refused deletion. Nil leaves
	// it empty.
	RepoFiles PipelineDefinitionRenderReader
	Logger    *slog.Logger
}

// validateSave is validateDefinition plus the checks that need the
// workspace's other definitions.
func (s *PipelineService) validateSave(ctx context.Context, customerSlug string, p *Pipeline, currentDataset string) error {
	if err := validateDefinition(p, currentDataset); err != nil {
		return err
	}
	return s.checkDatasetFree(ctx, customerSlug, p, currentDataset)
}

// checkDatasetFree refuses a dataset a transformation writes to. Only a
// dataset the pipeline doesn't already have is checked, so that a pipeline
// caught in such a clash can still be paused or renamed.
func (s *PipelineService) checkDatasetFree(ctx context.Context, customerSlug string, p *Pipeline, currentDataset string) error {
	if dltDatasetFolder(p.DatasetName) == dltDatasetFolder(currentDataset) {
		return nil
	}
	if s.Transformations != nil {
		transformations, err := s.Transformations.ListTransformationsByCustomer(ctx, customerSlug)
		if err != nil {
			return fmt.Errorf("list transformations: %w", err)
		}
		if msg := datasetTransformationConflict(p.DatasetName, transformations); msg != "" {
			return &ErrInvalidSourceConfig{Field: datasetNameField, Msg: msg}
		}
	}
	msg, err := s.Schemas.DatasetReserved(ctx, customerSlug, p.DatasetName)
	if err != nil {
		return err
	}
	if msg != "" {
		return &ErrInvalidSourceConfig{Field: datasetNameField, Msg: msg}
	}
	return nil
}

// CreatePipeline creates a new pipeline for the caller's ws.
func (s *PipelineService) CreatePipeline(ctx context.Context, callerID core.UserID, p *Pipeline) (*Pipeline, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}

	p.CustomerSlug = ws.Slug
	now := time.Now()
	p.CreatedAt = now
	p.UpdatedAt = now
	// An agent's pipeline starts disabled (agentcall.go), and so does one
	// the caller asks for disabled.
	p.Enabled = !IsAgentCall(ctx) && !p.CreateDisabled

	// Check and write under one lock with transformation saves, so that a
	// dataset and a schema of the same name can't both pass.
	ctx, unlock := s.Schemas.HoldSaves(ctx)
	defer unlock()
	if err := s.namePipeline(ctx, ws.Slug, p); err != nil {
		return nil, err
	}
	if err := s.attachConnectionByName(ctx, ws.Slug, p, false); err != nil {
		return nil, err
	}
	if err := s.validateSave(ctx, ws.Slug, p, ""); err != nil {
		return nil, err
	}
	if err := s.prepareNewSource(ctx, ws.Slug, p); err != nil {
		return nil, err
	}

	if err := s.Pipelines.CreatePipeline(ctx, p); err != nil {
		return nil, fmt.Errorf("create pipeline: %w", err)
	}

	if err := s.commitOrCompensate(ctx, callerID, ws.Slug, "create", p.ID, p.Name, func(ctx context.Context) error {
		return s.Pipelines.DeletePipeline(ctx, p.ID)
	}); err != nil {
		return nil, err
	}
	s.Schemas.reconcileAfterSave(ctx, ws.Slug)
	return s.savedPipeline(ctx, p.ID)
}

// savedPipeline is a save's answer: the pipeline as stored, read back the way
// GetPipeline reads it (pipelineDetail), still under the saves hold, so that
// every write answers with what a read then shows. The save is done when it
// is called; a failed read says so.
func (s *PipelineService) savedPipeline(ctx context.Context, id PipelineID) (*Pipeline, error) {
	p, err := s.Pipelines.GetPipeline(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("pipeline saved, but reading it back failed: %w", err)
	}
	if _, err := s.pipelineDetail(ctx, p); err != nil {
		return nil, fmt.Errorf("pipeline saved, but reading it back failed: %w", err)
	}
	return p, nil
}

// pipelineDetail completes a pipeline read from the store into what every
// single-pipeline read answers (GetPipeline, GetPipelineByName, a save's
// answer): its file's state in git, and the last-run fields the list view
// shows, from its most recent run. It returns the recent runs.
func (s *PipelineService) pipelineDetail(ctx context.Context, p *Pipeline) ([]PipelineRun, error) {
	if err := s.withRepoFile(ctx, p); err != nil {
		return nil, err
	}
	runs, err := s.Pipelines.ListRecentRuns(ctx, p.ID, 10)
	if err != nil {
		return nil, fmt.Errorf("list recent runs: %w", err)
	}
	if len(runs) > 0 {
		latest := runs[0]
		p.LastRunStatus = latest.Status
		p.LastRunWarnings = latest.Warnings
		if latest.StartedAt != nil {
			p.LastRunTime = latest.StartedAt
		} else {
			p.LastRunTime = &latest.CreatedAt
		}
	}
	return runs, nil
}

// prepareNewSource fills in what a new pipeline's source needs before its
// row is written: the default SQL backend, the credentials as stored, and the
// Google OAuth grant swapped for its token.
func (s *PipelineService) prepareNewSource(ctx context.Context, customerSlug string, p *Pipeline) error {
	if p.SourceType == "sql_database" {
		cfg, err := defaultSQLDatabaseBackend(p.SourceConfig)
		if err != nil {
			return err
		}
		p.SourceConfig = cfg
	}
	creds, err := resolveSourceCredentials(credentialRequest{
		sourceType: p.SourceType,
		config:     p.SourceConfig,
		entered:    p.SourceCredentials,
	})
	if err != nil {
		return err
	}
	p.SourceCredentials = creds
	return s.swapGoogleOAuthGrant(ctx, customerSlug, p)
}

// namePipeline settles a new pipeline's name and display name. A name given is
// checked; none is derived from the display name and made free with -2, -3 …
// (the unique constraint still decides a race). An empty display name is the
// name.
func (s *PipelineService) namePipeline(ctx context.Context, customerSlug string, p *Pipeline) error {
	if p.Name != "" {
		if !ValidPipelineName(p.Name) {
			return invalidPipelineName(p.Name)
		}
	} else {
		existing, err := s.Pipelines.ListPipelinesByCustomer(ctx, customerSlug)
		if err != nil {
			return fmt.Errorf("list pipelines: %w", err)
		}
		taken := make(map[string]bool, len(existing))
		for _, e := range existing {
			taken[e.Name] = true
		}
		base := DerivePipelineName(p.DisplayName)
		if base == "" {
			base = "pipeline"
		}
		p.Name = freePipelineName(base, func(n string) bool { return taken[n] })
	}
	if p.DisplayName == "" {
		p.DisplayName = p.Name
	}
	return nil
}

// gitPrimarySyncTimeout bounds the synchronous request-path converge in
// git-first mode. Generous enough for a render + a few contents-API commits,
// short enough that a dead box yields a clear error, not a gateway timeout.
const gitPrimarySyncTimeout = 20 * time.Second

// commitMirror converges the box repo on the request path (git-first mode).
// Out-of-scope customers (shared substrate, no deposited credential) are a
// silent no-op inside SyncCustomer, exactly as in dispatcher mode.
func (s *PipelineService) commitMirror(ctx context.Context, callerID core.UserID, customerSlug string) error {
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
func (s *PipelineService) commitOrCompensate(ctx context.Context, callerID core.UserID, customerSlug, op string, id PipelineID, name string, compensate func(context.Context) error) error {
	// The saved pipeline is newer intent than a commit to its file: the adopt
	// pass the converge runs first leaves it to the converge.
	ctx = withSavedResource(ctx, planePipelines, string(id), name)
	err := s.commitMirror(ctx, callerID, customerSlug)
	if err == nil {
		return nil
	}
	if compErr := compensate(ctx); compErr != nil {
		s.Logger.ErrorContext(ctx, "git-first "+op+": failed to compensate cache row after mirror failure; converge will heal", "pipeline", id, "error", compErr)
	}
	return err
}

// swapGoogleOAuthGrant redeems a "Sign in with Google" grant referenced in a
// Google-backed pipeline's credentials, replacing {"oauth":{"grant_id":…}} with
// the stored {"oauth":{"refresh_token":…,"email":…}}. No-op for service-account
// or already-stored credentials. The grant is consumed (one-time use) and its
// tenant is checked against customerSlug.
//
// Serves google_sheets and duckdb/gdrive alike: both carry the credential
// under the same "oauth" member, so one Google sign-in feeds either.
func (s *PipelineService) swapGoogleOAuthGrant(ctx context.Context, customerSlug string, p *Pipeline) error {
	// A connection reference is stored as-is (resolved at serve/render time so
	// it follows the connection's lifecycle), but it must exist, belong to
	// this tenant, and carry the authorization this source actually needs —
	// otherwise the save would only defer the failure to a run.
	if connID, ok := googleConnectionRef(p.SourceType, p.SourceCredentials); ok {
		return s.checkGoogleConnection(ctx, customerSlug, p.SourceType, connID)
	}

	grantID, ok := googleGrantID(p.SourceType, p.SourceCredentials)
	if !ok {
		return nil
	}
	if s.GoogleOAuth == nil {
		return &ErrInvalidSourceCredentials{Field: "oauth", Msg: p.SourceType + ": Sign in with Google is not enabled on this server"}
	}
	grant, err := s.GoogleOAuth.ConsumeGoogleOAuthGrant(ctx, grantID, customerSlug)
	if err != nil {
		if errors.Is(err, ErrOAuthGrantNotFound) {
			return &ErrInvalidSourceCredentials{Field: "oauth", Msg: p.SourceType + ": the Google sign-in expired or was already used; please reconnect"}
		}
		return fmt.Errorf("consume oauth grant: %w", err)
	}
	stored, err := storedGoogleOAuthCreds(p.SourceType, p.SourceCredentials, grant.RefreshToken, grant.Email, grant.ClientID)
	if err != nil {
		return fmt.Errorf("build oauth credentials: %w", err)
	}
	p.SourceCredentials = stored
	return nil
}

// checkGoogleConnection validates a connection-referencing credential at save
// time: the connection exists, belongs to this tenant, and was granted the
// scope this source type needs.
//
// The scope check is the difference between a message on the screen the user
// is looking at and a 403 inside a scheduled run on the box, hours later, in a
// log they have no reason to open. It is also why the connection records what
// its consent granted at all — see Connection.HasGoogleScope for why an
// unrecorded scope set has to read as "unknown" and pass.
func (s *PipelineService) checkGoogleConnection(ctx context.Context, customerSlug, sourceType, connID string) error {
	if s.Connections == nil {
		return &ErrInvalidSourceCredentials{Field: "oauth", Msg: sourceType + ": connections are not enabled on this server"}
	}
	conn, err := s.Connections.GetConnection(ctx, customerSlug, connID)
	if err != nil {
		if errors.Is(err, ErrConnectionNotFound) {
			return &ErrInvalidSourceCredentials{Field: "oauth", Msg: sourceType + ": the referenced Google connection does not exist; reconnect in Integrations"}
		}
		return fmt.Errorf("resolve connection: %w", err)
	}
	if scope := googleScopeRequired(sourceType); scope != "" && !conn.HasGoogleScope(scope) {
		return &ErrInvalidSourceCredentials{Field: "oauth", Msg: sourceType + ": this Google account is not authorized for Google Drive; reconnect it and allow Drive access"}
	}
	return nil
}

// ListPipelines returns all pipelines for the caller's ws.
func (s *PipelineService) ListPipelines(ctx context.Context, callerID core.UserID) ([]Pipeline, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}

	pipelines, err := s.Pipelines.ListPipelinesByCustomer(ctx, ws.Slug)
	if err != nil {
		return nil, fmt.Errorf("list pipelines: %w", err)
	}
	if err := withPipelineRepoFiles(ctx, s.RepoFiles, ws.Slug, pipelines); err != nil {
		return nil, err
	}
	return pipelines, nil
}

// ListArchivedPipelines returns the caller's workspace's archived pipelines,
// the most recently archived first.
func (s *PipelineService) ListArchivedPipelines(ctx context.Context, callerID core.UserID) ([]Pipeline, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}
	pipelines, err := s.Pipelines.ListArchivedPipelinesByCustomer(ctx, ws.Slug)
	if err != nil {
		return nil, fmt.Errorf("list archived pipelines: %w", err)
	}
	return pipelines, nil
}

// GetPipeline returns a pipeline by ID, live or archived, verifying
// ownership: an archived pipeline stays readable, with its run history.
func (s *PipelineService) GetPipeline(ctx context.Context, callerID core.UserID, id PipelineID) (*Pipeline, []PipelineRun, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, nil, fmt.Errorf("get customer: %w", err)
	}

	pipeline, err := s.Pipelines.GetPipelineIncludingArchived(ctx, id)
	if err != nil {
		return nil, nil, fmt.Errorf("get pipeline: %w", err)
	}
	if pipeline.CustomerSlug != ws.Slug {
		return nil, nil, ErrPipelineNotFound
	}
	runs, err := s.pipelineDetail(ctx, pipeline)
	if err != nil {
		return nil, nil, err
	}
	return pipeline, runs, nil
}

// PipelineRunReader reads one pipeline run by id, whatever its pipeline.
type PipelineRunReader interface {
	GetPipelineRun(ctx context.Context, id string) (*PipelineRun, error)
}

// GetPipelineRun returns one run of a pipeline of the caller's workspace by
// its id (a workflow step's link to its run): a run of an archived pipeline
// too. Another workspace's run is ErrPipelineRunNotFound, as a missing one.
func (s *PipelineService) GetPipelineRun(ctx context.Context, callerID core.UserID, runID string) (*PipelineRun, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}
	reader, ok := s.Pipelines.(PipelineRunReader)
	if _, perr := uuid.Parse(runID); perr != nil || !ok {
		return nil, ErrPipelineRunNotFound
	}
	run, err := reader.GetPipelineRun(ctx, runID)
	if err != nil {
		return nil, fmt.Errorf("get pipeline run: %w", err)
	}
	pipeline, err := s.Pipelines.GetPipelineIncludingArchived(ctx, run.PipelineID)
	if errors.Is(err, ErrPipelineNotFound) {
		return nil, ErrPipelineRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get pipeline: %w", err)
	}
	if pipeline.CustomerSlug != ws.Slug {
		return nil, ErrPipelineRunNotFound
	}
	return run, nil
}

// GetPipelineByName returns the caller's workspace's pipeline by its name
// (slug), with its recent runs.
func (s *PipelineService) GetPipelineByName(ctx context.Context, callerID core.UserID, name string) (*Pipeline, []PipelineRun, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, nil, fmt.Errorf("get customer: %w", err)
	}
	if !ValidPipelineName(name) {
		return nil, nil, ErrPipelineNotFound
	}
	pipeline, err := s.Pipelines.GetPipelineByName(ctx, ws.Slug, name)
	if err != nil {
		return nil, nil, fmt.Errorf("get pipeline: %w", err)
	}
	runs, err := s.pipelineDetail(ctx, pipeline)
	if err != nil {
		return nil, nil, err
	}
	return pipeline, runs, nil
}

// withRepoFile fills p.RepoFile (RepoFiles).
func (s *PipelineService) withRepoFile(ctx context.Context, p *Pipeline) error {
	one := []Pipeline{*p}
	if err := withPipelineRepoFiles(ctx, s.RepoFiles, p.CustomerSlug, one); err != nil {
		return err
	}
	p.RepoFile = one[0].RepoFile
	return nil
}

// UpdateOption tunes a pipeline save.
type UpdateOption func(*updateOptions)

type updateOptions struct{ clearCredentials bool }

// ClearCredentials makes the save DROP the pipeline's stored source
// credentials rather than preserve them.
//
// It exists because empty source credentials on an update already mean "keep
// existing" — the right default for a write-only field the editor cannot show
// back — which leaves no way at all to say "detach". Without an explicit
// signal a pipeline referencing a workspace Connection can never let go of
// it, so the connection's in-use guard can never be satisfied and the
// connection can never be deleted: the customer is stuck with an unusable
// pipeline AND an undeletable connection.
func ClearCredentials() UpdateOption {
	return func(o *updateOptions) { o.clearCredentials = true }
}

func newUpdateOptions(opts []UpdateOption) updateOptions {
	var o updateOptions
	for _, fn := range opts {
		fn(&o)
	}
	return o
}

// validateDefinition checks the non-secret half of a pipeline being saved.
// currentDataset is the dataset name it already has, "" for a new pipeline.
func validateDefinition(p *Pipeline, currentDataset string) error {
	if err := validatePipelineDisplayName(p.DisplayName); err != nil {
		return err
	}
	if err := validateNewDatasetName(p.DatasetName, currentDataset); err != nil {
		return err
	}
	p.Schedule = trimSchedule(p.Schedule)
	if err := validatePipelineSchedule(p.Schedule); err != nil {
		return err
	}
	if err := validatePipelineSourceConfig(p); err != nil {
		return err
	}
	return checkPipelineDocument(p)
}

// trimSchedule drops the spaces and tabs around a schedule, as a workflow's
// are (ValidateWorkflowDefinition): the schema's pattern takes them, so a
// blank schedule is no schedule.
func trimSchedule(s string) string { return strings.Trim(s, " \t") }

// validatePipelineSchedule holds a pipeline's schedule to the rule a
// workflow's has (ValidateCronSchedule): empty, or five cron fields of "*",
// values, ranges, lists and steps. The published schema carries it as a
// pattern, all but a range that runs backwards; every write path runs this
// too, the API's saves and the adopt, import and move of a file.
func validatePipelineSchedule(schedule string) error {
	if err := ValidateCronSchedule(trimSchedule(schedule)); err != nil {
		return &ErrInvalidSourceConfig{Field: "schedule", Msg: err.Error()}
	}
	return nil
}

// validatePipelineDisplayName holds the display name a save stores to the
// rule every resource's has (displayNameProblem): an update that keeps a name
// saved before the rule must fix it.
func validatePipelineDisplayName(name string) error {
	if msg := displayNameProblem(name); msg != "" {
		return &ErrInvalidSourceConfig{Field: displayNameField, Msg: msg}
	}
	return nil
}

// validateUpdate is validateSave for an update, which then carries over the
// stored sql_database backend when the new config names none.
func (s *PipelineService) validateUpdate(ctx context.Context, customerSlug string, p, existing *Pipeline) error {
	if err := s.validateSave(ctx, customerSlug, p, existing.DatasetName); err != nil {
		return err
	}
	return keepStoredSQLDatabaseBackend(p, existing)
}

// UpdatePipeline updates a pipeline, verifying ownership.
func (s *PipelineService) UpdatePipeline(ctx context.Context, callerID core.UserID, p *Pipeline, opts ...UpdateOption) (*Pipeline, error) {
	opt := newUpdateOptions(opts)
	if opt.clearCredentials && !isEmptyJSON(p.SourceCredentials) {
		return nil, &ErrInvalidSourceCredentials{Field: "source_credentials", Msg: "cannot clear and set source credentials in the same save"}
	}

	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}

	// Read, check and write under one lock with transformation saves, so that a
	// dataset and a schema of the same name can't both pass.
	ctx, unlock := s.Schemas.HoldSaves(ctx)
	defer unlock()
	existing, err := s.existingForUpdate(ctx, ws.Slug, p)
	if err != nil {
		return nil, err
	}
	if err := s.checkUpdateAllowed(ctx, ws.Slug, p, existing); err != nil {
		return nil, err
	}
	p.CustomerSlug = ws.Slug
	p.UpdatedAt = time.Now()

	if err := s.attachAndValidateUpdate(ctx, ws.Slug, p, existing, opt.clearCredentials); err != nil {
		return nil, err
	}
	credsProvided := !isEmptyJSON(p.SourceCredentials)
	p.CredentialsEntered = credsProvided
	if err := s.resolveUpdateCredentials(ctx, ws.Slug, p, existing, opt); err != nil {
		return nil, err
	}

	if err := s.Pipelines.UpdatePipeline(ctx, p); err != nil {
		return nil, fmt.Errorf("update pipeline: %w", err)
	}
	return s.finishUpdate(ctx, callerID, ws.Slug, p, existing, credsProvided || opt.clearCredentials)
}

// checkUpdateAllowed refuses an update before anything is checked or
// written: against a version the pipeline is not at (the store's write
// checks again, against writers outside the saves hold), or one an agent may
// not make (refuseAgentEnable).
func (s *PipelineService) checkUpdateAllowed(ctx context.Context, customerSlug string, p, existing *Pipeline) error {
	if err := p.IfVersion.Check("pipeline", existing.Version); err != nil {
		return err
	}
	return s.refuseAgentEnable(ctx, customerSlug, existing, p.Enabled)
}

// attachAndValidateUpdate attaches a connection named by slug, then checks
// the update.
func (s *PipelineService) attachAndValidateUpdate(ctx context.Context, slug string, p, existing *Pipeline, clearing bool) error {
	if err := s.attachConnectionByName(ctx, slug, p, clearing); err != nil {
		return err
	}
	return s.validateUpdate(ctx, slug, p, existing)
}

// existingForUpdate reads the row an update replaces, the caller's own, and
// holds the update to its name and source type.
func (s *PipelineService) existingForUpdate(ctx context.Context, customerSlug string, p *Pipeline) (*Pipeline, error) {
	existing, err := s.Pipelines.GetPipeline(ctx, p.ID)
	if err != nil {
		return nil, fmt.Errorf("get pipeline: %w", err)
	}
	if existing.CustomerSlug != customerSlug {
		return nil, ErrPipelineNotFound
	}
	if err := keepPipelineName(p, existing); err != nil {
		return nil, err
	}
	if err := keepPipelineSourceType(p, existing); err != nil {
		return nil, err
	}
	return existing, nil
}

// keepPipelineSourceType holds an update to the pipeline's source type, an
// immutable field: one given must be the pipeline's, and an empty one keeps
// it. It is fixed at create, as a pipeline file's adopt pass already holds
// it (an infrastructure-as-code provider marks the field RequiresReplace):
// what a pipeline loaded, its tables, load state and credentials, belong to
// the source it was created for, and another source is a new pipeline.
func keepPipelineSourceType(p, existing *Pipeline) error {
	if p.SourceType == "" {
		p.SourceType = existing.SourceType
	}
	if p.SourceType == existing.SourceType {
		return nil
	}
	return &ErrInvalidSourceConfig{Field: "source_type", Msg: fmt.Sprintf("a pipeline's source type cannot change (it is %q): create a new pipeline for the other source", existing.SourceType)}
}

// keepPipelineName holds an update to the pipeline's name, which is fixed at
// create: one given must be the pipeline's (a precondition), and an empty
// display name keeps the current one.
func keepPipelineName(p, existing *Pipeline) error {
	if p.Name != "" && p.Name != existing.Name {
		return &ErrInvalidSourceConfig{Field: "slug", Msg: fmt.Sprintf("a pipeline's name cannot change (it is %q): create a pipeline under the new name instead, or change its display name", existing.Name)}
	}
	p.Name = existing.Name
	if p.DisplayName == "" {
		p.DisplayName = existing.DisplayName
	}
	return nil
}

// finishUpdate is the save tail after the cache row is written: reclaim an
// externally-managed .age file when the stored credential changed, then commit
// the repo on the request path.
//
// A clear counts as a change: without reclaiming, the box-owned .age file
// survives the converge (external files are kept, never written) and the
// detached pipeline would keep running against a token the customer believes
// they revoked.
func (s *PipelineService) finishUpdate(ctx context.Context, callerID core.UserID, customerSlug string, p, existing *Pipeline, credentialsTouched bool) (*Pipeline, error) {
	if dltDatasetFolder(p.DatasetName) != dltDatasetFolder(existing.DatasetName) {
		s.Schemas.reconcileAfterSave(ctx, customerSlug)
	}
	pending := s.credentialBookkeeping(ctx, p, existing, credentialsTouched)
	if err := s.commitOrCompensate(ctx, callerID, customerSlug, "update", p.ID, p.Name, func(ctx context.Context) error {
		// Only over this save's own write: a writer outside the saves
		// hold that came in after it keeps its change (the converge then
		// renders that), rather than being silently undone.
		existing.IfVersion = IfVersion(p.Version)
		if err := s.Pipelines.UpdatePipeline(ctx, existing); err != nil {
			return err
		}
		if pending {
			// The stored credentials are the old ones again: so is the
			// connection the file is waiting for.
			s.setUnresolvedConnection(ctx, p.ID, existing.UnresolvedConnection)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return s.savedPipeline(ctx, p.ID)
}

// credentialBookkeeping is what a save that touched the credentials also
// owes the row: reclaiming a box-managed .age file and forgetting a
// connection the file named and the workspace never had (the next render
// drops the line). It reports whether it did the second, and leaves p at
// the version those writes, this save's too, moved it to.
func (s *PipelineService) credentialBookkeeping(ctx context.Context, p, existing *Pipeline, credentialsTouched bool) (pending bool) {
	if !credentialsTouched {
		return false
	}
	if existing.CredentialsExternal {
		s.reclaimCredentials(ctx, p.ID)
	}
	pending = existing.UnresolvedConnection != ""
	if pending {
		s.setUnresolvedConnection(ctx, p.ID, "")
	}
	if pending || existing.CredentialsExternal {
		s.rereadVersion(ctx, p)
	}
	return pending
}

// rereadVersion takes the pipeline as a save's own bookkeeping left it: the
// whole row, not only its version, so that what the caller is answered is
// the state that version stands for, also when a writer outside the saves
// hold came in between. A failed read keeps the version of the save's main
// write (the next save is refused as stale, and the caller reads again).
func (s *PipelineService) rereadVersion(ctx context.Context, p *Pipeline) {
	cur, err := s.Pipelines.GetPipeline(ctx, p.ID)
	if err != nil {
		s.Logger.WarnContext(ctx, "read pipeline version after save", "pipeline", p.ID, "err", err)
		return
	}
	*p = *cur
}

// reclaimCredentials returns an externally-managed .age file to Console
// ownership after the user provided fresh credentials: the external flag is
// cleared and the render row deleted, so the next converge re-renders (and
// overwrites) the foreign file. Best-effort — a failed reclaim leaves the
// file external and the next credential edit retries.
func (s *PipelineService) reclaimCredentials(ctx context.Context, id PipelineID) {
	if s.Ownership == nil {
		return
	}
	if err := s.Ownership.SetPipelineCredentialsExternal(ctx, id, false, ""); err != nil {
		s.Logger.WarnContext(ctx, "reclaim credentials: clear external flag", "pipeline", id, "err", err)
		return
	}
	if err := s.Ownership.DeletePipelineCredentialRender(ctx, id); err != nil {
		s.Logger.WarnContext(ctx, "reclaim credentials: drop render row", "pipeline", id, "err", err)
	}
}

// setUnresolvedConnection sets the connection name a file gave a pipeline
// that the workspace does not have ("" forgets it). Best-effort, like
// reclaimCredentials: a failure leaves the line in the file until the next
// credential edit.
func (s *PipelineService) setUnresolvedConnection(ctx context.Context, id PipelineID, name string) {
	if s.Ownership == nil {
		return
	}
	if err := s.Ownership.SetPipelineUnresolvedConnection(ctx, id, name); err != nil {
		s.Logger.WarnContext(ctx, "set unresolved connection", "pipeline", id, "err", err)
	}
}

// resolveUpdateCredentials validates newly provided source credentials (and
// redeems a Google sign-in grant) or, when the update carries none, preserves
// the existing stored credentials — unless the caller explicitly asked to
// clear them, the only way to detach a pipeline from a workspace Connection.
//
// A cleared pipeline is left credential-less on purpose: its runs then fail
// on missing credentials, which is honest and recoverable, whereas keeping a
// reference the customer asked to drop is neither.
//
// A rest_api pipeline goes through the same merge as every other credential
// path (resolveSourceCredentials): entered secrets are merged per name into
// the stored ones, so a clear leaves no value for the references its config
// still makes and is refused until they are removed.
func (s *PipelineService) resolveUpdateCredentials(ctx context.Context, customerSlug string, p, existing *Pipeline, opt updateOptions) error {
	entered := p.SourceCredentials
	req := credentialRequest{
		sourceType:    p.SourceType,
		config:        p.SourceConfig,
		entered:       entered,
		stored:        existing.SourceCredentials,
		existing:      true,
		storedUnknown: existing.CredentialsExternal,
		from:          existing,
	}
	if opt.clearCredentials {
		if p.SourceType != "rest_api" {
			p.SourceCredentials = nil
			return nil
		}
		req.stored, req.storedUnknown = nil, false
	}
	creds, err := resolveSourceCredentials(req)
	if err != nil {
		return err
	}
	p.SourceCredentials = creds
	if isEmptyJSON(entered) {
		return nil
	}
	return s.swapGoogleOAuthGrant(ctx, customerSlug, p)
}

// DeletePipeline archives a pipeline, verifying ownership: its row and run
// history stay, its files leave the box repo, and its name is free for a new
// pipeline (ArchivePipeline). A pipeline a workflow step or a
// transformation's trigger still names is refused (*ErrInUse). Deleting an
// archived pipeline does nothing. pre, when set, must be the pipeline's
// version (*ErrVersionConflict otherwise).
// PurgePipeline removes one for good.
func (s *PipelineService) DeletePipeline(ctx context.Context, callerID core.UserID, id PipelineID, pre Precondition) error {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return fmt.Errorf("get customer: %w", err)
	}

	// Under the lock the adopt pass holds, so that a file coming back can't
	// un-archive the row between this archive and the converge after it.
	ctx, unlock := s.Schemas.HoldSaves(ctx)
	defer unlock()
	existing, err := s.Pipelines.GetPipelineIncludingArchived(ctx, id)
	if err != nil {
		return fmt.Errorf("get pipeline: %w", err)
	}
	if existing.CustomerSlug != ws.Slug {
		return ErrPipelineNotFound
	}
	if existing.ArchivedAt != nil {
		return nil
	}
	if err := pre.Check("pipeline", existing.Version); err != nil {
		return err
	}

	if err := s.Pipelines.ArchivePipeline(ctx, id, time.Now(), pre); err != nil {
		if errors.Is(err, ErrResourceInUse) {
			return err // "used by workflow nightly; remove it there first"
		}
		return fmt.Errorf("archive pipeline: %w", err)
	}

	// Compensation un-archives the row as it was. A pending run the archive
	// failed stays failed.
	return s.commitOrCompensate(ctx, callerID, ws.Slug, "delete", id, existing.Name, func(ctx context.Context) error {
		return s.Pipelines.UnarchivePipeline(ctx, existing)
	})
}

// PipelineDependants lists what still names a pipeline of the caller's
// workspace, verifying ownership: what a delete would be refused for, read by
// the delete's own query, so a client can say so before asking. An archived
// pipeline has none.
func (s *PipelineService) PipelineDependants(ctx context.Context, callerID core.UserID, id PipelineID) ([]Dependant, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}
	p, err := s.Pipelines.GetPipelineIncludingArchived(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("get pipeline: %w", err)
	}
	if p.CustomerSlug != ws.Slug {
		return nil, ErrPipelineNotFound
	}
	if p.ArchivedAt != nil {
		return nil, nil
	}
	return s.Pipelines.PipelineDependants(ctx, id)
}

// PurgePipeline deletes an archived pipeline for good, its run history with
// it, and frees its dlt_name. Only a workspace administrator may, and only
// once the pipeline is archived: its files already left the repo then, so
// there is nothing to commit. pre, when set, must be the archived pipeline's
// version (*ErrVersionConflict otherwise).
func (s *PipelineService) PurgePipeline(ctx context.Context, callerID core.UserID, id PipelineID, pre Precondition) error {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return fmt.Errorf("get customer: %w", err)
	}
	if err := s.requireAdmin(ctx, callerID); err != nil {
		return err
	}
	return s.purgeArchived(ctx, ws.Slug, id, pre)
}

// DiscardPipeline removes a pipeline the workspace made for itself (the demo
// project): it archives it, as DeletePipeline does, and purges it straight
// away when nobody ever edited it, since then nothing of the user's is lost.
// No administrator check, and an access token may reach it (RemoveDemoProject):
// that is why an edited pipeline, which may point at the user's own source
// by now, is only archived. A retry after the archive and before the purge
// leaves it archived. Not for a user's pipeline: that is DeletePipeline.
func (s *PipelineService) DiscardPipeline(ctx context.Context, callerID core.UserID, id PipelineID) error {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return fmt.Errorf("get customer: %w", err)
	}
	existing, err := s.Pipelines.GetPipeline(ctx, id)
	if err != nil {
		return fmt.Errorf("get pipeline: %w", err)
	}
	if existing.CustomerSlug != ws.Slug {
		return ErrPipelineNotFound
	}
	pristine := existing.UpdatedAt.Equal(existing.CreatedAt)
	if err := s.DeletePipeline(ctx, callerID, id, Precondition{}); err != nil {
		return err
	}
	if !pristine {
		return nil
	}
	return s.purgeArchived(ctx, ws.Slug, id, Precondition{})
}

func (s *PipelineService) purgeArchived(ctx context.Context, slug string, id PipelineID, pre Precondition) error {
	ctx, unlock := s.Schemas.HoldSaves(ctx)
	defer unlock()
	existing, err := s.Pipelines.GetPipelineIncludingArchived(ctx, id)
	if err != nil {
		return fmt.Errorf("get pipeline: %w", err)
	}
	if existing.CustomerSlug != slug {
		return ErrPipelineNotFound
	}
	if existing.ArchivedAt == nil {
		return ErrPipelineNotArchived
	}
	if err := pre.Check("pipeline", existing.Version); err != nil {
		return err
	}
	if err := s.Pipelines.PurgePipeline(ctx, id, pre); err != nil {
		return fmt.Errorf("purge pipeline: %w", err)
	}
	return nil
}

// requireAdmin refuses a caller the workspace's directory does not mark as an
// administrator. No directory, or one that cannot be asked, refuses as
// unavailable. It is LookupRole, the answer MemberService.WhoAmI gives too.
func (s *PipelineService) requireAdmin(ctx context.Context, callerID core.UserID) error {
	return requireAdminRole(ctx, s.Members, s.Logger, callerID, ErrPurgeNotAdmin)
}

// ListPipelineVersions returns the newest-first history of a pipeline's
// rendered definition file in the box repo, verifying ownership.
func (s *PipelineService) ListPipelineVersions(ctx context.Context, callerID core.UserID, id PipelineID) ([]PipelineVersion, error) {
	if s.Versions == nil {
		return nil, ErrBoxRepoUnavailable
	}
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}
	// Tenancy is enforced inside: the id must resolve within the caller's
	// own pipeline set (a foreign id is ErrPipelineNotFound).
	return s.Versions.ListVersions(ctx, ws.Slug, id)
}

// RestorePipelineVersion applies the state recorded at sha through the
// normal update path — validation, Postgres save (the editor truth), mirror
// re-render as a new forward commit authored by the caller. Never a git
// revert, and credentials are untouched (never part of the rendered file).
// One field is not restored as recorded: a sql_database version without a
// backend keeps the current backend, as every update does. pre, when set,
// must be the pipeline's version now (*ErrVersionConflict otherwise).
func (s *PipelineService) RestorePipelineVersion(ctx context.Context, callerID core.UserID, id PipelineID, sha string, pre Precondition) (*Pipeline, error) {
	if s.Versions == nil {
		return nil, ErrBoxRepoUnavailable
	}
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}
	current, err := s.Pipelines.GetPipeline(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("get pipeline: %w", err)
	}
	if current.CustomerSlug != ws.Slug {
		return nil, ErrPipelineNotFound
	}
	restored, err := s.Versions.VersionAt(ctx, ws.Slug, id, sha)
	if err != nil {
		return nil, err
	}
	// A restore must not change a pipeline's source type. file_upload
	// pipelines are rendered to the box as their rewritten "filesystem" form
	// (so the worker can load them), so parsing that history back would yield
	// a filesystem pipeline — restoring it would overwrite the file_upload row
	// with a credential-less filesystem source pointed at the upload prefix.
	// The uploaded-files history is managed through the file-drop UI, not git.
	if restored.SourceType != current.SourceType {
		return nil, &ErrInvalidSourceConfig{Field: "source_type", Msg: "this version has a different source type and cannot be restored"}
	}
	restored.IfVersion = pre
	return s.UpdatePipeline(ctx, callerID, restored)
}

// TriggerPipeline queues a "pending" run for a pipeline, verifying ownership.
// It is idempotent: if a run is already queued or running, that run is
// returned rather than stacking a duplicate the worker would run again right
// after (the worker reads triggers once per tick, so a run queued while one
// is executing fires on the next tick as a second full load). Works on paused
// (disabled) pipelines too — GetEnabledPipelines surfaces a pending run so the
// worker executes it once — except for an agent, which runs only an enabled
// pipeline (agentcall.go).
func (s *PipelineService) TriggerPipeline(ctx context.Context, callerID core.UserID, id PipelineID) (*PipelineRun, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}

	if IsAgentCall(ctx) {
		// An agent's run needs an enabled pipeline: read it and queue the
		// run under the saves hold, which every change of enabled takes
		// too (the API's saves, the adopt passes), so a disable made
		// meanwhile is seen.
		var unlock func()
		ctx, unlock = s.Schemas.HoldSaves(ctx)
		defer unlock()
	}
	// A delete racing this read is settled by CreatePipelineRun, which
	// queues a pending run for a live pipeline only.
	existing, err := s.Pipelines.GetPipeline(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("get pipeline: %w", err)
	}
	if existing.CustomerSlug != ws.Slug {
		return nil, ErrPipelineNotFound
	}
	if err := s.refuseAgentRun(ctx, ws.Slug, existing); err != nil {
		return nil, err
	}

	// Idempotency: a run already queued or executing satisfies the trigger.
	// A "running" row left by a dead worker blocks Run-now only until it is
	// failed — by the worker's own start-up/between-tick stale-run sweep
	// (2h) or the stuck-run sweep, whichever comes first.
	if active, err := s.Pipelines.GetActiveRun(ctx, id); err != nil {
		return nil, fmt.Errorf("get active run: %w", err)
	} else if active != nil {
		return active, nil
	}

	now := time.Now()
	run := &PipelineRun{
		PipelineID: id,
		Status:     "pending",
		CreatedAt:  now,
	}

	if err := s.Pipelines.CreatePipelineRun(ctx, run); err != nil {
		return nil, fmt.Errorf("create pipeline run: %w", err)
	}

	return run, nil
}

// refuseAgentRun refuses an agent's run of p when its row is disabled, or
// its file on the default branch disables it (agent_run_files.go).
func (s *PipelineService) refuseAgentRun(ctx context.Context, customerSlug string, p *Pipeline) error {
	switch {
	case !IsAgentCall(ctx):
		return nil
	case !p.Enabled:
		return &ErrAgentMayNotStart{Msg: msgAgentRunsDisabled}
	case s.FileStates == nil:
		return nil
	}
	st, err := s.FileStates.PipelineFileState(ctx, customerSlug, p)
	return agentRunVerdict("pipeline", st, err)
}

// GetEnabledPipelines returns all enabled pipelines for a customer (worker-facing).
//
// file_upload pipelines are served to the worker as plain "filesystem"
// pipelines with the customer's own storage credentials injected — the
// customer-facing type never carries credentials (see domain/filedrop.go).
// file_upload pipelines with no files yet, or belonging to a customer whose
// storage is not provisioned, are omitted: there is nothing to load.
func (s *PipelineService) GetEnabledPipelines(ctx context.Context, customerSlug string) ([]Pipeline, error) {
	pipelines, err := s.Pipelines.GetEnabledPipelines(ctx, customerSlug)
	if err != nil {
		return nil, fmt.Errorf("get enabled pipelines: %w", err)
	}

	var storage *core.S3Config // resolved once, only if a file_upload pipeline exists
	oauth := newOAuthClientResolver(s.OAuthClients, s.Connections, customerSlug)
	out := pipelines[:0]
	for _, p := range pipelines {
		if p.SourceType != SourceTypeFileUpload {
			p.SourceCredentials = s.pollCredentials(ctx, oauth, &p)
			if !p.DestinationUnverified {
				p.CredentialDestination = pollDestination(p.SourceType, p.SourceConfig)
			}
			out = append(out, p)
			continue
		}
		if storage == nil {
			s3, err := s.resolveUploadStorage(ctx, customerSlug)
			if err != nil {
				return nil, err
			}
			storage = &s3
		}
		if storage.Bucket == "" {
			continue
		}
		s.appendFileUploadPipeline(ctx, p, *storage, &out)
	}
	return out, nil
}

// pollCredentials returns a pipeline's credentials as the poll serves them.
func (s *PipelineService) pollCredentials(ctx context.Context, oauth *oauthClientResolver, p *Pipeline) json.RawMessage {
	if s.StripPollCredentials {
		// Phase 3 kill-switch: the worker reads these from its
		// age-encrypted checkout files instead (OAuth client
		// included — the mirror injects it before encrypting).
		return nil
	}
	creds := p.SourceCredentials
	if injected, ok := oauth.inject(ctx, p); ok {
		creds = injected
	}
	// After the injection: a gdrive duckdb source gets both.
	return bindCredentials(p.SourceType, p.SourceConfig, creds)
}

// oauthClientResolver looks a customer's own Google OAuth app up at most once
// per batch and injects it into each Google-backed credential (google_sheets,
// and duckdb with the gdrive extension) — first resolving a workspace
// Connection reference (oauth.connection_id) into the connection's refresh
// token, so the served credential shape is identical whether the pipeline
// embeds its token or references a connection. The lookup is lazy because most
// batches contain no Google pipeline at all, and cached because both callers
// iterate every pipeline of one customer.
//
// Shared by the worker poll (GetEnabledPipelines) and the .age render
// (PipelineMirror): the two must agree byte-for-byte, since the render
// fingerprint is taken over the injected plaintext.
type oauthClientResolver struct {
	clients      OAuthClientStore
	connections  ConnectionStore
	customerSlug string
	resolved     bool
	clientID     string
	clientSecret string
	// connCache caches per-connection resolution for the batch; nil value =
	// lookup failed (do not retry within the batch).
	connCache map[string]*googleConnectionCredentials
}

func newOAuthClientResolver(clients OAuthClientStore, connections ConnectionStore, customerSlug string) *oauthClientResolver {
	return &oauthClientResolver{clients: clients, connections: connections, customerSlug: customerSlug}
}

// resolveConnectionCredential expands a connection-referencing credential into
// the embedded-token shape ({"oauth":{refresh_token,email,client_id}}), or
// returns (nil, false) when the credential does not reference a connection or
// the connection cannot be resolved. The connection_id is deliberately absent
// from the output: the worker-facing shape must be byte-identical to an
// embedded credential's.
//
// Only the oauth member is replaced. Sibling fields are preserved, because a
// duckdb credential carries attach_params and its own secret keys alongside
// it — rebuilding the envelope from the connection alone would serve a Drive
// pipeline with the rest of its credentials silently stripped.
func (r *oauthClientResolver) resolveConnectionCredential(ctx context.Context, sourceType string, raw json.RawMessage) (json.RawMessage, bool) {
	connID, ok := googleConnectionRef(sourceType, raw)
	if !ok || r.connections == nil {
		return nil, false
	}
	if r.connCache == nil {
		r.connCache = make(map[string]*googleConnectionCredentials)
	}
	gc, cached := r.connCache[connID]
	if !cached {
		gc = nil
		if conn, err := r.connections.GetConnection(ctx, r.customerSlug, connID); err == nil {
			gc, _ = conn.googleCredentials()
		}
		r.connCache[connID] = gc
	}
	if gc == nil {
		return nil, false
	}
	resolved, err := storedGoogleOAuthCreds(sourceType, raw, gc.RefreshToken, gc.Email, gc.ClientID)
	if err != nil {
		return nil, false
	}
	return resolved, true
}

// load fetches the customer's app once. A missing app is cached as the empty
// pair, which inject treats as "do not inject" — the same outcome as an
// unconfigured store, and correct: without their app there is nothing to
// refresh with.
func (r *oauthClientResolver) load(ctx context.Context) {
	if r.resolved {
		return
	}
	r.resolved = true
	if r.clients == nil {
		return
	}
	cc, err := r.clients.GetOAuthClient(ctx, r.customerSlug, OAuthProviderGoogle)
	if err != nil {
		return
	}
	r.clientID, r.clientSecret = cc.ClientID, cc.ClientSecret
}

// inject returns the credential with a referenced connection expanded and the
// customer's client pair added, or (nil, false) to leave it untouched.
//
// A connection-resolved credential is returned even when the client pair
// cannot be injected (no app connected, or a client-id mismatch): rendering
// the refresh token without its pair fails the run on a missing client_id —
// the same honest signal an embedded credential gives — whereas returning the
// raw connection_id would fail on a missing refresh_token, one step further
// from the cause.
func (r *oauthClientResolver) inject(ctx context.Context, p *Pipeline) (json.RawMessage, bool) {
	if !isGoogleOAuthSourceType(p.SourceType) {
		return nil, false
	}
	raw := p.SourceCredentials
	resolvedFromConnection := false
	if resolved, ok := r.resolveConnectionCredential(ctx, p.SourceType, raw); ok {
		raw = resolved
		resolvedFromConnection = true
	}
	r.load(ctx)
	if r.clientID == "" || r.clientSecret == "" {
		if resolvedFromConnection {
			return serveGoogleOAuthCredential(p.SourceType, raw), true
		}
		return nil, false
	}
	if injected, ok := injectGoogleOAuthClient(p.SourceType, raw, r.clientID, r.clientSecret); ok {
		return injected, true
	}
	if resolvedFromConnection {
		return serveGoogleOAuthCredential(p.SourceType, raw), true
	}
	return nil, false
}

// staleClientID reports whether a stored OAuth credential names a client other
// than the customer's current one — i.e. the connection is dead and needs a
// reconnect. Connection references are resolved first, so a pipeline hanging
// off a stale workspace connection is reported the same way as one with a
// stale embedded token. Returns false when there is nothing to compare
// against, so a customer who has not connected an app yet is not nagged.
func (r *oauthClientResolver) staleClientID(ctx context.Context, p *Pipeline) bool {
	raw := p.SourceCredentials
	if resolved, ok := r.resolveConnectionCredential(ctx, p.SourceType, raw); ok {
		raw = resolved
	}
	storedID, isOAuth := googleOAuthClientID(p.SourceType, raw)
	if !isOAuth {
		return false
	}
	r.load(ctx)
	if r.clientID == "" {
		return false
	}
	return storedID != r.clientID
}

// resolveUploadStorage loads the customer's upload S3 config. A provisioning
// gap is logged and returned as a zero core.S3Config (empty Bucket) rather than an
// error, so file_upload pipelines are skipped without failing the whole call.
func (s *PipelineService) resolveUploadStorage(ctx context.Context, customerSlug string) (core.S3Config, error) {
	ws, err := s.Workspaces.GetWorkspace(ctx, customerSlug)
	if err != nil {
		return core.S3Config{}, fmt.Errorf("get customer: %w", err)
	}
	s3, err := uploadStorage(ws)
	if err != nil {
		if s.Logger != nil {
			s.Logger.WarnContext(ctx, "file_upload pipelines skipped: storage not provisioned", "customer", customerSlug)
		}
		return core.S3Config{}, nil
	}
	return s3, nil
}

// appendFileUploadPipeline resolves a file_upload pipeline and appends it to out
// when it has files to load. Resolution errors are logged and swallowed.
func (s *PipelineService) appendFileUploadPipeline(ctx context.Context, p Pipeline, storage core.S3Config, out *[]Pipeline) {
	ok, err := resolveFileUploadPipeline(&p, storage)
	if err != nil {
		if s.Logger != nil {
			s.Logger.WarnContext(ctx, "file_upload pipeline skipped", "pipeline_id", p.ID, "err", err)
		}
		return
	}
	if ok {
		p.SourceCredentials = bindCredentials(p.SourceType, p.SourceConfig, p.SourceCredentials)
		p.CredentialDestination = pollDestination(p.SourceType, p.SourceConfig)
		*out = append(*out, p)
	}
}

// ReportPipelineRun records a run result from the dlt-worker.
//
// A report carrying an id is an upsert on that id: it updates the existing
// row, and creates the row under that same id when there is none. That
// second half is what lets one run keep one identity. On a box the worker
// records every run in this database itself and reports the id it used, so
// an id it has never seen means the local write is the one that did not
// happen — not that a new run should be invented. An id-less report (a
// worker predating the single-identity contract) still inserts, with the
// column default minting the id.
//
// callerSlug, when non-empty, is the tenant bound to the caller's service
// token: the reported pipeline must belong to that ws. Empty skips the
// check — only possible while the internal mux runs in log mode. The
// run-update path is covered too: UpdatePipelineRun matches on run ID AND
// pipeline ID, so a run can't be touched through someone else's pipeline.
// The create-on-missing path cannot reach another tenant's run either: the
// id is a primary key, so colliding with an existing row fails the insert
// rather than overwriting it.
func (s *PipelineService) ReportPipelineRun(ctx context.Context, callerSlug string, run *PipelineRun) error {
	if err := s.resolveReportedPipeline(ctx, callerSlug, run); err != nil {
		return err
	}
	run.Warnings = normalizeRunWarnings(run.Warnings)
	err := s.recordRun(ctx, run)
	if errors.Is(err, ErrRunFinished) {
		// A progress report that arrived after the final one: the run keeps
		// its outcome, and the final report's path announces it.
		return nil
	}
	if err != nil {
		return err
	}
	recordPipelineRun(ctx, run)
	s.notifyRun(ctx, run)
	return nil
}

// resolveReportedPipeline sets run.PipelineID and checks it is the caller's.
//
// A report names its pipeline by its id or by its dlt_name, the name dlt ran
// it under, which no other pipeline of the workspace has while the row
// exists: archived rows keep theirs. So a run of a pipeline deleted while it
// ran lands in that pipeline's history. Never by name: a name passes to
// another pipeline when its pipeline is deleted, and a move or an un-archive
// gives it to a row that is older than the run. With both an id and a
// dlt_name, they must be the same pipeline's: a worker that took the id from
// the API by name can hold another pipeline's.
func (s *PipelineService) resolveReportedPipeline(ctx context.Context, callerSlug string, run *PipelineRun) error {
	if run.PipelineID == "" {
		return s.resolveReportedDltName(ctx, callerSlug, run)
	}
	if callerSlug == "" && run.PipelineDltName == "" {
		return nil
	}
	// An archived pipeline's run still reports: one that was running when
	// the pipeline was deleted finishes into its history.
	pipeline, err := s.Pipelines.GetPipelineIncludingArchived(ctx, run.PipelineID)
	if err != nil {
		return fmt.Errorf("get pipeline: %w", err)
	}
	// A run under another dlt_name used another load state: it ran from a
	// file that is not this pipeline's (an id taken by name, or a refused
	// edit of the dlt_name line), and is not this pipeline's run.
	if run.PipelineDltName != "" && run.PipelineDltName != pipeline.DltName {
		return fmt.Errorf("%w: the run's dlt_name %s is not that pipeline's", ErrPipelineNotFound, run.PipelineDltName)
	}
	if callerSlug != "" && pipeline.CustomerSlug != callerSlug {
		return ErrPipelineNotFound
	}
	return nil
}

// resolveReportedDltName sets run.PipelineID from the report's dlt_name.
func (s *PipelineService) resolveReportedDltName(ctx context.Context, callerSlug string, run *PipelineRun) error {
	if callerSlug == "" || run.PipelineDltName == "" {
		return ErrPipelineNotFound
	}
	pipeline, err := s.Pipelines.GetPipelineByDltName(ctx, callerSlug, run.PipelineDltName)
	if err != nil {
		return fmt.Errorf("get pipeline: %w", err)
	}
	run.PipelineID = pipeline.ID
	return nil
}

// recordRun writes the report: an update of the run it names, or a new row.
func (s *PipelineService) recordRun(ctx context.Context, run *PipelineRun) error {
	if run.ID == "" {
		if err := s.Pipelines.CreatePipelineRun(ctx, run); err != nil {
			return fmt.Errorf("create pipeline run: %w", err)
		}
		return nil
	}
	err := s.Pipelines.UpdatePipelineRun(ctx, run)
	if errors.Is(err, ErrPipelineRunNotFound) {
		err = s.Pipelines.CreatePipelineRun(ctx, run)
	}
	if err != nil {
		return fmt.Errorf("record pipeline run: %w", err)
	}
	return nil
}

// recordPipelineRun turns the worker's report into the plane's run metrics.
//
// No span of its own: this already runs inside the internal RPC's span, and a
// worker reporting a result is one database write — the interesting part is
// the aggregate, not any individual call. The status goes on the current span
// too, so a trace of the report shows what was reported without opening the
// row.
//
// Only terminal statuses are counted. "running" is a progress report, and
// counting it would double every run and put a zero-duration sample in the
// histogram for work that has barely started.
func recordPipelineRun(ctx context.Context, run *PipelineRun) {
	span := trace.SpanFromContext(ctx)
	span.SetAttributes(
		attrPipelineID.String(string(run.PipelineID)),
		attrRunStatus.String(run.Status),
	)
	// "cancelled" too: a step run a workflow cancel stopped.
	if !RunFinished(run.Status) {
		return
	}

	status := metric.WithAttributes(attrRunStatus.String(run.Status))
	pipelineRuns.Add(ctx, 1, status)
	if run.RowsLoaded > 0 {
		pipelineRunRows.Add(ctx, run.RowsLoaded, status)
	}
	if seconds, ok := runDurationSeconds(run.StartedAt, run.CompletedAt); ok {
		pipelineRunDuration.Record(ctx, seconds, status)
	}
}

// notifyRun raises a best-effort in-app notification for a completed run and,
// for failures, the out-of-band alerts. It never fails the report:
// notification problems are logged, not propagated. Each outcome is announced
// once per run, by whichever path claims it first (claimOutcome).
func (s *PipelineService) notifyRun(ctx context.Context, run *PipelineRun) {
	if !s.shouldNotifyRun(run) {
		return
	}
	pipeline, err := s.Pipelines.GetPipelineIncludingArchived(ctx, run.PipelineID)
	if err != nil {
		if s.Logger != nil {
			s.Logger.WarnContext(ctx, "notify run: get pipeline", "pipeline_id", run.PipelineID, "err", err)
		}
		return
	}
	// Claimed last, once nothing but the sends is left: a claim taken before
	// a failed read would mark announced a failure nobody heard of.
	if !s.claimOutcome(ctx, run) {
		return
	}

	if s.Notifications != nil {
		s.publishRunNotification(ctx, pipeline, run)
	}
	s.alertRunFailure(ctx, pipeline, run)
}

// claimOutcome reports whether this caller announces a completed run's
// outcome: true for the first path to record it (a report, a repeated
// report, the stuck-run sweep for a failure), false for every later one.
// When the claim itself fails the outcome is announced anyway: a duplicate is
// the lesser harm than a failure nobody hears of.
func (s *PipelineService) claimOutcome(ctx context.Context, run *PipelineRun) bool {
	if run.ID == "" {
		return true
	}
	claim := s.Pipelines.ClaimPipelineRunSuccess
	if run.Status == "failed" {
		claim = s.Pipelines.ClaimPipelineRunFailure
	}
	first, err := claim(ctx, run.ID)
	if err != nil {
		if s.Logger != nil {
			s.Logger.WarnContext(ctx, "notify run: claim "+run.Status, "pipeline_id", run.PipelineID, "run_id", run.ID, "err", err)
		}
		return true
	}
	return first
}

// shouldNotifyRun reports whether a run warrants any notification: a sink is
// configured and the run reached a terminal status.
func (s *PipelineService) shouldNotifyRun(run *PipelineRun) bool {
	if s.Notifications == nil && s.Alerts == nil {
		return false
	}
	return run.Status == "success" || run.Status == "failed"
}

// alertRunFailure sends the best-effort out-of-band alerts (the relay's
// email, the failure webhook) for a failed run.
func (s *PipelineService) alertRunFailure(ctx context.Context, pipeline *Pipeline, run *PipelineRun) {
	if s.Alerts == nil || run.Status != "failed" {
		return
	}
	f := RunFailure{
		CustomerSlug: pipeline.CustomerSlug,
		Kind:         RunKindPipeline,
		ID:           string(pipeline.ID),
		Name:         pipeline.Name,
		DisplayName:  pipeline.DisplayName,
		RunID:        run.ID,
		Error:        run.ErrorMessage,
		Link:         pipelineLink(pipeline.ID),
		FailedAt:     runEnd(run.CompletedAt),
	}
	if err := s.Alerts.AlertRunFailure(ctx, f); err != nil && s.Logger != nil {
		s.Logger.WarnContext(ctx, "notify run: failure alert", "pipeline_id", run.PipelineID, "err", err)
	}
}

// pipelineLink is the Console path of one pipeline's run history.
func pipelineLink(id PipelineID) string {
	return "/pipelines?pipeline=" + string(id)
}

// runEnd is a run's end time, zero when the report has none (the sender then
// stamps the time it sends).
func runEnd(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return *t
}

// publishRunNotification raises the in-app notification for a completed run.
func (s *PipelineService) publishRunNotification(ctx context.Context, pipeline *Pipeline, run *PipelineRun) {
	title := fmt.Sprintf("Pipeline %q succeeded", pipeline.DisplayName)
	body := ""
	if run.Status == "failed" {
		title = fmt.Sprintf("Pipeline %q failed", pipeline.DisplayName)
		body = run.ErrorMessage
	} else if run.RowsLoaded > 0 {
		body = fmt.Sprintf("Loaded %d rows.", run.RowsLoaded)
	}

	// Deep-link to the specific pipeline so the Console opens its run history
	// (and the failing run's full error) on arrival, rather than the bare list.
	n := Notification{
		CustomerSlug: pipeline.CustomerSlug,
		Type:         "pipeline_run",
		Title:        title,
		Body:         body,
		Link:         pipelineLink(run.PipelineID),
	}
	if err := s.Notifications.Notify(ctx, n); err != nil && s.Logger != nil {
		s.Logger.WarnContext(ctx, "notify run: publish", "pipeline_id", run.PipelineID, "err", err)
	}
}
