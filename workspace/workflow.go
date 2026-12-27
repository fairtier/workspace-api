package workspace

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/fairtier/workspace-api/core"
)

// WorkflowID is a strongly-typed identifier for workflows (UUID).
type WorkflowID string

func (id WorkflowID) String() string { return string(id) }

// WorkflowStepKind says what a workflow step runs.
type WorkflowStepKind string

const (
	StepKindPipeline       WorkflowStepKind = "pipeline"
	StepKindTransformation WorkflowStepKind = "transformation"
)

// Workflow run and step-run statuses. Runs use the same vocabulary as
// pipeline and transformation runs; a step can additionally be skipped,
// which is what every step after the first failure (or after a cancel)
// becomes. "cancelled" is a run stopped on request (CancelWorkflowRun): the
// workflow run, the step that was running, and that step's pipeline or
// transformation run. It is final, like success and failed, and announced by
// nobody: a person asked for it.
const (
	RunStatusPending   = "pending"
	RunStatusRunning   = "running"
	RunStatusSuccess   = "success"
	RunStatusFailed    = "failed"
	RunStatusSkipped   = "skipped"
	RunStatusCancelled = "cancelled"
)

// RunFinished reports whether a run status is final: nothing moves a run in
// it back to pending or running.
func RunFinished(status string) bool {
	return status == RunStatusSuccess || status == RunStatusFailed || status == RunStatusCancelled
}

// What a step that still fails after its retries does to the run.
const (
	// OnFailureStop skips every later step (the only behaviour before
	// per-step policies).
	OnFailureStop = "stop"
	// OnFailureContinue runs the later steps anyway; the run still ends
	// failed.
	OnFailureContinue = "continue"
)

// Bounds of a step's retry policy.
const (
	MaxStepRetries           = 5
	MaxStepRetryDelaySeconds = 3600
)

// Workflow run triggers.
const (
	WorkflowTriggerManual   = "manual"
	WorkflowTriggerSchedule = "schedule"
)

// MaxWorkflowSteps caps a workflow's length. A workflow is a short, linear
// chain; anything longer is a sign it wants to be two.
const MaxWorkflowSteps = 20

// Workflow is a named, ordered, linear list of steps, each running an
// existing pipeline or transformation, with at most one cron schedule. Steps
// run one after the other and the first failure stops the run.
//
// Like pipelines and transformations, a workflow is rendered to the box's
// git repositories (workflows/<slug>.yaml in the transformations repo, see
// WorkflowMirror) and edits made there are adopted back.
type Workflow struct {
	ID           WorkflowID
	CustomerSlug string
	// RepoFile is what the adopt pass last made of the resource's file in the
	// box repo (read surfaces only; RepoFiles on the service fills it).
	RepoFile RepoFileState
	// Name is the workflow's name (the API's slug): a lowercase DNS label,
	// unique per workspace and fixed at create (resource_name.go). It is the
	// path of its file in the box repo, workflows/<name>.yaml.
	Name string
	// DisplayName is what the Console shows and renames; unique per
	// workspace (as the name was before migration 000018).
	DisplayName string
	Description string
	// Schedule is a cron expression; empty means manual runs only.
	Schedule  string
	Enabled   bool
	Steps     []WorkflowStep
	CreatedAt time.Time
	UpdatedAt time.Time
	// Version moves on every change (resource_version.go).
	Version int64
	// IfVersion is transient: the version an update was made against, checked
	// by the store's write (the zero value checks nothing).
	IfVersion Precondition

	// Transient fields set by GetEnabledWorkflows.
	TriggerNow   bool
	PendingRunID string

	// Transient: the most recent run. ListWorkflowsByCustomer/GetWorkflow
	// consider every run; GetEnabledWorkflows only runs that left "pending",
	// which is the worker's cron baseline.
	LastRunAt     *time.Time
	LastRunStatus string
	// LastRunID and LastRunCancelRequestedAt are the most recent run's id
	// and cancel request (List/Get only): what a client cancels it by, and
	// whether it is already being stopped.
	LastRunID                string
	LastRunCancelRequestedAt *time.Time

	// Transient failure summary of the most recent run (List/Get only), set
	// when it failed: the one-line summary (ErrorSummary) of the failed
	// step's error (else the run's), and the failed step's position and
	// name when one failed.
	LastRunError           string
	LastFailedStepPosition *int
	LastFailedStepName     string

	// Transient warnings summary of the most recent run (List/Get only):
	// how many of its steps produced a pipeline run that reported warnings
	// (WorkflowStepRun.Warnings), and those warnings' distinct codes in step
	// order, at most maxLastRunWarningCodes. Set by SetLastRunWarnings.
	LastRunWarnedSteps  int
	LastRunWarningCodes []string
}

// maxLastRunWarningCodes caps Workflow.LastRunWarningCodes: a summary names
// the kinds of warning, and the step runs list every warning.
const maxLastRunWarningCodes = 10

// SetLastRunWarnings sets the most recent run's warnings summary from the
// warnings of each of its steps (one list per step, in step order).
func (w *Workflow) SetLastRunWarnings(steps [][]RunWarning) {
	w.LastRunWarnedSteps, w.LastRunWarningCodes = 0, nil
	seen := map[string]bool{}
	for _, ws := range steps {
		if len(ws) == 0 {
			continue
		}
		w.LastRunWarnedSteps++
		for _, rw := range ws {
			// A row the worker wrote itself was not normalised: a code that
			// is not snake_case is no code a client can key on.
			if seen[rw.Code] || !runWarningCodeRE.MatchString(rw.Code) || len(w.LastRunWarningCodes) == maxLastRunWarningCodes {
				continue
			}
			seen[rw.Code] = true
			w.LastRunWarningCodes = append(w.LastRunWarningCodes, rw.Code)
		}
	}
}

// maxLastRunErrorLen caps Workflow.LastRunError and a failure notification's
// error line.
const maxLastRunErrorLen = 200

// SetLastRun copies the most recent run's status, time and failure summary
// onto w.
func (w *Workflow) SetLastRun(run *WorkflowRun) {
	w.LastRunStatus = run.Status
	w.LastRunID, w.LastRunCancelRequestedAt = run.ID, run.CancelRequestedAt
	w.LastRunAt = &run.CreatedAt
	if run.StartedAt != nil {
		w.LastRunAt = run.StartedAt
	}
	w.LastRunError, w.LastFailedStepPosition, w.LastFailedStepName = "", nil, ""
	steps := make([][]RunWarning, 0, len(run.StepRuns))
	for _, sr := range run.StepRuns {
		steps = append(steps, sr.Warnings)
	}
	w.SetLastRunWarnings(steps)
	if run.Status != RunStatusFailed {
		return
	}
	msg := run.ErrorMessage
	if sr := run.failedStep(); sr != nil {
		pos := sr.Position
		w.LastFailedStepPosition, w.LastFailedStepName = &pos, sr.Name
		msg = cmp.Or(sr.ErrorMessage, msg)
	}
	w.LastRunError = ErrorSummary(msg, maxLastRunErrorLen)
}

// failedStep returns the first failed step run, or nil.
func (r *WorkflowRun) failedStep() *WorkflowStepRun {
	for i := range r.StepRuns {
		if r.StepRuns[i].Status == RunStatusFailed {
			return &r.StepRuns[i]
		}
	}
	return nil
}

// WorkflowStep is one entry in a workflow's step list. Exactly one of
// PipelineID / TransformationID is set, per Kind.
type WorkflowStep struct {
	Position         int
	Kind             WorkflowStepKind
	PipelineID       PipelineID
	TransformationID TransformationID

	// Read-only, filled by the store from the referenced row: its display
	// name, whether it is enabled and its name (slug). On an API save,
	// RefName may name the target instead of its id (resolveStepNames).
	Name       string
	RefEnabled bool
	RefName    string

	// The step's failure policy: how many times a failed attempt is run
	// again (0..MaxStepRetries), the delay before the first retry in seconds
	// (doubled before each further one, 0..MaxStepRetryDelaySeconds), and
	// what a step that still fails does (OnFailureStop, OnFailureContinue;
	// empty reads as stop).
	Retries           int
	RetryDelaySeconds int
	OnFailure         string
	// Keep is transient, on an API update only: the policy fields the
	// request left unset, which the save takes from the stored step that runs
	// the same target (README § "Complete operations": a field added later
	// is kept by an older client's update).
	Keep StepPolicyFields
}

// StepPolicyFields names a step's failure-policy fields (WorkflowStep.Keep).
type StepPolicyFields uint8

const (
	KeepRetries StepPolicyFields = 1 << iota
	KeepRetryDelay
	KeepOnFailure
)

// StepOnFailure is the step's on_failure, empty read as OnFailureStop.
func (s WorkflowStep) StepOnFailure() string {
	if s.OnFailure == "" {
		return OnFailureStop
	}
	return s.OnFailure
}

// keepStepPolicies fills each step's unset policy fields (Keep) from the
// stored step that runs the same target, or the defaults for a new one, and
// clears Keep.
func keepStepPolicies(steps []WorkflowStep, stored []WorkflowStep) {
	byTarget := make(map[string]WorkflowStep, len(stored))
	for _, st := range stored {
		byTarget[string(st.Kind)+"/"+st.RefID()] = st
	}
	for i := range steps {
		step := &steps[i]
		// A new step keeps the defaults: the zero step's policy.
		old := byTarget[string(step.Kind)+"/"+step.RefID()]
		if step.Keep&KeepRetries != 0 {
			step.Retries = old.Retries
		}
		if step.Keep&KeepRetryDelay != 0 {
			step.RetryDelaySeconds = old.RetryDelaySeconds
		}
		if step.Keep&KeepOnFailure != 0 {
			step.OnFailure = old.StepOnFailure()
		}
		step.Keep = 0
	}
}

// maxAttemptTime is the longest a step of this policy may legitimately stay
// running, given the longest one attempt may take: every attempt plus every
// retry's wait.
func (s WorkflowStep) maxAttemptTime(perAttempt time.Duration) time.Duration {
	total := perAttempt * time.Duration(s.Retries+1)
	delay := time.Duration(s.RetryDelaySeconds) * time.Second
	for range s.Retries {
		total += delay
		delay *= 2
	}
	return total
}

// RefID returns the id of whatever the step references.
func (s WorkflowStep) RefID() string {
	if s.Kind == StepKindPipeline {
		return string(s.PipelineID)
	}
	return string(s.TransformationID)
}

// NewWorkflowStep builds a step referencing refID by kind.
func NewWorkflowStep(kind WorkflowStepKind, refID string) WorkflowStep {
	step := WorkflowStep{Kind: kind}
	switch kind {
	case StepKindPipeline:
		step.PipelineID = PipelineID(refID)
	case StepKindTransformation:
		step.TransformationID = TransformationID(refID)
	}
	return step
}

// WorkflowRun records one execution of a workflow.
type WorkflowRun struct {
	ID           string
	WorkflowID   WorkflowID
	Status       string // "pending", "running", "success", "failed", "cancelled"
	Trigger      string // "manual", "schedule"
	StartedAt    *time.Time
	CompletedAt  *time.Time
	ErrorMessage string
	CreatedAt    time.Time
	StepRuns     []WorkflowStepRun
	// CancelRequestedAt is when a cancel of the run was asked for
	// (CancelWorkflowRun); nil when none was. Never taken from a report.
	CancelRequestedAt *time.Time
}

// WorkflowStepRun is a snapshot of one step within one run: kind, ref and
// name are copied at run time, so history survives edits and deletions.
// PipelineRunID / TransformationRunID link to the run the step produced; they
// are plain ids, not foreign keys, because the worker writes those rows on
// its own schedule.
type WorkflowStepRun struct {
	Position            int
	Kind                WorkflowStepKind
	RefID               string
	Name                string
	Status              string // "pending", "running", "success", "failed", "skipped", "cancelled"
	PipelineRunID       string
	TransformationRunID string
	StartedAt           *time.Time
	CompletedAt         *time.Time
	ErrorMessage        string
	// Warnings are those of the pipeline run the step produced
	// (PipelineRun.Warnings), read from that run: never stored with the step
	// and never taken from a report.
	Warnings []RunWarning
	// Attempt is the attempt the step is on or ended on: 1 for the first run
	// of its target, 2 for the first retry. 0: not started, or recorded
	// before attempts were counted; a report of 0 keeps the stored value.
	Attempt int
	// MaxAttempts is how many attempts the step was allowed in this run (its
	// retries + 1 when the run executed): a snapshot, like Name. 0: recorded
	// before it was kept. The first non-zero value stored stays; a report of
	// 0 is filled from the definition (fillMaxAttempts).
	MaxAttempts int
}

// WorkflowRunCursor is a keyset position in a workflow's newest-first run
// history: the page after it starts strictly below (CreatedAt, ID).
type WorkflowRunCursor struct {
	CreatedAt time.Time
	ID        string
}

// WorkflowRepository persists workflows, their steps, and their runs.
type WorkflowRepository interface {
	// CreateWorkflow inserts the workflow and its steps atomically, setting
	// w.ID. A duplicate name in the workspace is ErrWorkflowAlreadyExists.
	CreateWorkflow(ctx context.Context, w *Workflow) error
	// GetWorkflow returns the workflow with its steps (names resolved).
	GetWorkflow(ctx context.Context, id WorkflowID) (*Workflow, error)
	// GetWorkflowByName returns a workspace's workflow by its name (slug);
	// ErrWorkflowNotFound when there is none.
	GetWorkflowByName(ctx context.Context, customerSlug, name string) (*Workflow, error)
	ListWorkflowsByCustomer(ctx context.Context, customerSlug string) ([]Workflow, error)
	// UpdateWorkflow rewrites the workflow and replaces its steps atomically.
	UpdateWorkflow(ctx context.Context, w *Workflow) error
	// SetWorkflowEnabled sets only the enabled flag (and updated_at), and
	// returns the version it left the workflow at.
	// SetWorkflowEnabled and DeleteWorkflow refuse a write against a
	// version the workflow is not at (*ErrVersionConflict) when pre names one.
	SetWorkflowEnabled(ctx context.Context, id WorkflowID, enabled bool, at time.Time, pre Precondition) (int64, error)
	DeleteWorkflow(ctx context.Context, id WorkflowID, pre Precondition) error

	// GetEnabledWorkflows returns every enabled workflow plus any disabled
	// one with a pending run, with TriggerNow/PendingRunID and the cron
	// baseline (LastRunAt/LastRunStatus) set (worker-facing).
	GetEnabledWorkflows(ctx context.Context, customerSlug string) ([]Workflow, error)

	// GetPendingWorkflowRun returns the oldest pending run, or (nil, nil).
	GetPendingWorkflowRun(ctx context.Context, id WorkflowID) (*WorkflowRun, error)
	// CreateWorkflowRun inserts a run (no step runs), setting run.ID when
	// empty.
	CreateWorkflowRun(ctx context.Context, run *WorkflowRun) error
	// UpsertWorkflowRun inserts or updates the run by id together with its
	// step runs (upserted by position), atomically. A run id that already belongs
	// to another workflow is ErrWorkflowRunNotFound; a step run whose
	// pipeline_run_id is a recorded run of a pipeline other than the step's
	// is *ErrInvalidWorkflow, and nothing is written. A run not recorded yet
	// is accepted (the worker reports the two in no fixed order); the reads
	// join a step's pipeline run only when it is the step's pipeline's.
	// A report of a pending or running run whose row is already finished
	// (success, failed, cancelled) is ErrRunFinished, and nothing is
	// written: a late progress report never moves a run back. So is any
	// report but a cancelled one of a cancelled run: a cancel is final.
	UpsertWorkflowRun(ctx context.Context, run *WorkflowRun) error
	// CancelWorkflowRun cancels a run of workflow id, atomically under the
	// run's row lock: a pending run becomes cancelled (completed at at, with
	// message as its error), a running one gets CancelRequestedAt = at
	// unless it has one already. It returns the run as it then is, step runs
	// included. A run that is not the workflow's is ErrWorkflowRunNotFound;
	// a finished one is ErrRunFinished, and nothing is written.
	CancelWorkflowRun(ctx context.Context, id WorkflowID, runID string, at time.Time, message string) (*WorkflowRun, error)
	// WorkflowRunCancelRequested reports whether the run is to be stopped:
	// it is cancelled, or a cancel of it was asked for. A run that does not
	// exist is false.
	WorkflowRunCancelRequested(ctx context.Context, runID string) (bool, error)
	// ClaimWorkflowRunFailure is PipelineRepository's
	// ClaimPipelineRunFailure for workflow runs: true at most once per
	// failed run, so concurrent failed reports, a repeated report, or the
	// stuck-run sweep and a late report announce the failure once. A run
	// a person asked to cancel is never claimed: it may still end failed
	// (its worker failed before it heard), but nobody is told.
	ClaimWorkflowRunFailure(ctx context.Context, runID string) (bool, error)
	// ListWorkflowRuns returns up to limit runs newest first, strictly older
	// than after when it is non-nil, with their step runs.
	ListWorkflowRuns(ctx context.Context, id WorkflowID, limit int, after *WorkflowRunCursor) ([]WorkflowRun, error)
	// ListRunningWorkflowRuns returns the workspace's runs whose status is
	// "running", with their step runs, for the stuck-run sweep to judge.
	ListRunningWorkflowRuns(ctx context.Context, customerSlug string) ([]WorkflowRun, error)
	// FailStuckWorkflowRun is the stuck-run sweep's write, atomic like the
	// pipeline and transformation sweeps' conditional UPDATEs: under the
	// run's row lock it reads the run again with its step runs and, only if
	// it is still "running", hands that state to fail. fail returns false
	// when the run is no longer stuck; otherwise it has turned the run into
	// its failed form (or, for a run being cancelled, its cancelled form),
	// which is written in the same transaction. A report
	// that landed after the sweep's list (a success, a step transition) is
	// what fail judges, never overwritten. It returns the failed run, or nil
	// when nothing was written.
	FailStuckWorkflowRun(ctx context.Context, runID string, fail func(run *WorkflowRun) bool) (*WorkflowRun, error)
}

// TransformationReader is the narrow transformation lookup the workflow
// service needs to validate step references.
type TransformationReader interface {
	GetTransformation(ctx context.Context, id TransformationID) (*Transformation, error)
}

// WorkflowService orchestrates workflow CRUD, manual triggers, and run
// reporting. It never executes anything: the box's dlt-worker does.
type WorkflowService struct {
	Workspaces      Resolver
	Workflows       WorkflowRepository
	Pipelines       PipelineReader
	Transformations TransformationReader
	// Notifications, when set, raises an in-app notification when a run
	// becomes failed. Optional (nil = no notifications).
	Notifications Notifier
	// Alerts, when set, sends a failed run's out-of-band alerts (the failure
	// webhook). Optional (nil = none). See FailureAlerter.
	Alerts FailureAlerter
	// Mirror, when set, renders workflows into the box's transformations
	// repo on the request path: create, update, enable/disable and delete
	// converge the repo synchronously, and a failed commit hard-fails the
	// save with the row compensated back — TransformationService.Mirror's
	// contract.
	Mirror WorkflowMirrorer
	// Users resolves the acting user so mirrored commits carry them as git
	// author. Optional.
	Users UserReader
	// Schemas serialises the saves with the adopt passes and the pipeline
	// and transformation saves (HoldSaves). Nil: no lock.
	Schemas *TransformationSchemas
	// FileStates reads a workflow's file on the default branch for an
	// agent's trigger and save (agent_run_files.go). Nil: the row decides
	// alone.
	FileStates WorkflowFileStates
	// PipelineFileStates and TransformationFileStates read a step's
	// target's file for an agent's trigger (refuseAgentRunSteps). Nil: its
	// row decides alone.
	PipelineFileStates       PipelineFileStates
	TransformationFileStates TransformationFileStates
	// RepoFiles fills the read surfaces' RepoFile from the render
	// bookkeeping. Nil leaves it empty.
	RepoFiles WorkflowDefinitionRenderReader
	Logger    *slog.Logger
}

// commitMirror converges the box repo on the request path. deleted, when
// set, is the workflow the caller just deleted.
func (s *WorkflowService) commitMirror(ctx context.Context, callerID core.UserID, customerSlug string, deleted *Workflow) error {
	if s.Mirror == nil {
		return nil
	}
	author := resolveCommitAuthor(ctx, s.Users, callerID)
	ctx, cancel := context.WithTimeout(ctx, gitPrimarySyncTimeout)
	defer cancel()
	var err error
	if deleted != nil {
		err = s.Mirror.SyncCustomerAfterDelete(ctx, customerSlug, author, deleted)
	} else {
		err = s.Mirror.SyncCustomer(ctx, customerSlug, author)
	}
	if err != nil {
		return fmt.Errorf("commit workflow definitions to the box repo: %w", err)
	}
	return nil
}

// commitOrCompensate is the git-first save tail: converge the repo and, on
// failure, roll the row back so the failed save leaves no state. A failed
// compensation is logged, not returned.
func (s *WorkflowService) commitOrCompensate(ctx context.Context, callerID core.UserID, customerSlug, op string, id WorkflowID, name string, deleted *Workflow, compensate func(context.Context) error) error {
	// The saved workflow is newer intent than a commit to its file
	// (PipelineService.commitOrCompensate).
	ctx = withSavedResource(ctx, planeWorkflows, string(id), name)
	err := s.commitMirror(ctx, callerID, customerSlug, deleted)
	if err == nil {
		return nil
	}
	if compErr := compensate(ctx); compErr != nil && s.Logger != nil {
		s.Logger.ErrorContext(ctx, "git-first workflow "+op+": failed to compensate row after mirror failure; converge will heal", "workflow_id", id, "error", compErr)
	}
	return err
}

// recentWorkflowRuns is how many runs GetWorkflow returns.
const recentWorkflowRuns = 10

// Page size bounds for ListWorkflowRuns.
const (
	defaultWorkflowRunPage = 20
	maxWorkflowRunPage     = 100
)

// ownedWorkflow resolves the caller's workspace and the workflow, returning
// ErrWorkflowNotFound for another tenant's workflow.
func (s *WorkflowService) ownedWorkflow(ctx context.Context, callerID core.UserID, id WorkflowID) (*Workspace, *Workflow, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, nil, fmt.Errorf("get customer: %w", err)
	}
	w, err := s.Workflows.GetWorkflow(ctx, id)
	if err != nil {
		return nil, nil, fmt.Errorf("get workflow: %w", err)
	}
	if w.CustomerSlug != ws.Slug {
		return nil, nil, ErrWorkflowNotFound
	}
	return ws, w, nil
}

// CreateWorkflow creates a new, enabled workflow in the caller's workspace.
func (s *WorkflowService) CreateWorkflow(ctx context.Context, callerID core.UserID, w *Workflow) (*Workflow, error) {
	// Under the saves lock, with the adopt passes and the other kinds'
	// saves: a step can't name a target a delete is removing.
	ctx, unlock := s.Schemas.HoldSaves(ctx)
	defer unlock()
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}
	if IsAgentCall(ctx) && w.Enabled {
		return nil, &ErrAgentMayNotStart{Msg: msgAgentCreatesDisabledWorkflow}
	}
	if err := s.resolveStepNames(ctx, ws.Slug, w.Steps); err != nil {
		return nil, err
	}
	keepStepPolicies(w.Steps, nil)
	if err := s.validateWorkflow(ctx, ws.Slug, w); err != nil {
		return nil, err
	}
	if err := s.nameWorkflow(ctx, ws.Slug, w); err != nil {
		return nil, err
	}

	w.CustomerSlug = ws.Slug
	now := time.Now()
	w.CreatedAt = now
	w.UpdatedAt = now

	if err := s.Workflows.CreateWorkflow(ctx, w); err != nil {
		return nil, fmt.Errorf("create workflow: %w", err)
	}
	if err := s.commitOrCompensate(ctx, callerID, ws.Slug, "create", w.ID, w.Name, nil, func(ctx context.Context) error {
		return s.Workflows.DeleteWorkflow(ctx, w.ID, Precondition{})
	}); err != nil {
		return nil, err
	}
	return s.reload(ctx, w)
}

// nameWorkflow settles a new workflow's name and display name. A name given
// is checked; none is derived from the display name and made free with -2,
// -3 …. An empty display name is the name.
func (s *WorkflowService) nameWorkflow(ctx context.Context, customerSlug string, w *Workflow) error {
	taken := map[string]bool{}
	if w.Name == "" {
		existing, err := s.Workflows.ListWorkflowsByCustomer(ctx, customerSlug)
		if err != nil {
			return fmt.Errorf("list workflows: %w", err)
		}
		for _, e := range existing {
			taken[e.Name] = true
		}
	}
	name, msg := newResourceName(w.Name, w.DisplayName, "workflow", "workflow", func(n string) bool { return taken[n] })
	if msg != "" {
		return &ErrInvalidWorkflow{Field: "slug", Msg: msg}
	}
	w.Name = name
	if w.DisplayName == "" {
		w.DisplayName = w.Name
	}
	return nil
}

// keepWorkflowName holds an update to the workflow's name, which is fixed at
// create: one given must be the workflow's (a precondition), and an empty
// display name keeps the current one.
func keepWorkflowName(w, existing *Workflow) error {
	if w.Name != "" && w.Name != existing.Name {
		return &ErrInvalidWorkflow{Field: "slug", Msg: nameChangeMsg("workflow", existing.Name)}
	}
	w.Name = existing.Name
	if w.DisplayName == "" {
		w.DisplayName = existing.DisplayName
	}
	return nil
}

// reload is a save's answer: the workflow as stored, read back the way
// GetWorkflow reads it (withRecentRuns), still under the saves hold, so that
// every write answers with what a read then shows (resolved step names, the
// last-run fields, its file's state in git). The save is done when it is
// called; a failed read says so.
func (s *WorkflowService) reload(ctx context.Context, w *Workflow) (*Workflow, error) {
	fresh, err := s.Workflows.GetWorkflow(ctx, w.ID)
	if err != nil {
		return nil, fmt.Errorf("workflow saved, but reading it back failed: %w", err)
	}
	fresh, _, err = s.withRecentRuns(ctx, fresh)
	if err != nil {
		return nil, fmt.Errorf("workflow saved, but reading it back failed: %w", err)
	}
	return fresh, nil
}

// ListWorkflows returns all workflows of the caller's workspace.
func (s *WorkflowService) ListWorkflows(ctx context.Context, callerID core.UserID) ([]Workflow, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}
	workflows, err := s.Workflows.ListWorkflowsByCustomer(ctx, ws.Slug)
	if err != nil {
		return nil, fmt.Errorf("list workflows: %w", err)
	}
	for i := range workflows {
		workflows[i].LastRunError = ErrorSummary(workflows[i].LastRunError, maxLastRunErrorLen)
	}
	if err := withWorkflowRepoFiles(ctx, s.RepoFiles, ws.Slug, workflows); err != nil {
		return nil, err
	}
	return workflows, nil
}

// GetWorkflow returns a workflow with its most recent runs, verifying
// ownership.
func (s *WorkflowService) GetWorkflow(ctx context.Context, callerID core.UserID, id WorkflowID) (*Workflow, []WorkflowRun, error) {
	_, w, err := s.ownedWorkflow(ctx, callerID, id)
	if err != nil {
		return nil, nil, err
	}
	return s.withRecentRuns(ctx, w)
}

// withRecentRuns returns w with its most recent runs.
func (s *WorkflowService) withRecentRuns(ctx context.Context, w *Workflow) (*Workflow, []WorkflowRun, error) {
	runs, err := s.Workflows.ListWorkflowRuns(ctx, w.ID, recentWorkflowRuns, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("list recent workflow runs: %w", err)
	}
	// The list view's last-run fields, from the newest run.
	if len(runs) > 0 {
		w.SetLastRun(&runs[0])
	}
	one := []Workflow{*w}
	if err := withWorkflowRepoFiles(ctx, s.RepoFiles, w.CustomerSlug, one); err != nil {
		return nil, nil, err
	}
	w.RepoFile = one[0].RepoFile
	return w, runs, nil
}

// GetWorkflowByName returns the caller's workspace's workflow by its name
// (slug), with its most recent runs.
func (s *WorkflowService) GetWorkflowByName(ctx context.Context, callerID core.UserID, name string) (*Workflow, []WorkflowRun, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, nil, fmt.Errorf("get customer: %w", err)
	}
	if !ValidResourceName(name) {
		return nil, nil, ErrWorkflowNotFound
	}
	w, err := s.Workflows.GetWorkflowByName(ctx, ws.Slug, name)
	if err != nil {
		return nil, nil, fmt.Errorf("get workflow: %w", err)
	}
	return s.withRecentRuns(ctx, w)
}

// UpdateWorkflow replaces a workflow's definition, verifying ownership.
func (s *WorkflowService) UpdateWorkflow(ctx context.Context, callerID core.UserID, w *Workflow) (*Workflow, error) {
	// Under the saves lock, with the adopt passes and the other kinds'
	// saves: a step can't name a target a delete is removing.
	ctx, unlock := s.Schemas.HoldSaves(ctx)
	defer unlock()
	ws, existing, err := s.ownedWorkflow(ctx, callerID, w.ID)
	if err != nil {
		return nil, err
	}
	if err := keepWorkflowName(w, existing); err != nil {
		return nil, err
	}
	// Refused before anything is checked or written; the store's write
	// checks again, against writers outside the saves hold.
	if err := w.IfVersion.Check("workflow", existing.Version); err != nil {
		return nil, err
	}
	if err := s.refuseAgentEnable(ctx, ws.Slug, existing, w.Enabled); err != nil {
		return nil, err
	}
	if err := s.resolveStepNames(ctx, ws.Slug, w.Steps); err != nil {
		return nil, err
	}
	// A policy field the request leaves unset keeps the stored step's.
	keepStepPolicies(w.Steps, existing.Steps)
	if err := s.validateWorkflow(ctx, ws.Slug, w); err != nil {
		return nil, err
	}

	w.CustomerSlug = ws.Slug
	w.CreatedAt = existing.CreatedAt
	w.UpdatedAt = time.Now()

	if err := s.Workflows.UpdateWorkflow(ctx, w); err != nil {
		return nil, fmt.Errorf("update workflow: %w", err)
	}
	if err := s.commitOrCompensate(ctx, callerID, ws.Slug, "update", w.ID, existing.Name, nil, func(ctx context.Context) error {
		// Only over this save's own write (see PipelineService.finishUpdate).
		existing.IfVersion = IfVersion(w.Version)
		return s.Workflows.UpdateWorkflow(ctx, existing)
	}); err != nil {
		return nil, err
	}
	return s.reload(ctx, w)
}

// SetWorkflowEnabled turns a workflow's schedule on or off, verifying
// ownership, without touching its definition. pre, when set, must be its
// version (*ErrVersionConflict otherwise).
func (s *WorkflowService) SetWorkflowEnabled(ctx context.Context, callerID core.UserID, id WorkflowID, enabled bool, pre Precondition) (*Workflow, error) {
	// Under the saves lock, with the adopt passes and the other kinds'
	// saves: a step can't name a target a delete is removing.
	ctx, unlock := s.Schemas.HoldSaves(ctx)
	defer unlock()
	ws, w, err := s.ownedWorkflow(ctx, callerID, id)
	if err != nil {
		return nil, err
	}
	if err := pre.Check("workflow", w.Version); err != nil {
		return nil, err
	}
	if err := s.refuseAgentEnable(ctx, ws.Slug, w, enabled); err != nil {
		return nil, err
	}
	version, err := s.Workflows.SetWorkflowEnabled(ctx, id, enabled, time.Now(), pre)
	if err != nil {
		return nil, fmt.Errorf("set workflow enabled: %w", err)
	}
	if err := s.commitOrCompensate(ctx, callerID, ws.Slug, "set enabled", id, w.Name, nil, func(ctx context.Context) error {
		// Only over this change's own write (see PipelineService.finishUpdate).
		_, err := s.Workflows.SetWorkflowEnabled(ctx, id, w.Enabled, w.UpdatedAt, IfVersion(version))
		return err
	}); err != nil {
		return nil, err
	}
	return s.reload(ctx, w)
}

// DeleteWorkflow deletes a workflow and its run history, verifying
// ownership. pre, when set, must be its version (*ErrVersionConflict
// otherwise).
func (s *WorkflowService) DeleteWorkflow(ctx context.Context, callerID core.UserID, id WorkflowID, pre Precondition) error {
	// Under the saves lock, with the adopt passes and the other kinds'
	// saves: a step can't name a target a delete is removing.
	ctx, unlock := s.Schemas.HoldSaves(ctx)
	defer unlock()
	ws, existing, err := s.ownedWorkflow(ctx, callerID, id)
	if err != nil {
		return err
	}
	if err := pre.Check("workflow", existing.Version); err != nil {
		return err
	}
	if err := s.Workflows.DeleteWorkflow(ctx, id, pre); err != nil {
		return fmt.Errorf("delete workflow: %w", err)
	}
	// Compensation re-inserts the definition; the run history is already
	// gone (FK cascade), the same loss as a successful delete. The id is kept
	// when the store can import, so the file the failed commit left behind
	// still names this workflow.
	return s.commitOrCompensate(ctx, callerID, ws.Slug, "delete", id, existing.Name, existing, func(ctx context.Context) error {
		if imp, ok := s.Workflows.(WorkflowImporter); ok {
			return imp.ImportWorkflow(ctx, existing)
		}
		return s.Workflows.CreateWorkflow(ctx, existing)
	})
}

// TriggerWorkflow queues a "pending" manual run, verifying ownership. The
// worker picks it up on its next poll — even when the workflow is disabled:
// disabling stops the schedule, not a run a person just asked for (the
// pipeline rule). An agent runs only an enabled workflow (agentcall.go). A
// run already pending satisfies the trigger.
func (s *WorkflowService) TriggerWorkflow(ctx context.Context, callerID core.UserID, id WorkflowID) (*WorkflowRun, error) {
	if IsAgentCall(ctx) {
		// Read and queue under the saves hold, which SetWorkflowEnabled,
		// UpdateWorkflow and the adopt pass take too: a disable made
		// meanwhile is seen (TriggerPipeline).
		var unlock func()
		ctx, unlock = s.Schemas.HoldSaves(ctx)
		defer unlock()
	}
	ws, w, err := s.ownedWorkflow(ctx, callerID, id)
	if err != nil {
		return nil, err
	}
	if err := s.refuseAgentRun(ctx, ws.Slug, w); err != nil {
		return nil, err
	}
	if err := s.refuseAgentRunSteps(ctx, ws.Slug, w); err != nil {
		return nil, err
	}
	// A workflow whose every step was deleted with its target is never
	// served to the worker, so a run queued for it would wait forever.
	if len(w.Steps) == 0 {
		return nil, ErrWorkflowHasNoSteps
	}

	if pending, err := s.Workflows.GetPendingWorkflowRun(ctx, id); err != nil {
		return nil, fmt.Errorf("get pending workflow run: %w", err)
	} else if pending != nil {
		return pending, nil
	}

	run := &WorkflowRun{
		WorkflowID: id,
		Status:     RunStatusPending,
		Trigger:    WorkflowTriggerManual,
		CreatedAt:  time.Now(),
	}
	if err := s.Workflows.CreateWorkflowRun(ctx, run); err != nil {
		return nil, fmt.Errorf("create workflow run: %w", err)
	}
	return run, nil
}

// refuseAgentRun is PipelineService.refuseAgentRun for a workflow.
func (s *WorkflowService) refuseAgentRun(ctx context.Context, customerSlug string, w *Workflow) error {
	switch {
	case !IsAgentCall(ctx):
		return nil
	case !w.Enabled:
		return &ErrAgentMayNotStart{Msg: msgAgentRunsDisabledWorkflow}
	case s.FileStates == nil:
		return nil
	}
	st, err := s.FileStates.WorkflowFileState(ctx, customerSlug, w)
	return agentRunVerdict("workflow", st, err)
}

// ListWorkflowRuns pages through a workflow's runs newest first, verifying
// ownership. It returns the page and the token of the next one ("" at the
// end).
func (s *WorkflowService) ListWorkflowRuns(ctx context.Context, callerID core.UserID, id WorkflowID, pageSize int, pageToken string) ([]WorkflowRun, string, error) {
	if _, _, err := s.ownedWorkflow(ctx, callerID, id); err != nil {
		return nil, "", err
	}
	after, err := decodeWorkflowRunCursor(pageToken)
	if err != nil {
		return nil, "", err
	}
	limit := clampPageSize(pageSize)

	// One extra row says whether another page exists without a count query.
	runs, err := s.Workflows.ListWorkflowRuns(ctx, id, limit+1, after)
	if err != nil {
		return nil, "", fmt.Errorf("list workflow runs: %w", err)
	}
	if len(runs) <= limit {
		return runs, "", nil
	}
	runs = runs[:limit]
	last := runs[limit-1]
	return runs, encodeWorkflowRunCursor(WorkflowRunCursor{CreatedAt: last.CreatedAt, ID: last.ID}), nil
}

// errCancelledBeforeStart is the error recorded on a run cancelled while it
// was still pending.
const errCancelledBeforeStart = "cancelled before it started"

// CancelWorkflowRun stops a run of the caller's workflow that has not
// finished: a pending run is cancelled at once, a running one is marked for
// the worker, which stops it (ReportWorkflowRun answers cancel_requested;
// SweepStuckRuns cancels one whose worker never does). A finished run is
// ErrRunFinished. Nothing is announced: a person asked for it. An agent may
// cancel too: stopping a run starts no data flow.
func (s *WorkflowService) CancelWorkflowRun(ctx context.Context, callerID core.UserID, id WorkflowID, runID string) (*WorkflowRun, error) {
	if _, _, err := s.ownedWorkflow(ctx, callerID, id); err != nil {
		return nil, err
	}
	if _, err := uuid.Parse(runID); err != nil {
		return nil, ErrWorkflowRunNotFound
	}
	run, err := s.Workflows.CancelWorkflowRun(ctx, id, runID, time.Now(), errCancelledBeforeStart)
	if errors.Is(err, ErrRunFinished) {
		return nil, ErrWorkflowRunAlreadyFinished
	}
	if err != nil {
		return nil, fmt.Errorf("cancel workflow run: %w", err)
	}
	if run.Status == RunStatusCancelled {
		recordWorkflowRun(ctx, run)
	}
	return run, nil
}

func clampPageSize(n int) int {
	switch {
	case n <= 0:
		return defaultWorkflowRunPage
	case n > maxWorkflowRunPage:
		return maxWorkflowRunPage
	default:
		return n
	}
}

// GetWorkflowConfigs returns the workflows the worker should act on
// (worker-facing). Omitted:
//   - workflows left without steps (every target deleted): there is nothing
//     to run. A run queued for one is failed here, or it would stay pending
//     forever.
//   - workflows whose latest started run is still "running": the worker must
//     not start a second run beside it. A run that never reports again is
//     failed by the stuck-run sweep, after which the workflow reappears.
func (s *WorkflowService) GetWorkflowConfigs(ctx context.Context, customerSlug string) ([]Workflow, error) {
	workflows, err := s.Workflows.GetEnabledWorkflows(ctx, customerSlug)
	if err != nil {
		return nil, fmt.Errorf("get enabled workflows: %w", err)
	}
	out := workflows[:0]
	for _, w := range workflows {
		switch {
		case len(w.Steps) == 0:
			if w.PendingRunID != "" {
				s.failStrandedRun(ctx, &w)
			}
		case w.LastRunStatus == RunStatusRunning:
			// Withheld until that run finishes.
		default:
			out = append(out, w)
		}
	}
	return out, nil
}

// errNoStepsLeft is the error recorded on a run queued for a workflow that
// then lost every step.
const errNoStepsLeft = "not run: every step of this workflow was removed (its pipelines or transformations were deleted) before the run started"

// failStrandedRun fails the pending run of a workflow without steps.
// Best-effort: an error is logged and the next poll retries.
func (s *WorkflowService) failStrandedRun(ctx context.Context, w *Workflow) {
	now := time.Now()
	run := &WorkflowRun{
		ID: w.PendingRunID, WorkflowID: w.ID, Status: RunStatusFailed, Trigger: WorkflowTriggerManual,
		StartedAt: &now, CompletedAt: &now, ErrorMessage: errNoStepsLeft,
	}
	err := s.recordFailure(ctx, w, run)
	if errors.Is(err, ErrRunFinished) {
		// Cancelled meanwhile: nothing left to fail.
		return
	}
	if err != nil && s.Logger != nil {
		s.Logger.WarnContext(ctx, "fail stranded workflow run", "workflow_id", w.ID, "run_id", run.ID, "err", err)
	}
}

// recordFailure upserts a run the server itself failed and announces the
// failure once per run, as a worker report would. The run is failed and
// committed once the upsert returns, so the announcement goes out even if a
// shutdown cancels ctx then: no later pass would find the run again.
func (s *WorkflowService) recordFailure(ctx context.Context, w *Workflow, run *WorkflowRun) error {
	if err := s.Workflows.UpsertWorkflowRun(ctx, run); err != nil {
		return err
	}
	s.announceFailure(context.WithoutCancel(ctx), w, run)
	return nil
}

// announceFailure announces a failed run if this caller is the first to
// claim its failure (ClaimWorkflowRunFailure). When the claim itself fails
// the failure is announced anyway, as for pipelines: a duplicate is the
// lesser harm than a failure nobody hears of.
func (s *WorkflowService) announceFailure(ctx context.Context, w *Workflow, run *WorkflowRun) {
	if s.Notifications == nil && s.Alerts == nil {
		return
	}
	first, err := s.Workflows.ClaimWorkflowRunFailure(ctx, run.ID)
	if err != nil {
		if s.Logger != nil {
			s.Logger.WarnContext(ctx, "notify workflow run: claim failure", "workflow_id", w.ID, "run_id", run.ID, "err", err)
		}
		first = true
	}
	if first {
		s.notifyFailure(ctx, w, run)
	}
}

// WorkflowStuckPolicy decides when a "running" workflow run is dead.
//
// A workflow run is not one long job but a sequence of steps, and the worker
// reports every transition: the run when it starts, each step as "running"
// (with started_at) when it begins and again when it ends. So the age of the
// run says nothing — a healthy workflow of 20 long pipeline steps can run for
// days — while the age of its current step and of its last transition do:
//
//   - a step "running" for longer than StepTimeout is past anything the
//     worker allows one attempt of a step (StuckRunTimeoutFor, the pipeline
//     sweep's own derivation from the worker's limits), times the step's
//     attempts plus its retries' waits (the step run's MaxAttempts snapshot,
//     else WorkflowStep.Retries; runStep); 0 turns this
//     rule off, as a worker without a time limit leaves no age that proves a
//     step dead;
//   - a run with no step "running" whose last transition (run start, or any
//     step's start/end) is older than IdleGrace is dead: the worker moves
//     from one step straight to the next.
//
// A run whose cancel was asked for (CancelRequestedAt) is also ended when
// the cancel is older than IdleGrace: a worker that acts on cancels stops a
// run within seconds, so one that has not is gone or predates cancel. Such a
// run, stuck or ignored, ends "cancelled", not "failed".
type WorkflowStuckPolicy struct {
	StepTimeout time.Duration
	// IdleGrace; 0 = DefaultWorkflowIdleGrace.
	IdleGrace time.Duration
}

// DefaultWorkflowIdleGrace is how long a running workflow run may go with no
// step running and no transition reported. The worker moves straight from
// one step to the next, so this only has to cover a lost report being
// retried and a slow poll; callers add their sweep interval on top.
const DefaultWorkflowIdleGrace = 15 * time.Minute

// errStuckStep and errStuckIdle are the errors recorded on a run failed by
// the stuck-run sweep.
const (
	errStuckStep = "no report from the worker: step %d has been running for %s, longer than the worker allows one step (%s); the run was marked failed (the worker probably restarted or was killed mid-run)"
	errStuckIdle = "no report from the worker for %s since its last step transition, with no step running: the run was marked failed (the worker probably restarted or was killed mid-run)"
	// errCancelUnheeded is recorded on a run being cancelled that the
	// worker did not stop.
	errCancelUnheeded = "cancelled: the worker did not stop the run within %s of the cancel (it may predate cancel, or be gone); the running step's pipeline or transformation run is left to finish and records its own outcome (cancelled, if it never reports one)"
)

// SweepStuckRuns ends the workspace's "running" workflow runs that policy
// finds dead: the run and its running step become failed (cancelled, for a
// run whose cancel was asked for), steps that never started become skipped,
// and a failure is announced once. It returns how many runs it ended.
//
// The list only picks the candidates. Each is judged again on the state
// FailStuckWorkflowRun reads under the run's row lock, so a report that
// lands between the list and the write (a success, the next step starting)
// keeps the run, as the pipeline and transformation sweeps' conditional
// UPDATEs do.
func (s *WorkflowService) SweepStuckRuns(ctx context.Context, customerSlug string, policy WorkflowStuckPolicy) (int, error) {
	runs, err := s.Workflows.ListRunningWorkflowRuns(ctx, customerSlug)
	if err != nil {
		return 0, fmt.Errorf("list running workflow runs: %w", err)
	}
	ended := 0
	for i := range runs {
		done, err := s.sweepRun(ctx, &runs[i], policy)
		if err != nil {
			return ended, err
		}
		if done {
			ended++
		}
	}
	return ended, nil
}

// sweepRun ends one candidate of SweepStuckRuns if policy, judged again
// under the run's row lock, finds it dead, and reports whether it did.
func (s *WorkflowService) sweepRun(ctx context.Context, candidate *WorkflowRun, policy WorkflowStuckPolicy) (bool, error) {
	w, err := s.Workflows.GetWorkflow(ctx, candidate.WorkflowID)
	if errors.Is(err, ErrWorkflowNotFound) {
		// Deleted meanwhile: its runs went with it.
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("get workflow: %w", err)
	}
	if _, stuck := policy.stuck(candidate, w, time.Now()); !stuck {
		return false, nil
	}
	run, err := s.Workflows.FailStuckWorkflowRun(ctx, candidate.ID, func(run *WorkflowRun) bool {
		now := time.Now()
		msg, stuck := policy.stuck(run, w, now)
		if stuck {
			endStuckRun(run, w, msg, now)
		}
		return stuck
	})
	if err != nil {
		return false, fmt.Errorf("fail stuck workflow run: %w", err)
	}
	if run == nil {
		return false, nil
	}
	workflowRunsStuck.Add(ctx, 1, metric.WithAttributes(attrRunStatus.String(run.Status)))
	recordWorkflowRun(ctx, run)
	if run.Status == RunStatusFailed {
		// Committed: announced even if a shutdown cancels ctx now, as no
		// later pass would find the run again.
		s.announceFailure(context.WithoutCancel(ctx), w, run)
	}
	return true, nil
}

// idleGrace is IdleGrace, or its default.
func (p WorkflowStuckPolicy) idleGrace() time.Duration {
	if p.IdleGrace <= 0 {
		return DefaultWorkflowIdleGrace
	}
	return p.IdleGrace
}

// stuck reports whether run of workflow w is to be ended at now, and the
// error to record.
func (p WorkflowStuckPolicy) stuck(run *WorkflowRun, w *Workflow, now time.Time) (string, bool) {
	if c := run.CancelRequestedAt; c != nil && now.Sub(*c) > p.idleGrace() {
		return fmt.Sprintf(errCancelUnheeded, p.idleGrace()), true
	}
	last := run.CreatedAt
	if run.StartedAt != nil {
		last = laterOf(last, *run.StartedAt)
	}
	for _, sr := range run.StepRuns {
		if sr.Status == RunStatusRunning {
			return p.stuckStep(sr, runStep(w, sr), last, now)
		}
		if sr.StartedAt != nil {
			last = laterOf(last, *sr.StartedAt)
		}
		if sr.CompletedAt != nil {
			last = laterOf(last, *sr.CompletedAt)
		}
	}
	if idle := now.Sub(last); idle > p.idleGrace() {
		return fmt.Sprintf(errStuckIdle, idle.Round(time.Minute)), true
	}
	return "", false
}

// runStep is the failure policy a step run runs under, for timing it: its
// own snapshot of the attempts it was allowed (MaxAttempts, migration
// 000032) when it has one, so an edit of the step's retries during the run
// neither cuts its timeout short nor stretches it. The retry delay has no
// snapshot and comes from stepAt. A step run without the snapshot (recorded
// before it, and not yet reported since) takes stepAt's retries.
func runStep(w *Workflow, sr WorkflowStepRun) WorkflowStep {
	st := stepAt(w, sr)
	if sr.MaxAttempts > 0 {
		st.Retries = sr.MaxAttempts - 1
	}
	return st
}

// stepAt is w's step that a step run ran: the one at its position, when it
// still runs the same target. A step changed since gets no retries and no
// delay: its timeout is one attempt's, the policy of before per-step retries.
func stepAt(w *Workflow, sr WorkflowStepRun) WorkflowStep {
	for _, st := range w.Steps {
		if st.Position == sr.Position && st.Kind == sr.Kind && st.RefID() == sr.RefID {
			return st
		}
	}
	return WorkflowStep{}
}

// stuckStep judges a run by its running step, timed from its own start (the
// run's last transition before it, if the worker sent none): one attempt's
// limit times the step's attempts, plus its retries' waits.
func (p WorkflowStuckPolicy) stuckStep(sr WorkflowStepRun, step WorkflowStep, fallback, now time.Time) (string, bool) {
	if p.StepTimeout <= 0 {
		return "", false
	}
	since := fallback
	if sr.StartedAt != nil {
		since = *sr.StartedAt
	}
	limit := step.maxAttemptTime(p.StepTimeout)
	if age := now.Sub(since); age > limit {
		return fmt.Sprintf(errStuckStep, sr.Position+1, age.Round(time.Minute), limit), true
	}
	return "", false
}

func laterOf(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// endStuckRun turns a stuck run into its ended form: failed, or cancelled
// when a cancel of it was asked for. Its running step takes the same
// status, a pending one is skipped, and every step the workflow defines that
// has no step run yet is recorded as skipped.
func endStuckRun(run *WorkflowRun, w *Workflow, msg string, now time.Time) {
	status := RunStatusFailed
	if run.CancelRequestedAt != nil {
		status = RunStatusCancelled
	}
	run.Status, run.CompletedAt, run.ErrorMessage = status, &now, msg
	seen := map[int]bool{}
	for i := range run.StepRuns {
		sr := &run.StepRuns[i]
		seen[sr.Position] = true
		switch sr.Status {
		case RunStatusRunning:
			sr.Status, sr.CompletedAt, sr.ErrorMessage = status, &now, msg
		case RunStatusPending:
			sr.Status = RunStatusSkipped
		}
	}
	for _, st := range w.Steps {
		if !seen[st.Position] {
			run.StepRuns = append(run.StepRuns, WorkflowStepRun{
				Position: st.Position, Kind: st.Kind, RefID: st.RefID(), Name: st.Name, Status: RunStatusSkipped,
			})
		}
	}
	fillMaxAttempts(run, w)
}

// ReportWorkflowRun records a workflow run's progress from the dlt-worker: an
// upsert on run.ID, step runs included, so a repeated report is harmless.
// ReportWorkflowRunCancel answers too whether the run is to be stopped
// (CancelWorkflowRun): for a progress report, the worker stops the run when
// it is; a final report answers false.
//
// callerSlug is the tenant bound to the caller's service token: the workflow
// must belong to it. Empty skips the check, as for ReportTransformationRun.
func (s *WorkflowService) ReportWorkflowRun(ctx context.Context, callerSlug string, run *WorkflowRun) error {
	_, err := s.ReportWorkflowRunCancel(ctx, callerSlug, run)
	return err
}

// ReportWorkflowRunCancel is ReportWorkflowRun, also answering whether the
// run is to be stopped (ReportWorkflowRunResponse.cancel_requested).
func (s *WorkflowService) ReportWorkflowRunCancel(ctx context.Context, callerSlug string, run *WorkflowRun) (cancel bool, err error) {
	if err := validateWorkflowRunReport(run); err != nil {
		return false, err
	}
	w, err := s.Workflows.GetWorkflow(ctx, run.WorkflowID)
	if err != nil {
		return false, fmt.Errorf("get workflow: %w", err)
	}
	if callerSlug != "" && w.CustomerSlug != callerSlug {
		return false, ErrWorkflowNotFound
	}
	// A report never carries the cancel: only CancelWorkflowRun sets it.
	run.CancelRequestedAt = nil
	fillMaxAttempts(run, w)

	err = s.Workflows.UpsertWorkflowRun(ctx, run)
	if errors.Is(err, ErrRunFinished) {
		// A progress report that arrived after the final one, or any report
		// of a cancelled run: the run keeps its outcome, and the final
		// report's path announces it. The worker still hears of a cancel: a
		// run cancelled while pending is finished.
		return s.cancelRequested(ctx, run.ID)
	}
	if err != nil {
		return false, fmt.Errorf("record workflow run: %w", err)
	}
	if !RunFinished(run.Status) {
		return s.cancelRequested(ctx, run.ID)
	}
	recordWorkflowRun(ctx, run)
	// Progress is reported after every step, and a report may be repeated
	// or arrive beside the sweep's: the failure is announced by the one
	// path that claims it, not on every failed report. A cancelled run is
	// announced by nobody.
	if run.Status == RunStatusFailed {
		s.announceFailure(ctx, w, run)
	}
	return false, nil
}

// fillMaxAttempts gives each step run the report leaves without an
// allowance (a worker that predates max_attempts) the one of the step that
// runs its target in w, the definition as it is at this report. The store
// keeps the first non-zero value, so it is the run's snapshot either way.
func fillMaxAttempts(run *WorkflowRun, w *Workflow) {
	for i := range run.StepRuns {
		sr := &run.StepRuns[i]
		if sr.MaxAttempts != 0 {
			continue
		}
		for _, st := range w.Steps {
			if st.Kind == sr.Kind && st.RefID() == sr.RefID {
				sr.MaxAttempts = st.Retries + 1
				break
			}
		}
	}
}

// recordWorkflowRun counts a run that reached an outcome (workflowRuns), and
// its duration when it started.
func recordWorkflowRun(ctx context.Context, run *WorkflowRun) {
	trace.SpanFromContext(ctx).SetAttributes(attrWorkflowID.String(string(run.WorkflowID)), attrRunStatus.String(run.Status))
	attrs := []attribute.KeyValue{attrRunStatus.String(run.Status)}
	if run.Trigger != "" {
		attrs = append(attrs, attrRunTrigger.String(run.Trigger))
	}
	opt := metric.WithAttributes(attrs...)
	workflowRuns.Add(ctx, 1, opt)
	if seconds, ok := runDurationSeconds(run.StartedAt, run.CompletedAt); ok {
		workflowRunDuration.Record(ctx, seconds, opt)
	}
}

// cancelRequested is WorkflowRunCancelRequested, an error wrapped.
func (s *WorkflowService) cancelRequested(ctx context.Context, runID string) (bool, error) {
	cancel, err := s.Workflows.WorkflowRunCancelRequested(ctx, runID)
	if err != nil {
		return false, fmt.Errorf("read workflow run cancel: %w", err)
	}
	return cancel, nil
}

// notifyFailure raises a best-effort in-app notification for a failed run.
// Successes are not announced: each step's own pipeline/transformation run
// already notifies, and a workflow success would only repeat the last one.
func (s *WorkflowService) notifyFailure(ctx context.Context, w *Workflow, run *WorkflowRun) {
	s.alertFailure(ctx, w, run)
	if s.Notifications == nil {
		return
	}
	n := Notification{
		CustomerSlug: w.CustomerSlug,
		Type:         "workflow_run",
		Title:        fmt.Sprintf("Workflow %q failed", w.DisplayName),
		Body:         workflowFailureBody(run),
		Link:         workflowLink(w.ID),
	}
	if err := s.Notifications.Notify(ctx, n); err != nil && s.Logger != nil {
		s.Logger.WarnContext(ctx, "notify workflow run: publish", "workflow_id", w.ID, "err", err)
	}
}

// alertFailure sends the best-effort out-of-band alerts for a failed run.
func (s *WorkflowService) alertFailure(ctx context.Context, w *Workflow, run *WorkflowRun) {
	if s.Alerts == nil {
		return
	}
	f := RunFailure{
		CustomerSlug: w.CustomerSlug,
		Kind:         RunKindWorkflow,
		ID:           string(w.ID),
		Name:         w.Name,
		DisplayName:  w.DisplayName,
		RunID:        run.ID,
		Error:        run.ErrorMessage,
		Link:         workflowLink(w.ID),
		FailedAt:     runEnd(run.CompletedAt),
	}
	for _, sr := range run.StepRuns {
		if sr.Status != RunStatusFailed {
			continue
		}
		f.FailedStep = fmt.Sprintf("step %d (%s %q)", sr.Position+1, sr.Kind, sr.Name)
		f.Error = cmp.Or(sr.ErrorMessage, run.ErrorMessage)
		break
	}
	if err := s.Alerts.AlertRunFailure(ctx, f); err != nil && s.Logger != nil {
		s.Logger.WarnContext(ctx, "notify workflow run: failure alert", "workflow_id", w.ID, "err", err)
	}
}

// workflowFailureBody names the failed step when the report says which one.
func workflowFailureBody(run *WorkflowRun) string {
	for _, sr := range run.StepRuns {
		if sr.Status != RunStatusFailed {
			continue
		}
		body := fmt.Sprintf("Step %d (%s %q) failed.", sr.Position+1, sr.Kind, sr.Name)
		if msg := ErrorSummary(cmp.Or(sr.ErrorMessage, run.ErrorMessage), maxLastRunErrorLen); msg != "" {
			body += " " + msg
		}
		return body
	}
	return ErrorSummary(run.ErrorMessage, maxLastRunErrorLen)
}

// Workflow error sentinels.
var (
	ErrWorkflowNotFound      = errors.New("workflow not found")
	ErrWorkflowAlreadyExists = errors.New("workflow already exists")
	ErrWorkflowRunNotFound   = errors.New("workflow run not found")
	ErrWorkflowHasNoSteps    = errors.New("workflow has no steps")
	// ErrWorkflowRunAlreadyFinished refuses a cancel of a run that has an
	// outcome already.
	ErrWorkflowRunAlreadyFinished = errors.New("the workflow run has already finished")
	ErrInvalidPageToken           = errors.New("invalid page token")
)

// ErrInvalidWorkflow rejects a workflow definition or run report. Field names
// the offending input (e.g. "steps[2].ref_id") for a FieldViolation.
type ErrInvalidWorkflow struct {
	Field string
	Msg   string
}

func (e *ErrInvalidWorkflow) Error() string { return e.Field + ": " + e.Msg }
