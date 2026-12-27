package mcpserver

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	workflowv1 "github.com/fairtier/workspace-api/proto/workflow/v1"
)

// workflowModel is the two sentences every workflow tool teaches: what a
// workflow is and where the step ids come from.
const workflowModel = `A workflow is a named, linear list of steps run one after the other on one optional cron schedule; the first failed step stops the run and the remaining steps are recorded as skipped, unless that step's on_failure is "continue" (then the later steps run anyway and the run still ends failed). A step can be retried: retries (0-5) more attempts after a failed one, waiting retry_delay_seconds (0-3600) before the first retry and twice as long before each further one. No branching, no parallelism, no parameters. Each step runs an existing pipeline or transformation, referenced by kind ("pipeline" or "transformation") and its id — find ids with list_pipelines / list_transformations. A run ends success, failed, or cancelled (a person stopped it; its stopped step is cancelled and the later ones skipped).`

const listWorkflowsDesc = workflowModel + `

Lists every workflow with its steps (in run order), schedule (empty = manual only), whether it is enabled, and its last run's status; last_run_warned_steps counts the steps of that run whose pipeline run had warnings (its tables may be incomplete), with their codes in last_run_warning_codes (the first five; get_workflow's step runs have the warnings).`

const getWorkflowDesc = workflowModel + `

Gets one workflow by id with its 10 most recent runs, newest first, each with its step runs: which step failed, its error message, the pipeline or transformation run it produced (inspect that with get_pipeline / get_transformation), and a pipeline step's warnings (a step that succeeded with a warning may have loaded less than the source holds).`

const listWorkflowRunsDesc = `Page through one workflow's run history, newest first, step runs included. Pass next_page_token from the previous page to continue; an empty next_page_token means there are no more runs. get_workflow already returns the 10 most recent runs — use this only to look further back.`

const triggerWorkflowDesc = workflowModel + `

Queues a run of one workflow now, outside its schedule. A disabled workflow is refused (permission_denied): an agent starts no data flow, so a person enables it in the Console first. Runs asynchronously: this returns the queued run immediately — poll get_workflow to follow it. If a run is already waiting to start, that run is returned instead of queueing a second one. Each step runs its pipeline (fetching from the source, writing tables) or transformation (rebuilding models).`

const createWorkflowDesc = workflowModel + `

Creates a workflow, disabled: an agent starts no data flow, so a person enables it in the Console (an explicit enabled: true is refused with permission_denied). Steps are given in run order (1 to 20, no pipeline or transformation twice). schedule is a five-field cron expression in UTC such as "0 2 * * *" (@daily-style shortcuts are refused); omit it for manual runs only.`

const updateWorkflowDesc = workflowModel + `

Changes one workflow. Only the fields you pass change; the rest are kept. steps, when passed, replaces the whole step list (in run order). Set enabled to false to stop the schedule without losing the definition; set schedule to "" for manual runs only. Turning a disabled workflow on is refused (permission_denied): a person enables it in the Console. Pass expected_version (the version you read) to have the change refused if someone else changed the workflow since; a refusal means: read it again, then redo the change. There is deliberately no delete tool — a person deletes workflows in the Console.`

const cancelWorkflowRunDesc = workflowModel + `

Cancels one run of a workflow that has not finished: a pending run (queued, not started) is cancelled at once; a running one is marked and keeps status running until the worker stops the step in flight, records it cancelled and the later steps skipped, and ends the run cancelled — follow it with get_workflow (cancel_requested_at is set meanwhile). Tables the stopped step had already committed stay as they are. A run that has already finished is refused (failed_precondition); cancelling a run already being cancelled changes nothing. The latest run's id is list_workflows' / get_workflow's last_run_id; older ones are in recent_runs. Stopping a run starts no data flow, so an agent may do it; it is not a way to undo a run.`

type cancelWorkflowRunIn struct {
	WorkflowID string `json:"workflow_id" jsonschema:"the workflow's id, as list_workflows reports it"`
	RunID      string `json:"run_id" jsonschema:"the run's id: last_run_id, or an id from get_workflow's recent_runs"`
}

type workflowStepIn struct {
	Kind              string  `json:"kind" jsonschema:"pipeline or transformation"`
	RefID             string  `json:"ref_id" jsonschema:"the pipeline's or transformation's id, as list_pipelines / list_transformations report it"`
	Retries           *int32  `json:"retries,omitempty" jsonschema:"0 to 5: how many more attempts after a failed one before the step counts as failed; omit to keep what the step that runs this target has (0 for a new step)"`
	RetryDelaySeconds *int32  `json:"retry_delay_seconds,omitempty" jsonschema:"0 to 3600: seconds before the first retry, doubled before each further one; omit to keep (0 for a new step)"`
	OnFailure         *string `json:"on_failure,omitempty" jsonschema:"stop (skip the later steps) or continue (run them anyway; the run still ends failed); omit to keep (stop for a new step)"`
}

type workflowStep struct {
	Kind              string `json:"kind"`
	RefID             string `json:"ref_id"`
	Name              string `json:"name,omitempty"`
	Retries           int32  `json:"retries,omitempty"`
	RetryDelaySeconds int32  `json:"retry_delay_seconds,omitempty"`
	OnFailure         string `json:"on_failure,omitempty"`
}

type workflowSummary struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	// The file stem (workflows/<slug>.yaml).
	Slug          string         `json:"slug,omitempty"`
	Description   string         `json:"description,omitempty"`
	Schedule      string         `json:"schedule,omitempty"`
	Enabled       bool           `json:"enabled"`
	Steps         []workflowStep `json:"steps"`
	LastRunStatus string         `json:"last_run_status,omitempty"`
	LastRunAt     string         `json:"last_run_at,omitempty"`
	LastRunError  string         `json:"last_run_error,omitempty"`
	// LastRunID is the latest run's id (cancel_workflow_run's run_id), and
	// LastRunCancelRequestedAt set while that run is being cancelled.
	LastRunID                string `json:"last_run_id,omitempty"`
	LastRunCancelRequestedAt string `json:"last_run_cancel_requested_at,omitempty"`
	// 1-based, as a person counts steps; 0 = no failed step.
	LastFailedStep     int    `json:"last_failed_step,omitempty"`
	LastFailedStepName string `json:"last_failed_step_name,omitempty"`
	// LastRunWarnedSteps is how many steps of the last run produced a
	// pipeline run with warnings (its tables may be incomplete), and
	// LastRunWarningCodes their distinct codes, at most
	// maxStatusWarningResources (get_workflow's step runs have them all).
	LastRunWarnedSteps  int      `json:"last_run_warned_steps,omitempty"`
	LastRunWarningCodes []string `json:"last_run_warning_codes,omitempty"`
	// Version changes on every change to the resource, through any client
	// (resource_version.go); update tools send it back as expected_version.
	Version string `json:"version,omitempty"`
}

type workflowStepRun struct {
	Position            int32  `json:"position"`
	Kind                string `json:"kind"`
	RefID               string `json:"ref_id"`
	Name                string `json:"name,omitempty"`
	Status              string `json:"status"`
	PipelineRunID       string `json:"pipeline_run_id,omitempty"`
	TransformationRunID string `json:"transformation_run_id,omitempty"`
	StartedAt           string `json:"started_at,omitempty"`
	CompletedAt         string `json:"completed_at,omitempty"`
	ErrorMessage        string `json:"error_message,omitempty"`
	// Warnings are those of the pipeline run the step produced.
	Warnings []runWarning `json:"warnings,omitempty"`
	// Attempt is the attempt the step is on or ended on (1 = first run of
	// its target); the run ids are that attempt's.
	Attempt int32 `json:"attempt,omitempty"`
	// MaxAttempts is how many attempts the step was allowed in this run
	// (its retries + 1 then); 0 for runs recorded before it was kept.
	MaxAttempts int32 `json:"max_attempts,omitempty"`
}

type workflowRun struct {
	ID           string            `json:"id"`
	Status       string            `json:"status"`
	Trigger      string            `json:"trigger,omitempty"`
	CreatedAt    string            `json:"created_at,omitempty"`
	StartedAt    string            `json:"started_at,omitempty"`
	CompletedAt  string            `json:"completed_at,omitempty"`
	ErrorMessage string            `json:"error_message,omitempty"`
	StepRuns     []workflowStepRun `json:"step_runs,omitempty"`
	// CancelRequestedAt is set while a person's cancel of a running run is
	// being carried out, and on a cancelled run.
	CancelRequestedAt string `json:"cancel_requested_at,omitempty"`
}

type listWorkflowsOut struct {
	Workflows []workflowSummary `json:"workflows"`
}

type getWorkflowOut struct {
	Workflow   workflowSummary `json:"workflow"`
	RecentRuns []workflowRun   `json:"recent_runs"`
}

type listWorkflowRunsIn struct {
	WorkflowID string `json:"workflow_id" jsonschema:"the workflow's id, as list_workflows reports it"`
	PageSize   int32  `json:"page_size,omitempty" jsonschema:"runs per page; default 20, at most 100"`
	PageToken  string `json:"page_token,omitempty" jsonschema:"next_page_token from the previous page; omit for the first page"`
}

type listWorkflowRunsOut struct {
	Runs          []workflowRun `json:"runs"`
	NextPageToken string        `json:"next_page_token,omitempty"`
}

type workflowOut struct {
	Workflow workflowSummary `json:"workflow"`
}

type workflowRunOut struct {
	Run workflowRun `json:"run"`
}

type createWorkflowIn struct {
	Name        string           `json:"name" jsonschema:"unique within the workspace; no spaces at its start or end"`
	Description string           `json:"description,omitempty" jsonschema:"what the workflow is for"`
	Schedule    string           `json:"schedule,omitempty" jsonschema:"five-field cron expression in UTC (e.g. 0 2 * * *); omit for manual runs only"`
	Steps       []workflowStepIn `json:"steps" jsonschema:"the steps in run order"`
	Enabled     *bool            `json:"enabled,omitempty" jsonschema:"omit, or false: a workflow an agent creates starts disabled, and true is refused"`
}

type updateWorkflowIn struct {
	ID              string            `json:"id" jsonschema:"the workflow's id, as list_workflows reports it"`
	Name            *string           `json:"name,omitempty" jsonschema:"new name, no spaces at its start or end; omit to keep"`
	Description     *string           `json:"description,omitempty" jsonschema:"new description; omit to keep"`
	Schedule        *string           `json:"schedule,omitempty" jsonschema:"new five-field cron expression (UTC); \"\" for manual runs only; omit to keep"`
	Enabled         *bool             `json:"enabled,omitempty" jsonschema:"false stops scheduled runs; true (or omitted, on an enabled one) is refused on a workflow that counts as disabled: its row, or a disable pushed to its file and not yet taken in (a person enables it); omit to keep"`
	Steps           *[]workflowStepIn `json:"steps,omitempty" jsonschema:"the complete new step list in run order; omit to keep"`
	ExpectedVersion *string           `json:"expected_version,omitempty" jsonschema:"the version get_workflow or list_workflows returned; the change is refused if the workflow changed since. Omit to change whatever is there now"`
}

func workflowSummaryOf(w *workflowv1.Workflow) workflowSummary {
	if w == nil {
		return workflowSummary{}
	}
	out := workflowSummary{
		ID: w.Id, Name: w.Name, Slug: w.Slug, Description: w.Description, Schedule: w.Schedule, Enabled: w.Enabled,
		Steps: make([]workflowStep, 0, len(w.Steps)), LastRunStatus: w.LastRunStatus, LastRunAt: w.LastRunAt,
		LastRunError: redactCutURL(redactString(w.LastRunError)), LastFailedStepName: w.LastFailedStepName,
		Version:   w.Version,
		LastRunID: w.LastRunId, LastRunCancelRequestedAt: w.LastRunCancelRequestedAt,
		LastRunWarnedSteps: int(w.LastRunWarnedSteps), LastRunWarningCodes: statusWarningCodes(w.LastRunWarningCodes),
	}
	if w.LastFailedStepPosition != nil {
		out.LastFailedStep = int(*w.LastFailedStepPosition) + 1
	}
	for _, s := range w.Steps {
		out.Steps = append(out.Steps, workflowStep{
			Kind: s.Kind, RefID: s.RefId, Name: s.Name,
			Retries: s.GetRetries(), RetryDelaySeconds: s.GetRetryDelaySeconds(), OnFailure: s.GetOnFailure(),
		})
	}
	return out
}

func workflowRunOf(r *workflowv1.WorkflowRun) workflowRun {
	if r == nil {
		return workflowRun{}
	}
	out := workflowRun{
		ID: r.Id, Status: r.Status, Trigger: r.Trigger, CreatedAt: r.CreatedAt, StartedAt: r.StartedAt,
		CompletedAt: r.CompletedAt, ErrorMessage: truncate(redactString(r.ErrorMessage), maxErrorMessageLen),
		CancelRequestedAt: r.CancelRequestedAt,
	}
	for _, sr := range r.StepRuns {
		out.StepRuns = append(out.StepRuns, workflowStepRun{
			Position: sr.Position, Kind: sr.Kind, RefID: sr.RefId, Name: sr.Name, Status: sr.Status,
			PipelineRunID: sr.PipelineRunId, TransformationRunID: sr.TransformationRunId,
			StartedAt: sr.StartedAt, CompletedAt: sr.CompletedAt,
			ErrorMessage: truncate(redactString(sr.ErrorMessage), maxErrorMessageLen),
			Warnings:     runWarningsOf(sr.Warnings),
			Attempt:      sr.Attempt,
			MaxAttempts:  sr.MaxAttempts,
		})
	}
	return out
}

func workflowRunsOf(runs []*workflowv1.WorkflowRun) []workflowRun {
	out := make([]workflowRun, 0, len(runs))
	for _, r := range runs {
		out = append(out, workflowRunOf(r))
	}
	return out
}

func stepsToPB(steps []workflowStepIn) []*workflowv1.WorkflowStep {
	out := make([]*workflowv1.WorkflowStep, 0, len(steps))
	for _, s := range steps { // the service orders steps by slice position
		// Policy fields left out keep the stored step's (the API's rule).
		out = append(out, &workflowv1.WorkflowStep{
			Kind: s.Kind, RefId: s.RefID,
			Retries: s.Retries, RetryDelaySeconds: s.RetryDelaySeconds, OnFailure: s.OnFailure,
		})
	}
	return out
}

func listWorkflows(ctx context.Context, b Backends, _ struct{}) (listWorkflowsOut, error) {
	resp, err := b.Workflows.ListWorkflows(ctx, connect.NewRequest(&workflowv1.ListWorkflowsRequest{}))
	if err != nil {
		return listWorkflowsOut{}, err
	}
	out := listWorkflowsOut{Workflows: make([]workflowSummary, 0, len(resp.Msg.Workflows))}
	for _, w := range resp.Msg.Workflows {
		out.Workflows = append(out.Workflows, workflowSummaryOf(w))
	}
	return out, nil
}

func getWorkflow(ctx context.Context, b Backends, in idIn) (getWorkflowOut, error) {
	resp, err := b.Workflows.GetWorkflow(ctx, connect.NewRequest(&workflowv1.GetWorkflowRequest{Id: in.ID}))
	if err != nil {
		return getWorkflowOut{}, err
	}
	return getWorkflowOut{Workflow: workflowSummaryOf(resp.Msg.Workflow), RecentRuns: workflowRunsOf(resp.Msg.RecentRuns)}, nil
}

func listWorkflowRuns(ctx context.Context, b Backends, in listWorkflowRunsIn) (listWorkflowRunsOut, error) {
	resp, err := b.Workflows.ListWorkflowRuns(ctx, connect.NewRequest(&workflowv1.ListWorkflowRunsRequest{
		WorkflowId: in.WorkflowID, PageSize: in.PageSize, PageToken: in.PageToken,
	}))
	if err != nil {
		return listWorkflowRunsOut{}, err
	}
	return listWorkflowRunsOut{Runs: workflowRunsOf(resp.Msg.Runs), NextPageToken: resp.Msg.NextPageToken}, nil
}

func triggerWorkflow(ctx context.Context, b Backends, in idIn) (workflowRunOut, error) {
	resp, err := b.Workflows.TriggerWorkflow(ctx, connect.NewRequest(&workflowv1.TriggerWorkflowRequest{Id: in.ID}))
	if err != nil {
		return workflowRunOut{}, err
	}
	return workflowRunOut{Run: workflowRunOf(resp.Msg.Run)}, nil
}

func cancelWorkflowRun(ctx context.Context, b Backends, in cancelWorkflowRunIn) (workflowRunOut, error) {
	if in.WorkflowID == "" || in.RunID == "" {
		return workflowRunOut{}, errors.New("workflow_id and run_id are required")
	}
	resp, err := b.Workflows.CancelWorkflowRun(ctx, connect.NewRequest(&workflowv1.CancelWorkflowRunRequest{
		WorkflowId: in.WorkflowID, RunId: in.RunID,
	}))
	if err != nil {
		return workflowRunOut{}, err
	}
	return workflowRunOut{Run: workflowRunOf(resp.Msg.Run)}, nil
}

func createWorkflow(ctx context.Context, b Backends, in createWorkflowIn) (workflowOut, error) {
	// Disabled unless asked otherwise, which the service refuses
	// (workspace/agentcall.go). The API's own default is enabled.
	if in.Enabled == nil {
		in.Enabled = new(false)
	}
	resp, err := b.Workflows.CreateWorkflow(ctx, connect.NewRequest(&workflowv1.CreateWorkflowRequest{
		Name: in.Name, Description: in.Description, Schedule: in.Schedule, Steps: stepsToPB(in.Steps), Enabled: in.Enabled,
	}))
	if err != nil {
		return workflowOut{}, err
	}
	return workflowOut{Workflow: workflowSummaryOf(resp.Msg.Workflow)}, nil
}

// onlyEnabled reports whether the call changes nothing but the flag.
func (in updateWorkflowIn) onlyEnabled() bool {
	return in.Enabled != nil && in.Name == nil && in.Description == nil && in.Schedule == nil && in.Steps == nil
}

// merge applies the fields the agent passed onto the current definition.
func (in updateWorkflowIn) merge(w *workflowv1.Workflow) *workflowv1.UpdateWorkflowRequest {
	req := &workflowv1.UpdateWorkflowRequest{
		Id: in.ID,
		// The merge is made against w: a change since it was read is refused.
		ExpectedVersion: valueOr(in.ExpectedVersion, w.Version),
		Name:            valueOr(in.Name, w.Name),
		Description:     valueOr(in.Description, w.Description),
		Schedule:        valueOr(in.Schedule, w.Schedule),
		Enabled:         valueOr(in.Enabled, w.Enabled),
		Steps:           w.Steps,
	}
	if in.Steps != nil {
		req.Steps = stepsToPB(*in.Steps)
	}
	return req
}

func valueOr[T any](p *T, fallback T) T {
	if p != nil {
		return *p
	}
	return fallback
}

// updateWorkflow is a read-modify-write: UpdateWorkflow replaces the whole
// definition, but an agent should be able to flip one flag without
// restating the rest. The write names the version it merged onto (or the
// one the agent read), so a concurrent edit is refused, never overwritten.
func updateWorkflow(ctx context.Context, b Backends, in updateWorkflowIn) (workflowOut, error) {
	if in.ID == "" {
		return workflowOut{}, errors.New("id is required")
	}
	// Only the flag: checked against the agent's version when it gives one,
	// else against the one read here, as the API requires one.
	if in.onlyEnabled() {
		version := valueOr(in.ExpectedVersion, "")
		if version == "" {
			cur, err := b.Workflows.GetWorkflow(ctx, connect.NewRequest(&workflowv1.GetWorkflowRequest{Id: in.ID}))
			if err != nil {
				return workflowOut{}, err
			}
			version = cur.Msg.GetWorkflow().GetVersion()
		}
		resp, err := b.Workflows.SetWorkflowEnabled(ctx, connect.NewRequest(&workflowv1.SetWorkflowEnabledRequest{
			Id: in.ID, Enabled: *in.Enabled, ExpectedVersion: version,
		}))
		if err != nil {
			return workflowOut{}, err
		}
		return workflowOut{Workflow: workflowSummaryOf(resp.Msg.Workflow)}, nil
	}
	cur, err := b.Workflows.GetWorkflow(ctx, connect.NewRequest(&workflowv1.GetWorkflowRequest{Id: in.ID}))
	if err != nil {
		return workflowOut{}, err
	}
	w := cur.Msg.Workflow
	if w == nil {
		return workflowOut{}, errors.New("workflow not found")
	}
	resp, err := b.Workflows.UpdateWorkflow(ctx, connect.NewRequest(in.merge(w)))
	if err != nil {
		return workflowOut{}, err
	}
	return workflowOut{Workflow: workflowSummaryOf(resp.Msg.Workflow)}, nil
}
