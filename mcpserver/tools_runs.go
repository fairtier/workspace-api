package mcpserver

import (
	"context"

	"connectrpc.com/connect"

	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	transformationv1 "github.com/fairtier/workspace-api/proto/transformation/v1"
)

const listPipelinesDesc = `List the workspace's pipelines: declarative dlt ingestion jobs that load a source (REST API, SQL database, files, Google Sheets, ...) into Iceberg tables in the namespace named by dataset_name. Shows each pipeline's schedule (cron, empty = manual only), whether it is enabled, its last run's status, and that run's warnings (last_run_warnings: a run that succeeded with a warning may have loaded less than the source holds, so its tables may be incomplete).`

const getPipelineDesc = `Get one pipeline by id: its full definition (source type, source configuration with secrets redacted, dataset, schedule, write disposition), its last run's warnings (last_run_warnings: set means the latest load may be incomplete) and its most recent runs with status, rows loaded, error messages and warnings (a run that succeeded with a warning may have loaded less than the source holds; "paginator_fallback" means a resource loaded a single page only). Use this to diagnose a failing pipeline. Credentials are never returned. connection_id is the workspace connection its Google credentials use; unresolved_connection, when set, is the connection its file names that the workspace does not have ("needs connection": it runs from its credentials file until a person connects one of that name, which is then used without a change to the file). ` + usedByNote

const triggerPipelineDesc = `Queue a run of one pipeline now, outside its schedule. The run is picked up by the workspace's worker within seconds and executes asynchronously: this returns the queued run immediately; poll get_pipeline to follow it. If a run is already queued or running, that run is returned instead of a new one. A disabled pipeline is refused (permission_denied): an agent starts no data flow, so a person enables it in the Console first. A run fetches from the pipeline's source and writes to its tables (with write_disposition "replace", replacing their contents).`

const listTransformationsDesc = `List the workspace's transformations: dbt projects (kept in the "transformations" git repository unless a repo_url is set) that build models — more Iceberg tables — from the loaded data. Shows schedule, the pipeline whose success triggers it (trigger_after_pipeline_id), the dbt selector, and the last run's status.`

const getTransformationDesc = `Get one transformation by id and its most recent runs: status, the git commit each run built from, model and test counts (total / failed), and error messages. Use this to diagnose a failing dbt run; read the models with read_repo_file in the "transformations" repo. ` + usedByNote

const triggerTransformationDesc = `Queue a run of one transformation now (dbt build of its selector at the repository's current commit). Runs asynchronously: this returns the queued run immediately; poll get_transformation to follow it. A run already waiting to start is returned instead of queueing another; a disabled transformation is refused (enable it first). Rebuilds the models' tables.`

// usedByNote explains used_by and deletion_pending, the same on get_pipeline
// and get_transformation.
const usedByNote = `used_by lists what still names it — workflows with a step that runs it, and for a pipeline the transformations set to run after it — each with kind, id, slug and display_name; a delete of something used is refused until those no longer name it. deletion_pending true means its definition file was removed from the repository but it has not been deleted yet. While deletion_pending is true, deletion_refused says why: true, the deletion waits for used_by to stop naming it and then goes through on its own, or (a pipeline, with used_by empty) its file was moved to one the workspace refused, and the move completes once that file is fixed (removing it lets the deletion through; list_notifications says which file); false, several definition files went missing at once and the deletion is held until each file is back or a person deletes it in the Console (which is itself refused while used_by is not empty) — removing the dependants alone does not release the hold.`

// usedBy is one dependant of a pipeline or a transformation.
type usedBy struct {
	Kind        string `json:"kind"`
	ID          string `json:"id"`
	Slug        string `json:"slug"`
	DisplayName string `json:"display_name"`
}

// usedByOf is the tools' view of a dependants answer; never nil, so that an
// agent reads "nothing" rather than "not said".
func usedByOf(deps []*pipelinev1.Dependant) []usedBy {
	out := make([]usedBy, 0, len(deps))
	for _, d := range deps {
		out = append(out, usedBy{Kind: d.GetKind(), ID: d.GetId(), Slug: d.GetSlug(), DisplayName: d.GetDisplayName()})
	}
	return out
}

type idIn struct {
	ID string `json:"id" jsonschema:"the id, as the list tool reports it"`
}

type pipelineSummary struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	SourceType    string `json:"source_type"`
	DatasetName   string `json:"dataset_name"`
	Schedule      string `json:"schedule,omitempty"`
	Enabled       bool   `json:"enabled"`
	LastRunStatus string `json:"last_run_status,omitempty"`
	LastRunAt     string `json:"last_run_at,omitempty"`
	// LastRunWarnings are the last run's warnings: set, its tables may hold
	// less than the source does.
	LastRunWarnings []runWarning `json:"last_run_warnings,omitempty"`
	// Version changes on every change to the resource, through any client
	// (resource_version.go); update tools send it back as expected_version.
	Version string `json:"version,omitempty"`
}

type pipelineDetail struct {
	pipelineSummary
	SourceConfig     any    `json:"source_config"`
	WriteDisposition string `json:"write_disposition,omitempty"`
	MergeStrategy    string `json:"merge_strategy,omitempty"`
	ConnectionID     string `json:"connection_id,omitempty"`
	// UnresolvedConnection is "needs connection" (Pipeline.unresolved_connection).
	UnresolvedConnection string `json:"unresolved_connection,omitempty"`
	HasCredentials       bool   `json:"has_credentials"`
	CreatedAt            string `json:"created_at"`
	UpdatedAt            string `json:"updated_at"`
	DeletionPending      bool   `json:"deletion_pending"`
	DeletionRefused      bool   `json:"deletion_refused"`
}

type pipelineRun struct {
	ID           string       `json:"id"`
	Status       string       `json:"status"`
	CreatedAt    string       `json:"created_at"`
	StartedAt    string       `json:"started_at,omitempty"`
	CompletedAt  string       `json:"completed_at,omitempty"`
	RowsLoaded   int64        `json:"rows_loaded"`
	ErrorMessage string       `json:"error_message,omitempty"`
	Warnings     []runWarning `json:"warnings,omitempty"`
}

type listPipelinesOut struct {
	Pipelines []pipelineSummary `json:"pipelines"`
}

type getPipelineOut struct {
	Pipeline   pipelineDetail `json:"pipeline"`
	RecentRuns []pipelineRun  `json:"recent_runs"`
	UsedBy     []usedBy       `json:"used_by"`
}

type triggerPipelineOut struct {
	Run pipelineRun `json:"run"`
}

func pipelineSummaryOf(p *pipelinev1.Pipeline) pipelineSummary {
	return pipelineSummary{
		ID: p.Id, Name: p.Name, SourceType: p.SourceType, DatasetName: p.DatasetName,
		Schedule: p.Schedule, Enabled: p.Enabled, LastRunStatus: p.LastRunStatus, LastRunAt: p.LastRunAt,
		LastRunWarnings: runWarningsOf(p.LastRunWarnings), Version: p.Version,
	}
}

func pipelineRunOf(r *pipelinev1.PipelineRun) pipelineRun {
	if r == nil {
		return pipelineRun{}
	}
	return pipelineRun{
		ID: r.Id, Status: r.Status, CreatedAt: r.CreatedAt, StartedAt: r.StartedAt, CompletedAt: r.CompletedAt,
		RowsLoaded: r.RowsLoaded, ErrorMessage: truncate(redactString(r.ErrorMessage), maxErrorMessageLen),
		Warnings: runWarningsOf(r.Warnings),
	}
}

// runWarning is one warning of a run: a stable code, the worker's English
// text and the values it refers to.
type runWarning struct {
	Code    string            `json:"code"`
	Message string            `json:"message"`
	Params  map[string]string `json:"params,omitempty"`
}

// runWarningsOf passes a run's warnings on, redacted like its error message:
// the text comes from the worker, and a URL in it may carry a credential.
func runWarningsOf(in []*pipelinev1.RunWarning) []runWarning {
	if len(in) == 0 {
		return nil
	}
	out := make([]runWarning, 0, len(in))
	for _, w := range in {
		var params map[string]string
		if len(w.GetParams()) > 0 {
			params = make(map[string]string, len(w.GetParams()))
			for k, v := range w.GetParams() {
				params[k] = truncate(redactString(v), maxErrorMessageLen)
			}
		}
		out = append(out, runWarning{
			Code:    w.GetCode(),
			Message: truncate(redactString(w.GetMessage()), maxErrorMessageLen),
			Params:  params,
		})
	}
	return out
}

func listPipelines(ctx context.Context, b Backends, _ struct{}) (listPipelinesOut, error) {
	resp, err := b.Pipelines.ListPipelines(ctx, connect.NewRequest(&pipelinev1.ListPipelinesRequest{}))
	if err != nil {
		return listPipelinesOut{}, err
	}
	out := listPipelinesOut{Pipelines: make([]pipelineSummary, 0, len(resp.Msg.Pipelines))}
	for _, p := range resp.Msg.Pipelines {
		out.Pipelines = append(out.Pipelines, pipelineSummaryOf(p))
	}
	return out, nil
}

func getPipeline(ctx context.Context, b Backends, in idIn) (getPipelineOut, error) {
	resp, err := b.Pipelines.GetPipeline(ctx, connect.NewRequest(&pipelinev1.GetPipelineRequest{Id: in.ID}))
	if err != nil {
		return getPipelineOut{}, err
	}
	deps, err := b.Pipelines.ListPipelineDependants(ctx, connect.NewRequest(&pipelinev1.ListPipelineDependantsRequest{Id: in.ID}))
	if err != nil {
		return getPipelineOut{}, err
	}
	out := getPipelineOutOf(resp.Msg)
	out.UsedBy = usedByOf(deps.Msg.Dependants)
	return out, nil
}

// getPipelineOutOf is get_pipeline's view of a GetPipeline answer: source
// config redacted, no credentials.
func getPipelineOutOf(msg *pipelinev1.GetPipelineResponse) getPipelineOut {
	p := msg.Pipeline
	out := getPipelineOut{
		Pipeline: pipelineDetail{
			pipelineSummary:      pipelineSummaryOf(p),
			SourceConfig:         redactJSON(p.SourceConfig),
			WriteDisposition:     p.WriteDisposition,
			MergeStrategy:        p.MergeStrategy,
			ConnectionID:         msg.ConnectionId,
			UnresolvedConnection: p.UnresolvedConnection,
			HasCredentials:       msg.HasCredentials,
			CreatedAt:            p.CreatedAt,
			UpdatedAt:            p.UpdatedAt,
			DeletionPending:      p.DeletionPending,
			DeletionRefused:      p.DeletionRefused,
		},
		RecentRuns: make([]pipelineRun, 0, len(msg.RecentRuns)),
	}
	for _, r := range msg.RecentRuns {
		out.RecentRuns = append(out.RecentRuns, pipelineRunOf(r))
	}
	return out
}

func triggerPipeline(ctx context.Context, b Backends, in idIn) (triggerPipelineOut, error) {
	resp, err := b.Pipelines.TriggerPipeline(ctx, connect.NewRequest(&pipelinev1.TriggerPipelineRequest{Id: in.ID}))
	if err != nil {
		return triggerPipelineOut{}, err
	}
	return triggerPipelineOut{Run: pipelineRunOf(resp.Msg.Run)}, nil
}

type transformationSummary struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	// The file stem (transformations/<slug>.yaml), what workflow files name
	// it by.
	Slug                   string `json:"slug,omitempty"`
	RepoURL                string `json:"repo_url,omitempty"`
	RepoRef                string `json:"repo_ref,omitempty"`
	Schedule               string `json:"schedule,omitempty"`
	TriggerAfterPipelineID string `json:"trigger_after_pipeline_id,omitempty"`
	DbtSelector            string `json:"dbt_selector,omitempty"`
	Enabled                bool   `json:"enabled"`
	LastRunStatus          string `json:"last_run_status,omitempty"`
	LastRunAt              string `json:"last_run_at,omitempty"`
	// Version changes on every change to the resource, through any client
	// (resource_version.go); update tools send it back as expected_version.
	Version string `json:"version,omitempty"`
}

type transformationRun struct {
	ID           string `json:"id"`
	Status       string `json:"status"`
	CommitSHA    string `json:"commit_sha,omitempty"`
	StartedAt    string `json:"started_at,omitempty"`
	CompletedAt  string `json:"completed_at,omitempty"`
	ModelsTotal  int32  `json:"models_total"`
	ModelsFailed int32  `json:"models_failed"`
	TestsTotal   int32  `json:"tests_total"`
	TestsFailed  int32  `json:"tests_failed"`
	ErrorMessage string `json:"error_message,omitempty"`
}

type listTransformationsOut struct {
	Transformations []transformationSummary `json:"transformations"`
}

// transformationDetail is get_transformation's view: the summary and where
// its file's deletion stands, in the same place get_pipeline says it.
type transformationDetail struct {
	transformationSummary
	DeletionPending bool `json:"deletion_pending"`
	DeletionRefused bool `json:"deletion_refused"`
}

type getTransformationOut struct {
	Transformation transformationDetail `json:"transformation"`
	RecentRuns     []transformationRun  `json:"recent_runs"`
	UsedBy         []usedBy             `json:"used_by"`
}

type triggerTransformationOut struct {
	Run transformationRun `json:"run"`
}

func transformationSummaryOf(t *transformationv1.Transformation) transformationSummary {
	return transformationSummary{
		ID: t.Id, Name: t.Name, Slug: t.Slug, RepoURL: redactString(t.RepoUrl), RepoRef: t.RepoRef, Schedule: t.Schedule,
		TriggerAfterPipelineID: t.TriggerAfterPipelineId, DbtSelector: t.DbtSelector, Enabled: t.Enabled,
		LastRunStatus: t.LastRunStatus, LastRunAt: t.LastRunAt, Version: t.Version,
	}
}

func transformationRunOf(r *transformationv1.TransformationRun) transformationRun {
	if r == nil {
		return transformationRun{}
	}
	return transformationRun{
		ID: r.Id, Status: r.Status, CommitSHA: r.CommitSha, StartedAt: r.StartedAt, CompletedAt: r.CompletedAt,
		ModelsTotal: r.ModelsTotal, ModelsFailed: r.ModelsFailed, TestsTotal: r.TestsTotal, TestsFailed: r.TestsFailed,
		ErrorMessage: truncate(redactString(r.ErrorMessage), maxErrorMessageLen),
	}
}

func listTransformations(ctx context.Context, b Backends, _ struct{}) (listTransformationsOut, error) {
	resp, err := b.Transformations.ListTransformations(ctx, connect.NewRequest(&transformationv1.ListTransformationsRequest{}))
	if err != nil {
		return listTransformationsOut{}, err
	}
	out := listTransformationsOut{Transformations: make([]transformationSummary, 0, len(resp.Msg.Transformations))}
	for _, t := range resp.Msg.Transformations {
		out.Transformations = append(out.Transformations, transformationSummaryOf(t))
	}
	return out, nil
}

func getTransformation(ctx context.Context, b Backends, in idIn) (getTransformationOut, error) {
	resp, err := b.Transformations.GetTransformation(ctx, connect.NewRequest(&transformationv1.GetTransformationRequest{Id: in.ID}))
	if err != nil {
		return getTransformationOut{}, err
	}
	deps, err := b.Transformations.ListTransformationDependants(ctx, connect.NewRequest(&transformationv1.ListTransformationDependantsRequest{Id: resp.Msg.Transformation.GetId()}))
	if err != nil {
		return getTransformationOut{}, err
	}
	out := getTransformationOut{
		Transformation: transformationDetail{
			transformationSummary: transformationSummaryOf(resp.Msg.Transformation),
			DeletionPending:       resp.Msg.Transformation.GetDeletionPending(),
			DeletionRefused:       resp.Msg.Transformation.GetDeletionRefused(),
		},
		RecentRuns: make([]transformationRun, 0, len(resp.Msg.RecentRuns)),
		UsedBy:     usedByOf(deps.Msg.Dependants),
	}
	for _, r := range resp.Msg.RecentRuns {
		out.RecentRuns = append(out.RecentRuns, transformationRunOf(r))
	}
	return out, nil
}

func triggerTransformation(ctx context.Context, b Backends, in idIn) (triggerTransformationOut, error) {
	resp, err := b.Transformations.TriggerTransformation(ctx, connect.NewRequest(&transformationv1.TriggerTransformationRequest{Id: in.ID}))
	if err != nil {
		return triggerTransformationOut{}, err
	}
	return triggerTransformationOut{Run: transformationRunOf(resp.Msg.Run)}, nil
}
