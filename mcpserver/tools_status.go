package mcpserver

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"

	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	transformationv1 "github.com/fairtier/workspace-api/proto/transformation/v1"
	workflowv1 "github.com/fairtier/workspace-api/proto/workflow/v1"
	"github.com/fairtier/workspace-api/workspace"
)

const workspaceStatusDesc = `Answer "what is broken or stale right now?" in one call: every pipeline, transformation and workflow with whether it is enabled, its schedule (empty = manual only), its last run's status and time, when that run failed its error message (shortened), and for a pipeline that run's warnings (last_run_warnings: the first five, with last_run_warning_count the total; get_pipeline has them all). attention lists what most likely needs a look: failed last runs, pipelines whose last run succeeded with warnings (their tables may be incomplete: "paginator_fallback" means a resource loaded a single page only) and workflows whose last run had steps with warnings (last_run_warned_steps, with the first five codes in last_run_warning_codes; get_workflow shows the steps), enabled schedules that have never run, enabled schedules of a form no longer accepted (the worker does not fire them; the next save must fix them), and the machine's own trouble (no backup in 36h, a failed backup or maintenance run, an Argo CD application not Synced and Healthy, memory under 10% available, disk over 90% full; details in machine_status). Compare last_run_at with now and the schedule to spot stale data (a run stuck in "pending" for minutes means the worker is not picking work up). Start here, then drill in with get_pipeline / get_transformation / get_workflow. agent_sql says what keeps run_query read-only: "engine" (the query engine's read-only session, behind this server's statement check), "guard_only" (this server's statement check alone), or "refused" (run_query is unavailable until the engine has read-only sessions); its statement_timeout_seconds is how long one query may run before it is cancelled.`

// statusErrorLen caps each error message in workspace_status: enough to
// recognise the failure, short enough that a workspace with many failing
// jobs still fits. The get_* tools return up to maxErrorMessageLen.
const statusErrorLen = 300

// maxStatusDetailCalls bounds the per-item get calls made to fetch error
// messages, so a workspace with hundreds of failing jobs costs bounded work.
const maxStatusDetailCalls = 50

type statusItem struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	Enabled       bool   `json:"enabled"`
	Schedule      string `json:"schedule,omitempty"`
	AfterPipeline string `json:"after_pipeline_id,omitempty"`
	LastRunStatus string `json:"last_run_status,omitempty"`
	LastRunAt     string `json:"last_run_at,omitempty"`
	LastError     string `json:"last_error,omitempty"`
	// LastRunWarnings are a pipeline's last run's warnings (redacted, each
	// text shortened like LastError), the first maxStatusWarnings of them;
	// LastRunWarningCount is how many there are (get_pipeline has them all).
	LastRunWarnings     []runWarning `json:"last_run_warnings,omitempty"`
	LastRunWarningCount int          `json:"last_run_warning_count,omitempty"`
	// LastRunWarnedSteps is how many steps of a workflow's last run produced
	// a pipeline run with warnings; LastRunWarningCodes their distinct codes,
	// the first maxStatusWarningResources.
	LastRunWarnedSteps  int      `json:"last_run_warned_steps,omitempty"`
	LastRunWarningCodes []string `json:"last_run_warning_codes,omitempty"`
	// warningSummary is the attention line's account of them.
	warningSummary string
}

type workspaceStatusOut struct {
	Now             string       `json:"now"`
	Attention       []string     `json:"attention"`
	Pipelines       []statusItem `json:"pipelines"`
	Transformations []statusItem `json:"transformations"`
	Workflows       []statusItem `json:"workflows"`
	// AgentSQL says what keeps run_query read-only right now.
	AgentSQL SQLSafety `json:"agent_sql"`
}

// workspaceStatus is built from the list handlers, plus one get per item
// whose last run failed (the lists carry no error message).
func workspaceStatus(ctx context.Context, b Backends, _ struct{}) (workspaceStatusOut, error) {
	st := &statusBuilder{budget: maxStatusDetailCalls, attention: []string{}}
	out := workspaceStatusOut{Now: time.Now().UTC().Format(time.RFC3339)}
	var err error
	if out.Pipelines, err = st.pipelines(ctx, b.Pipelines); err != nil {
		return out, err
	}
	if out.Transformations, err = st.transformations(ctx, b.Transformations); err != nil {
		return out, err
	}
	if out.Workflows, err = st.workflows(ctx, b.Workflows); err != nil {
		return out, err
	}
	out.Attention = append(st.attention, machineAttention(ctx, b)...)
	out.AgentSQL = agentSQL(ctx, b)
	return out, nil
}

// agentSQL reports the SQL safety mode, its detail redacted and shortened
// like any other error text (it can carry an engine error message).
func agentSQL(ctx context.Context, b Backends) SQLSafety {
	if b.SQLSafety == nil {
		return SQLSafety{EnforcedBy: "unknown"}
	}
	s := b.SQLSafety(ctx)
	s.Detail = workspace.ErrorSummary(redactString(s.Detail), statusErrorLen)
	return s
}

type statusBuilder struct {
	budget    int // get calls left for error messages
	attention []string
}

// add fills in the last error of a failed item (lastError is called only
// then, and only while the budget lasts), redacts and shortens it, and notes
// the item in attention when it needs a look.
func (st *statusBuilder) add(items []statusItem, kind string, it statusItem, lastError func() string) []statusItem {
	if it.LastRunStatus == runFailed && st.budget > 0 {
		st.budget--
		// Redact before cutting, so a cut cannot split a credential from
		// the "@" that identifies it; the summary is the line naming the
		// cause, the rest is usually a preamble or a traceback.
		it.LastError = workspace.ErrorSummary(redactString(lastError()), statusErrorLen)
	}
	switch {
	case it.LastRunStatus == runFailed:
		st.attention = append(st.attention, fmt.Sprintf("%s %q (%s): last run failed", kind, it.Name, it.ID))
	case it.LastRunWarningCount > 0 || it.LastRunWarnedSteps > 0:
		st.attention = append(st.attention, fmt.Sprintf("%s %q (%s): last run had warnings (%s); its tables may be incomplete",
			kind, it.Name, it.ID, it.warningSummary))
	case it.Enabled && it.Schedule != "" && it.LastRunAt == "":
		st.attention = append(st.attention, fmt.Sprintf("%s %q (%s): scheduled %q but has never run", kind, it.Name, it.ID, it.Schedule))
	}
	if msg := refusedSchedule(kind, it); msg != "" {
		st.attention = append(st.attention, msg)
	}
	return append(items, it)
}

// refusedSchedule is the attention line of an enabled item whose stored
// schedule has a form refused since it was saved, or "": it stays stored,
// but the worker does not fire it and its next save must fix it (README §
// "One schedule rule").
func refusedSchedule(kind string, it statusItem) string {
	if !it.Enabled || it.Schedule == "" {
		return ""
	}
	err := workspace.ValidateCronSchedule(it.Schedule)
	if err == nil {
		return ""
	}
	return fmt.Sprintf("%s %q (%s): its schedule is no longer accepted (%v); it does not run on schedule until it is saved with one that is",
		kind, it.Name, it.ID, err)
}

func (st *statusBuilder) pipelines(ctx context.Context, b PipelineBackend) ([]statusItem, error) {
	resp, err := b.ListPipelines(ctx, connect.NewRequest(&pipelinev1.ListPipelinesRequest{}))
	if err != nil {
		return nil, fmt.Errorf("list pipelines: %w", err)
	}
	items := make([]statusItem, 0, len(resp.Msg.Pipelines))
	for _, p := range resp.Msg.Pipelines {
		it := statusItem{
			ID: p.Id, Name: p.Name, Enabled: p.Enabled, Schedule: p.Schedule, LastRunStatus: p.LastRunStatus, LastRunAt: p.LastRunAt,
		}
		if ws := statusWarnings(p.LastRunWarnings); len(ws) > 0 {
			it.LastRunWarningCount, it.warningSummary = len(ws), warningCodes(ws)
			it.LastRunWarnings = ws[:min(len(ws), maxStatusWarnings)]
		}
		items = st.add(items, "pipeline", it, func() string {
			r, err := b.GetPipeline(ctx, connect.NewRequest(&pipelinev1.GetPipelineRequest{Id: p.Id}))
			if err != nil || len(r.Msg.RecentRuns) == 0 {
				return ""
			}
			return r.Msg.RecentRuns[0].ErrorMessage
		})
	}
	return items, nil
}

func (st *statusBuilder) transformations(ctx context.Context, b TransformationBackend) ([]statusItem, error) {
	resp, err := b.ListTransformations(ctx, connect.NewRequest(&transformationv1.ListTransformationsRequest{}))
	if err != nil {
		return nil, fmt.Errorf("list transformations: %w", err)
	}
	items := make([]statusItem, 0, len(resp.Msg.Transformations))
	for _, t := range resp.Msg.Transformations {
		it := statusItem{
			ID: t.Id, Name: t.Name, Enabled: t.Enabled, Schedule: t.Schedule, AfterPipeline: t.TriggerAfterPipelineId,
			LastRunStatus: t.LastRunStatus, LastRunAt: t.LastRunAt,
		}
		items = st.add(items, "transformation", it, func() string {
			r, err := b.GetTransformation(ctx, connect.NewRequest(&transformationv1.GetTransformationRequest{Id: t.Id}))
			if err != nil || len(r.Msg.RecentRuns) == 0 {
				return ""
			}
			return r.Msg.RecentRuns[0].ErrorMessage
		})
	}
	return items, nil
}

func (st *statusBuilder) workflows(ctx context.Context, b WorkflowBackend) ([]statusItem, error) {
	resp, err := b.ListWorkflows(ctx, connect.NewRequest(&workflowv1.ListWorkflowsRequest{}))
	if err != nil {
		return nil, fmt.Errorf("list workflows: %w", err)
	}
	items := make([]statusItem, 0, len(resp.Msg.Workflows))
	for _, w := range resp.Msg.Workflows {
		it := statusItem{ID: w.Id, Name: w.Name, Enabled: w.Enabled, Schedule: w.Schedule, LastRunStatus: w.LastRunStatus, LastRunAt: w.LastRunAt}
		if n := int(w.LastRunWarnedSteps); n > 0 {
			it.LastRunWarnedSteps, it.LastRunWarningCodes = n, statusWarningCodes(w.LastRunWarningCodes)
			it.warningSummary = workflowWarningSummary(n, w.LastRunWarningCodes)
		}
		items = st.add(items, "workflow", it, func() string {
			r, err := b.GetWorkflow(ctx, connect.NewRequest(&workflowv1.GetWorkflowRequest{Id: w.Id}))
			if err != nil || len(r.Msg.RecentRuns) == 0 {
				return ""
			}
			return workflowRunError(r.Msg.RecentRuns[0])
		})
	}
	return items, nil
}

const runFailed = "failed"

// statusWarnings is runWarningsOf (redacted) with each text cut to
// statusErrorLen, the length of an error message here.
func statusWarnings(in []*pipelinev1.RunWarning) []runWarning {
	out := runWarningsOf(in)
	for i := range out {
		out[i].Message = truncate(out[i].Message, statusErrorLen)
		for k, v := range out[i].Params {
			out[i].Params[k] = truncate(v, statusErrorLen)
		}
	}
	return out
}

// maxStatusWarnings bounds the warnings workspace_status lists per pipeline,
// and maxStatusWarningResources the codes its attention line names and the
// resources it names per code: a run may report up to 100, and the overview must stay short.
const (
	maxStatusWarnings         = 5
	maxStatusWarningResources = 5
)

// warningCodes names the warnings' distinct codes in their order, with the
// resources of each that names one, quoted, at most
// maxStatusWarningResources: `paginator_fallback: "orders", "users"`, then
// "and 3 more".
func warningCodes(ws []runWarning) string {
	var codes []string
	resources := map[string][]string{}
	for _, w := range ws {
		if _, seen := resources[w.Code]; !seen {
			codes = append(codes, w.Code)
			resources[w.Code] = nil
		}
		if r := w.Params["resource"]; r != "" {
			resources[w.Code] = append(resources[w.Code], r)
		}
	}
	parts := make([]string, 0, maxStatusWarningResources+1)
	for _, c := range codes[:min(len(codes), maxStatusWarningResources)] {
		parts = append(parts, codeWithResources(c, resources[c]))
	}
	if more := len(codes) - maxStatusWarningResources; more > 0 {
		parts = append(parts, fmt.Sprintf("%d more kinds", more))
	}
	return strings.Join(parts, "; ")
}

// codeWithResources is one code of warningCodes with its quoted resources,
// at most maxStatusWarningResources of them.
func codeWithResources(code string, rs []string) string {
	if len(rs) == 0 {
		return code
	}
	shown := make([]string, 0, maxStatusWarningResources)
	for _, r := range rs[:min(len(rs), maxStatusWarningResources)] {
		shown = append(shown, strconv.Quote(r))
	}
	part := code + ": " + strings.Join(shown, ", ")
	if more := len(rs) - len(shown); more > 0 {
		part += fmt.Sprintf(" and %d more", more)
	}
	return part
}

// statusWarningCodes is a workflow's warning codes as the tools list them:
// the first maxStatusWarningResources, nil for none.
func statusWarningCodes(codes []string) []string {
	if len(codes) == 0 {
		return nil
	}
	return codes[:min(len(codes), maxStatusWarningResources)]
}

// workflowWarningSummary is the attention line's account of a workflow's
// warned steps: "2 steps: paginator_fallback", then "and more kinds" (the
// API sends at most 10 codes, so a count past five would understate).
func workflowWarningSummary(steps int, codes []string) string {
	noun := "steps"
	if steps == 1 {
		noun = "step"
	}
	out := fmt.Sprintf("%d %s", steps, noun)
	if len(codes) == 0 {
		return out
	}
	out += ": " + strings.Join(statusWarningCodes(codes), ", ")
	if len(codes) > maxStatusWarningResources {
		out += " and more kinds"
	}
	return out
}

// workflowRunError names the failed step, which says more than the run's own
// message alone. The step's message is summarised (redacted first) before
// the prefix goes on: dlt's first line is a preamble ending in "with
// exception:", and summarising the prefixed text would skip the prefix with
// it. add summarises again, which leaves a summary unchanged.
func workflowRunError(r *workflowv1.WorkflowRun) string {
	for _, sr := range r.StepRuns {
		if sr.Status == runFailed {
			msg := sr.ErrorMessage
			if msg == "" {
				msg = r.ErrorMessage
			}
			msg = workspace.ErrorSummary(redactString(msg), statusErrorLen)
			return fmt.Sprintf("step %d (%s %q) failed: %s", sr.Position+1, sr.Kind, sr.Name, msg)
		}
	}
	return r.ErrorMessage
}
