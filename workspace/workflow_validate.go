package workspace

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/google/uuid"
)

// maxWorkflowDescription bounds the free-text description.
const maxWorkflowDescription = 2000

// validateWorkflow normalizes and checks a workflow definition before it is
// stored; see ValidateWorkflowDefinition.
func (s *WorkflowService) validateWorkflow(ctx context.Context, customerSlug string, w *Workflow) error {
	return ValidateWorkflowDefinition(ctx, s.Pipelines, s.Transformations, customerSlug, w)
}

// validateWorkflowNames checks a workflow's name and display name. The
// display name is kept as given, as a pipeline's and a transformation's are:
// a read shows what was written, so it cannot be padded (displayNameProblem).
// On an update it is the one the save stores, kept from the row when none is
// given.
func validateWorkflowNames(w *Workflow) error {
	if w.Name != "" && !ValidResourceName(w.Name) {
		return &ErrInvalidWorkflow{Field: "slug", Msg: invalidNameMsg("workflow", w.Name)}
	}
	if msg := displayNameProblem(w.DisplayName); msg != "" {
		return &ErrInvalidWorkflow{Field: displayNameField, Msg: msg}
	}
	// Field "name": the Console maps the violation to its name input.
	if w.DisplayName == "" && w.Name == "" {
		return &ErrInvalidWorkflow{Field: "name", Msg: "name is required"}
	}
	return nil
}

// ValidateWorkflowDefinition normalizes and checks a workflow definition
// before it is stored: name (when set: a file's stem, or the caller's;
// CreateWorkflow derives a missing one afterwards), display name,
// description, schedule, and a 1..MaxWorkflowSteps
// step list of distinct pipelines/transformations that all belong to
// customerSlug. Step positions are reassigned from the list order. It is the
// one validator behind both write paths — the API and a workflow file adopted
// from the repo — so a definition one accepts the other accepts too.
func ValidateWorkflowDefinition(ctx context.Context, pipelines PipelineReader, transformations TransformationReader, customerSlug string, w *Workflow) error {
	// Spaces and tabs only, also around the expression (ValidateCronSchedule
	// refuses any other): the published schema's pattern means the same in
	// every regex engine that way.
	w.Schedule = strings.Trim(w.Schedule, " \t")
	if err := validateWorkflowNames(w); err != nil {
		return err
	}
	if len(w.Description) > maxWorkflowDescription {
		return &ErrInvalidWorkflow{Field: "description", Msg: fmt.Sprintf("description is longer than %d characters", maxWorkflowDescription)}
	}
	if err := ValidateCronSchedule(w.Schedule); err != nil {
		return &ErrInvalidWorkflow{Field: "schedule", Msg: err.Error()}
	}
	if err := validateStepShape(w.Steps); err != nil {
		return err
	}
	for i := range w.Steps {
		w.Steps[i].Position = i
		if err := checkStepRef(ctx, pipelines, transformations, customerSlug, i, w.Steps[i]); err != nil {
			return err
		}
	}
	return nil
}

// TransformationNameReader looks a transformation up by its name (slug).
type TransformationNameReader interface {
	GetTransformationByName(ctx context.Context, customerSlug, name string) (*Transformation, error)
}

// resolveStepNames lets an API save name a step's target by its name, as a
// workflow file does (WorkflowStep.RefName, the wire's ref_slug): a step
// with a name and no id takes the id of the target of that name, and one
// with both must name the same target. The workflow is then checked as
// ever, by id.
func (s *WorkflowService) resolveStepNames(ctx context.Context, customerSlug string, steps []WorkflowStep) error {
	for i := range steps {
		step := &steps[i]
		name := strings.TrimSpace(step.RefName)
		step.RefName = ""
		if name == "" {
			continue
		}
		id, err := s.stepTargetByName(ctx, customerSlug, step.Kind, name)
		field := fmt.Sprintf("steps[%d].ref_slug", i)
		switch {
		case errors.Is(err, ErrPipelineNotFound) || errors.Is(err, ErrTransformationNotFound):
			return &ErrInvalidWorkflow{Field: field, Msg: fmt.Sprintf("this workspace has no %s named %q", step.Kind, name)}
		case err != nil:
			return err
		case step.RefID() == "":
			*step = NewWorkflowStep(step.Kind, id)
		case step.RefID() != id:
			return &ErrInvalidWorkflow{Field: field, Msg: fmt.Sprintf("ref_slug %q names another %s than ref_id", name, step.Kind)}
		}
	}
	return nil
}

// stepTargetByName is the id of the pipeline or transformation of a name.
func (s *WorkflowService) stepTargetByName(ctx context.Context, customerSlug string, kind WorkflowStepKind, name string) (string, error) {
	switch kind {
	case StepKindPipeline:
		r, ok := s.Pipelines.(PipelineNameReader)
		if !ok {
			return "", ErrPipelineNotFound
		}
		p, err := r.GetPipelineByName(ctx, customerSlug, name)
		if err != nil {
			return "", err
		}
		return string(p.ID), nil
	case StepKindTransformation:
		r, ok := s.Transformations.(TransformationNameReader)
		if !ok {
			return "", ErrTransformationNotFound
		}
		t, err := r.GetTransformationByName(ctx, customerSlug, name)
		if err != nil {
			return "", err
		}
		return string(t.ID), nil
	}
	// An unknown kind is refused by the shape check.
	return "", nil
}

// validateStepShape checks the step list without touching the store: count,
// kinds, id syntax, and no target twice.
func validateStepShape(steps []WorkflowStep) error {
	if len(steps) == 0 {
		return &ErrInvalidWorkflow{Field: "steps", Msg: "a workflow needs at least one step"}
	}
	if len(steps) > MaxWorkflowSteps {
		return &ErrInvalidWorkflow{Field: "steps", Msg: fmt.Sprintf("a workflow has at most %d steps", MaxWorkflowSteps)}
	}
	seen := make(map[string]int, len(steps))
	for i, step := range steps {
		if err := validateStepRef(fmt.Sprintf("steps[%d]", i), step.Kind, step.RefID()); err != nil {
			return err
		}
		if err := validateStepPolicy(fmt.Sprintf("steps[%d]", i), step); err != nil {
			return err
		}
		key := string(step.Kind) + "/" + step.RefID()
		if first, dup := seen[key]; dup {
			return &ErrInvalidWorkflow{
				Field: fmt.Sprintf("steps[%d].ref_id", i),
				Msg:   fmt.Sprintf("this %s is already step %d", step.Kind, first+1),
			}
		}
		seen[key] = i
	}
	return nil
}

// validateStepPolicy checks a step's failure policy: retries
// 0..MaxStepRetries, a delay of 0..MaxStepRetryDelaySeconds seconds, and
// on_failure "stop" or "continue" (empty is stop).
func validateStepPolicy(field string, step WorkflowStep) error {
	if step.Retries < 0 || step.Retries > MaxStepRetries {
		return &ErrInvalidWorkflow{Field: field + ".retries", Msg: fmt.Sprintf("retries must be 0 to %d", MaxStepRetries)}
	}
	if step.RetryDelaySeconds < 0 || step.RetryDelaySeconds > MaxStepRetryDelaySeconds {
		return &ErrInvalidWorkflow{Field: field + ".retry_delay_seconds", Msg: fmt.Sprintf("retry_delay_seconds must be 0 to %d", MaxStepRetryDelaySeconds)}
	}
	switch step.OnFailure {
	case "", OnFailureStop, OnFailureContinue:
		return nil
	}
	return &ErrInvalidWorkflow{Field: field + ".on_failure", Msg: `on_failure must be "stop" or "continue"`}
}

// validateStepRef checks a kind/ref pair's syntax.
func validateStepRef(field string, kind WorkflowStepKind, refID string) error {
	if kind != StepKindPipeline && kind != StepKindTransformation {
		return &ErrInvalidWorkflow{Field: field + ".kind", Msg: `kind must be "pipeline" or "transformation"`}
	}
	if _, err := uuid.Parse(refID); err != nil {
		return &ErrInvalidWorkflow{Field: field + ".ref_id", Msg: "ref_id must be a UUID"}
	}
	return nil
}

// checkStepRef verifies the step's target exists in the caller's workspace.
// Missing and foreign targets read the same, so the answer leaks nothing
// about other tenants.
func checkStepRef(ctx context.Context, pipelines PipelineReader, transformations TransformationReader, customerSlug string, i int, step WorkflowStep) error {
	owner, err := stepRefOwner(ctx, pipelines, transformations, step)
	if errors.Is(err, ErrPipelineNotFound) || errors.Is(err, ErrTransformationNotFound) || (err == nil && owner != customerSlug) {
		return &ErrInvalidWorkflow{
			Field: fmt.Sprintf("steps[%d].ref_id", i),
			Msg:   fmt.Sprintf("%s not found", step.Kind),
		}
	}
	return err
}

// stepRefOwner returns the workspace slug owning the step's target.
func stepRefOwner(ctx context.Context, pipelines PipelineReader, transformations TransformationReader, step WorkflowStep) (string, error) {
	if step.Kind == StepKindPipeline {
		p, err := pipelines.GetPipeline(ctx, step.PipelineID)
		if err != nil {
			return "", err
		}
		return p.CustomerSlug, nil
	}
	t, err := transformations.GetTransformation(ctx, step.TransformationID)
	if err != nil {
		return "", err
	}
	return t.CustomerSlug, nil
}

// reportableRunStatuses are what the worker may report a run as; "pending"
// belongs to TriggerWorkflow alone.
var reportableRunStatuses = map[string]bool{
	RunStatusRunning: true, RunStatusSuccess: true, RunStatusFailed: true, RunStatusCancelled: true,
}

var stepRunStatuses = map[string]bool{
	RunStatusPending: true, RunStatusRunning: true, RunStatusSuccess: true,
	RunStatusFailed: true, RunStatusSkipped: true, RunStatusCancelled: true,
}

// validateWorkflowRunReport checks a worker report before it is stored.
func validateWorkflowRunReport(run *WorkflowRun) error {
	if _, err := uuid.Parse(run.ID); err != nil {
		return &ErrInvalidWorkflow{Field: "run_id", Msg: "run_id must be a UUID"}
	}
	if !reportableRunStatuses[run.Status] {
		return &ErrInvalidWorkflow{Field: "status", Msg: `status must be "running", "success", "failed" or "cancelled"`}
	}
	if run.Trigger != "" && run.Trigger != WorkflowTriggerManual && run.Trigger != WorkflowTriggerSchedule {
		return &ErrInvalidWorkflow{Field: "trigger", Msg: `trigger must be "manual" or "schedule"`}
	}
	if len(run.StepRuns) > MaxWorkflowSteps {
		return &ErrInvalidWorkflow{Field: "step_runs", Msg: fmt.Sprintf("at most %d step runs", MaxWorkflowSteps)}
	}
	seen := make(map[int]bool, len(run.StepRuns))
	for i, sr := range run.StepRuns {
		if err := validateStepRunReport(fmt.Sprintf("step_runs[%d]", i), sr); err != nil {
			return err
		}
		if seen[sr.Position] {
			return &ErrInvalidWorkflow{Field: fmt.Sprintf("step_runs[%d].position", i), Msg: "duplicate position"}
		}
		seen[sr.Position] = true
	}
	return nil
}

func validateStepRunReport(field string, sr WorkflowStepRun) error {
	if sr.Position < 0 || sr.Position >= MaxWorkflowSteps {
		return &ErrInvalidWorkflow{Field: field + ".position", Msg: fmt.Sprintf("position must be 0..%d", MaxWorkflowSteps-1)}
	}
	if err := validateStepRef(field, sr.Kind, sr.RefID); err != nil {
		return err
	}
	if !stepRunStatuses[sr.Status] {
		return &ErrInvalidWorkflow{Field: field + ".status", Msg: "unknown step status"}
	}
	if sr.Attempt < 0 || sr.Attempt > MaxStepRetries+1 {
		return &ErrInvalidWorkflow{Field: field + ".attempt", Msg: fmt.Sprintf("attempt must be 0 to %d", MaxStepRetries+1)}
	}
	if sr.MaxAttempts < 0 || sr.MaxAttempts > MaxStepRetries+1 {
		return &ErrInvalidWorkflow{Field: field + ".max_attempts", Msg: fmt.Sprintf("max_attempts must be 0 to %d", MaxStepRetries+1)}
	}
	return validateStepRunLinks(field, sr)
}

// validateStepRunLinks checks the run ids a step run links to. A step links
// only to a run of its own kind: a pipeline run on a transformation step
// would show that pipeline's warnings, and link it, as the step's. That the
// run is one of the step's own pipeline is checked by the store against the
// run's row (UpsertWorkflowRun).
func validateStepRunLinks(field string, sr WorkflowStepRun) error {
	if sr.Kind == StepKindTransformation && sr.PipelineRunID != "" {
		return &ErrInvalidWorkflow{Field: field + ".pipeline_run_id", Msg: "a transformation step has no pipeline run"}
	}
	if sr.Kind == StepKindPipeline && sr.TransformationRunID != "" {
		return &ErrInvalidWorkflow{Field: field + ".transformation_run_id", Msg: "a pipeline step has no transformation run"}
	}
	for name, id := range map[string]string{"pipeline_run_id": sr.PipelineRunID, "transformation_run_id": sr.TransformationRunID} {
		if id == "" {
			continue
		}
		if _, err := uuid.Parse(id); err != nil {
			return &ErrInvalidWorkflow{Field: field + "." + name, Msg: name + " must be a UUID"}
		}
	}
	return nil
}

// --- Cron ---

// cronMacros are shorthand schedules the worker's croniter would accept but
// the Console's cron editor rejects (it cannot display them), so they are
// refused here too, with the five-field equivalent as the fix.
var cronMacros = map[string]string{
	"@yearly": "0 0 1 1 *", "@annually": "0 0 1 1 *", "@monthly": "0 0 1 * *", "@weekly": "0 0 * * 0",
	"@daily": "0 0 * * *", "@midnight": "0 0 * * *", "@hourly": "0 * * * *",
}

// cronField describes one of the five standard fields.
type cronField struct {
	name     string
	min, max int
	names    []string // index + min = value, for month/day-of-week names
}

var cronFields = []cronField{
	{name: "minute", min: 0, max: 59},
	{name: "hour", min: 0, max: 23},
	{name: "day of month", min: 1, max: 31},
	{name: "month", min: 1, max: 12, names: []string{"jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"}},
	// 7 is Sunday as well as 0, as in croniter.
	{name: "day of week", min: 0, max: 7, names: []string{"sun", "mon", "tue", "wed", "thu", "fri", "sat"}},
}

// ValidateCronSchedule accepts an empty schedule (manual only) or a standard
// five-field cron expression whose fields are "*", values, ranges, lists and
// steps ("*/15", "1-5", "1-31/2", "mon,wed,fri"). That is a deliberate subset
// of what the worker's croniter parses: the forms on which the three readers
// of a schedule (this check, the worker's croniter and the Console's preview)
// read the same times, README § "One schedule rule". So @macros such as
// "@daily" are refused, and so are three forms the readers disagree on: a
// "*" inside a list ("*,1", which croniter reads as "*" and the Console as a
// restriction), a step after a single value ("7/2", which croniter and the
// Console end at different days), and a number with a sign ("+5").
func ValidateCronSchedule(schedule string) error {
	if schedule == "" {
		return nil
	}
	if strings.HasPrefix(schedule, "@") {
		if eq, ok := cronMacros[strings.ToLower(schedule)]; ok {
			return fmt.Errorf("%s shortcuts are not supported; use %q instead", schedule, eq)
		}
		return fmt.Errorf("%s shortcuts are not supported; use a five-field cron expression", schedule)
	}
	if strings.ContainsFunc(schedule, isOddCronSpace) {
		return errors.New("schedule may hold only plain spaces and tabs between its fields")
	}
	parts := strings.Fields(schedule)
	if len(parts) != len(cronFields) {
		return fmt.Errorf("schedule must be a five-field cron expression, got %d fields", len(parts))
	}
	for i, part := range parts {
		if err := cronFields[i].validate(part); err != nil {
			return fmt.Errorf("schedule %s field %q: %w", cronFields[i].name, part, err)
		}
	}
	return nil
}

// validate checks one field: a bare "*", or a list of items none of which
// is "*" (croniter reads "*,1" as "*", the Console as a restriction).
func (f cronField) validate(part string) error {
	items := strings.Split(part, ",")
	for _, item := range items {
		if item == "*" && len(items) > 1 {
			return errors.New("* already means every value, so it stands alone: write * or drop it from the list")
		}
		if err := f.validateItem(asciiLower(item)); err != nil {
			return err
		}
	}
	return nil
}

// isOddCronSpace is whitespace a schedule may not hold: anything but a space
// or a tab (a no-break space pasted from a web page, a line break).
func isOddCronSpace(r rune) bool {
	return unicode.IsSpace(r) && r != ' ' && r != '\t'
}

// validateItem checks one list item: "*" or "*/step", a value, or a range
// "a-b" with an optional "/step". A step after a single value ("5/10") is
// refused: croniter ends it at the field's last value and the Console at 7 for
// a day of week ("3/1" is Wednesday to Saturday to one, to Sunday to the
// other), and classic cron does not take it at all; the range says the same
// thing unambiguously.
func (f cronField) validateItem(item string) error {
	base, step, hasStep := strings.Cut(item, "/")
	if hasStep {
		if n, err := plainNumber(step); err != nil || n < 1 {
			return errors.New("step must be a positive number")
		}
	}
	if base == "*" {
		return nil
	}
	lo, hi, isRange := strings.Cut(base, "-")
	a, err := f.value(lo)
	if err != nil {
		return err
	}
	if !isRange {
		if hasStep {
			return f.valueStepError(lo, a, step)
		}
		return nil
	}
	b, err := f.value(hi)
	if err != nil {
		return err
	}
	if a > b {
		return errors.New("range start is after its end")
	}
	return nil
}

// valueStepError says what to write for "a/step". The worker and the
// Console read the form as different days of the week, so the range it
// suggests is the one classic cron would mean, ending a day of week at 6
// (Saturday): "1/2" was Monday, Wednesday and Friday to croniter.
func (f cronField) valueStepError(lo string, a int, step string) error {
	last := f.max
	if f.name == "day of week" {
		last = 6
	}
	if a >= last {
		return errors.New("a step follows * or a range, not a single value (the worker and the Console read this one as different days): write the values as a list")
	}
	return fmt.Errorf("a step follows * or a range, not a single value: write %s-%d/%s", lo, last, step)
}

// asciiLower lowers A-Z only: strings.ToLower also maps letters such as "İ"
// to ASCII ones, which the published pattern, the worker and the Console
// refuse ("FRİ" is not "fri" to them).
func asciiLower(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' {
			return r + ('a' - 'A')
		}
		return r
	}, s)
}

// plainNumber reads s as digits only: strconv.Atoi also takes a sign, which
// the Console's cron editor refuses ("+5").
func plainNumber(s string) (int, error) {
	if s == "" || strings.ContainsFunc(s, func(r rune) bool { return r < '0' || r > '9' }) {
		return 0, fmt.Errorf("%q is not a number", s)
	}
	return strconv.Atoi(s)
}

func (f cronField) value(s string) (int, error) {
	for i, n := range f.names {
		if s == n {
			return f.min + i, nil
		}
	}
	n, err := plainNumber(s)
	if err != nil {
		return 0, fmt.Errorf("%q is not a number", s)
	}
	if n < f.min || n > f.max {
		return 0, fmt.Errorf("%d is outside %d-%d", n, f.min, f.max)
	}
	return n, nil
}

// --- Run-history page tokens ---

// encodeWorkflowRunCursor renders a cursor as an opaque, URL-safe token.
func encodeWorkflowRunCursor(c WorkflowRunCursor) string {
	raw := c.CreatedAt.UTC().Format(time.RFC3339Nano) + "|" + c.ID
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

// decodeWorkflowRunCursor parses a page token; "" is the first page (nil).
func decodeWorkflowRunCursor(token string) (*WorkflowRunCursor, error) {
	if token == "" {
		return nil, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return nil, ErrInvalidPageToken
	}
	ts, id, ok := strings.Cut(string(raw), "|")
	if !ok {
		return nil, ErrInvalidPageToken
	}
	createdAt, err := time.Parse(time.RFC3339Nano, ts)
	if err != nil {
		return nil, ErrInvalidPageToken
	}
	if _, err := uuid.Parse(id); err != nil {
		return nil, ErrInvalidPageToken
	}
	return &WorkflowRunCursor{CreatedAt: createdAt, ID: id}, nil
}
