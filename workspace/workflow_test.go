package workspace_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// --- In-memory fakes ---

// fakeWorkflowStore is an in-memory WorkflowRepository with the same
// observable semantics as the postgres store: unique names per workspace,
// upsert-by-id that refuses to move a run to another workflow, step runs
// upserted by position.
type fakeWorkflowStore struct {
	workflows map[workspace.WorkflowID]*workspace.Workflow
	runs      map[string]*workspace.WorkflowRun
	announced map[string]bool // ClaimWorkflowRunFailure
	nextID    int
	clock     time.Time
}

func newFakeWorkflowStore() *fakeWorkflowStore {
	return &fakeWorkflowStore{
		workflows: map[workspace.WorkflowID]*workspace.Workflow{},
		runs:      map[string]*workspace.WorkflowRun{},
		announced: map[string]bool{},
		clock:     time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	}
}

func (f *fakeWorkflowStore) newID() string {
	f.nextID++
	return fmt.Sprintf("00000000-0000-4000-8000-%012d", f.nextID)
}

func (f *fakeWorkflowStore) tick() time.Time {
	f.clock = f.clock.Add(time.Second)
	return f.clock
}

func (f *fakeWorkflowStore) nameTaken(w *workspace.Workflow) bool {
	for _, other := range f.workflows {
		if other.ID != w.ID && other.CustomerSlug == w.CustomerSlug &&
			(other.Name == w.Name || other.DisplayName == w.DisplayName) {
			return true
		}
	}
	return false
}

func (f *fakeWorkflowStore) CreateWorkflow(_ context.Context, w *workspace.Workflow) error {
	if f.nameTaken(w) {
		return workspace.ErrWorkflowAlreadyExists
	}
	w.ID = workspace.WorkflowID(f.newID())
	cp := *w
	cp.Steps = append([]workspace.WorkflowStep(nil), w.Steps...)
	f.workflows[w.ID] = &cp
	return nil
}

func (f *fakeWorkflowStore) GetWorkflow(_ context.Context, id workspace.WorkflowID) (*workspace.Workflow, error) {
	w, ok := f.workflows[id]
	if !ok {
		return nil, workspace.ErrWorkflowNotFound
	}
	cp := *w
	return &cp, nil
}

func (f *fakeWorkflowStore) GetWorkflowByName(_ context.Context, slug, name string) (*workspace.Workflow, error) {
	for _, w := range f.workflows {
		if w.CustomerSlug == slug && w.Name == name {
			cp := *w
			return &cp, nil
		}
	}
	return nil, workspace.ErrWorkflowNotFound
}

func (f *fakeWorkflowStore) ListWorkflowsByCustomer(_ context.Context, slug string) ([]workspace.Workflow, error) {
	var out []workspace.Workflow
	for _, w := range f.workflows {
		if w.CustomerSlug == slug {
			out = append(out, *w)
		}
	}
	return out, nil
}

func (f *fakeWorkflowStore) UpdateWorkflow(_ context.Context, w *workspace.Workflow) error {
	current, ok := f.workflows[w.ID]
	if !ok {
		return workspace.ErrWorkflowNotFound
	}
	if w.Name != current.Name {
		return fmt.Errorf("fake store: a workflow's name cannot change (%s to %s)", current.Name, w.Name)
	}
	if f.nameTaken(w) {
		return workspace.ErrWorkflowAlreadyExists
	}
	cp := *w
	f.workflows[w.ID] = &cp
	return nil
}

func (f *fakeWorkflowStore) SetWorkflowEnabled(_ context.Context, id workspace.WorkflowID, enabled bool, at time.Time, _ workspace.Precondition) (int64, error) {
	w, ok := f.workflows[id]
	if !ok {
		return 0, workspace.ErrWorkflowNotFound
	}
	w.Enabled, w.UpdatedAt = enabled, at
	return w.Version, nil
}

func (f *fakeWorkflowStore) ListRunningWorkflowRuns(_ context.Context, slug string) ([]workspace.WorkflowRun, error) {
	var out []workspace.WorkflowRun
	for _, r := range f.runs {
		w, ok := f.workflows[r.WorkflowID]
		if !ok || w.CustomerSlug != slug || r.Status != workspace.RunStatusRunning {
			continue
		}
		cp := *r
		cp.StepRuns = append([]workspace.WorkflowStepRun(nil), r.StepRuns...)
		out = append(out, cp)
	}
	return out, nil
}

// FailStuckWorkflowRun is the fake's atomic sweep write: the store is not
// shared between goroutines, so the run read here is the one written.
func (f *fakeWorkflowStore) FailStuckWorkflowRun(ctx context.Context, runID string, fail func(*workspace.WorkflowRun) bool) (*workspace.WorkflowRun, error) {
	r, ok := f.runs[runID]
	if !ok || r.Status != workspace.RunStatusRunning {
		return nil, nil
	}
	cp := *r
	cp.StepRuns = append([]workspace.WorkflowStepRun(nil), r.StepRuns...)
	if !fail(&cp) {
		return nil, nil
	}
	if err := f.UpsertWorkflowRun(ctx, &cp); err != nil {
		return nil, err
	}
	return &cp, nil
}

func finished(status string) bool {
	return workspace.RunFinished(status)
}

// CancelWorkflowRun is the store's cancel as Postgres does it.
func (f *fakeWorkflowStore) CancelWorkflowRun(_ context.Context, id workspace.WorkflowID, runID string, at time.Time, message string) (*workspace.WorkflowRun, error) {
	r, ok := f.runs[runID]
	if !ok || r.WorkflowID != id {
		return nil, workspace.ErrWorkflowRunNotFound
	}
	switch {
	case finished(r.Status):
		return nil, workspace.ErrRunFinished
	case r.Status == workspace.RunStatusPending:
		r.Status, r.CompletedAt, r.ErrorMessage, r.CancelRequestedAt = workspace.RunStatusCancelled, &at, message, &at
	case r.CancelRequestedAt == nil:
		r.CancelRequestedAt = &at
	}
	cp := *r
	cp.StepRuns = append([]workspace.WorkflowStepRun(nil), r.StepRuns...)
	return &cp, nil
}

func (f *fakeWorkflowStore) WorkflowRunCancelRequested(_ context.Context, runID string) (bool, error) {
	r, ok := f.runs[runID]
	return ok && (r.Status == workspace.RunStatusCancelled || r.CancelRequestedAt != nil), nil
}

func (f *fakeWorkflowStore) DeleteWorkflow(_ context.Context, id workspace.WorkflowID, _ workspace.Precondition) error {
	if _, ok := f.workflows[id]; !ok {
		return workspace.ErrWorkflowNotFound
	}
	delete(f.workflows, id)
	for rid, r := range f.runs {
		if r.WorkflowID == id {
			delete(f.runs, rid)
		}
	}
	return nil
}

func (f *fakeWorkflowStore) GetEnabledWorkflows(ctx context.Context, slug string) ([]workspace.Workflow, error) {
	var out []workspace.Workflow
	for _, w := range f.workflows {
		if w.CustomerSlug != slug {
			continue
		}
		cp := *w
		if pending, _ := f.GetPendingWorkflowRun(ctx, w.ID); pending != nil {
			cp.TriggerNow, cp.PendingRunID = true, pending.ID
		}
		// The cron baseline: the newest run that left pending.
		for _, r := range f.sortedRuns(w.ID) {
			if r.Status != workspace.RunStatusPending && (r.Status != workspace.RunStatusCancelled || r.StartedAt != nil) {
				cp.LastRunStatus, cp.LastRunAt = r.Status, r.StartedAt
				break
			}
		}
		if cp.Enabled || cp.TriggerNow {
			out = append(out, cp)
		}
	}
	return out, nil
}

func (f *fakeWorkflowStore) sortedRuns(id workspace.WorkflowID) []workspace.WorkflowRun {
	var out []workspace.WorkflowRun
	for _, r := range f.runs {
		if r.WorkflowID == id {
			out = append(out, *r)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.After(out[j].CreatedAt)
		}
		return out[i].ID > out[j].ID
	})
	return out
}

func (f *fakeWorkflowStore) GetPendingWorkflowRun(_ context.Context, id workspace.WorkflowID) (*workspace.WorkflowRun, error) {
	runs := f.sortedRuns(id)
	for i := len(runs) - 1; i >= 0; i-- {
		if runs[i].Status == workspace.RunStatusPending {
			return &runs[i], nil
		}
	}
	return nil, nil
}

func (f *fakeWorkflowStore) CreateWorkflowRun(_ context.Context, run *workspace.WorkflowRun) error {
	if run.ID == "" {
		run.ID = f.newID()
	}
	run.CreatedAt = f.tick()
	cp := *run
	f.runs[run.ID] = &cp
	return nil
}

func (f *fakeWorkflowStore) UpsertWorkflowRun(_ context.Context, run *workspace.WorkflowRun) error {
	existing, ok := f.runs[run.ID]
	if !ok {
		cp := *run
		cp.CreatedAt = f.tick()
		if cp.Trigger == "" {
			cp.Trigger = workspace.WorkflowTriggerSchedule
		}
		cp.StepRuns = append([]workspace.WorkflowStepRun(nil), run.StepRuns...)
		f.runs[run.ID] = &cp
		return nil
	}
	if existing.WorkflowID != run.WorkflowID {
		return workspace.ErrWorkflowRunNotFound
	}
	if finished(existing.Status) && !finished(run.Status) {
		return workspace.ErrRunFinished
	}
	if existing.Status == workspace.RunStatusCancelled && run.Status != workspace.RunStatusCancelled {
		return workspace.ErrRunFinished
	}
	existing.Status = run.Status
	existing.CompletedAt = run.CompletedAt
	existing.ErrorMessage = run.ErrorMessage
	if run.Trigger != "" {
		existing.Trigger = run.Trigger
	}
	if run.StartedAt != nil {
		existing.StartedAt = run.StartedAt
	}
	for _, sr := range run.StepRuns {
		existing.StepRuns = upsertStepRun(existing.StepRuns, sr)
	}
	return nil
}

// ClaimWorkflowRunFailure is the store's claim as Postgres answers it:
// true once per run that reads failed.
func (f *fakeWorkflowStore) ClaimWorkflowRunFailure(_ context.Context, runID string) (bool, error) {
	run, ok := f.runs[runID]
	if !ok || run.Status != workspace.RunStatusFailed || run.CancelRequestedAt != nil || f.announced[runID] {
		return false, nil
	}
	f.announced[runID] = true
	return true, nil
}

func upsertStepRun(steps []workspace.WorkflowStepRun, sr workspace.WorkflowStepRun) []workspace.WorkflowStepRun {
	for i := range steps {
		if steps[i].Position == sr.Position {
			// As Postgres: the first non-zero allowance is the run's snapshot.
			if steps[i].MaxAttempts != 0 {
				sr.MaxAttempts = steps[i].MaxAttempts
			}
			steps[i] = sr
			return steps
		}
	}
	steps = append(steps, sr)
	sort.Slice(steps, func(i, j int) bool { return steps[i].Position < steps[j].Position })
	return steps
}

func (f *fakeWorkflowStore) ListWorkflowRuns(_ context.Context, id workspace.WorkflowID, limit int, after *workspace.WorkflowRunCursor) ([]workspace.WorkflowRun, error) {
	var out []workspace.WorkflowRun
	for _, r := range f.sortedRuns(id) {
		if after != nil && !olderThan(r, after) {
			continue
		}
		out = append(out, r)
		if len(out) == limit {
			break
		}
	}
	return out, nil
}

func olderThan(r workspace.WorkflowRun, c *workspace.WorkflowRunCursor) bool {
	if r.CreatedAt.Equal(c.CreatedAt) {
		return r.ID < c.ID
	}
	return r.CreatedAt.Before(c.CreatedAt)
}

// fakeRefs serves pipelines and transformations by id, enabled (an agent's
// run checks every step's target).
type fakeRefs struct {
	pipelines       map[workspace.PipelineID]string // id → customer slug
	transformations map[workspace.TransformationID]string
}

func (f *fakeRefs) GetPipeline(_ context.Context, id workspace.PipelineID) (*workspace.Pipeline, error) {
	slug, ok := f.pipelines[id]
	if !ok {
		return nil, workspace.ErrPipelineNotFound
	}
	return &workspace.Pipeline{ID: id, CustomerSlug: slug, Enabled: true}, nil
}

func (f *fakeRefs) GetTransformation(_ context.Context, id workspace.TransformationID) (*workspace.Transformation, error) {
	slug, ok := f.transformations[id]
	if !ok {
		return nil, workspace.ErrTransformationNotFound
	}
	return &workspace.Transformation{ID: id, CustomerSlug: slug, Enabled: true}, nil
}

type recordingNotifier struct{ notes []workspace.Notification }

func (r *recordingNotifier) Notify(_ context.Context, n workspace.Notification) error {
	r.notes = append(r.notes, n)
	return nil
}

// Fixture ids: acme owns pipeAcme and trAcme, evil owns pipeEvil.
const (
	pipeAcme = "11111111-1111-4111-8111-111111111111"
	pipe2    = "11111111-1111-4111-8111-222222222222"
	pipeEvil = "11111111-1111-4111-8111-999999999999"
	trAcme   = "22222222-2222-4222-8222-111111111111"
	missing  = "33333333-3333-4333-8333-333333333333"
	runA     = "44444444-4444-4444-8444-444444444444"
)

type workflowFixture struct {
	svc   *workspace.WorkflowService
	store *fakeWorkflowStore
	notes *recordingNotifier
}

func newWorkflowFixture() workflowFixture {
	store := newFakeWorkflowStore()
	refs := &fakeRefs{
		pipelines: map[workspace.PipelineID]string{
			pipeAcme: "acme", pipe2: "acme", pipeEvil: "evil",
		},
		transformations: map[workspace.TransformationID]string{trAcme: "acme"},
	}
	notes := &recordingNotifier{}
	return workflowFixture{
		svc: &workspace.WorkflowService{
			Workspaces: &mockCustomerReader{
				getByUserIDFn: func(_ context.Context, id core.UserID) (*workspace.Workspace, error) {
					slug, _ := strings.CutPrefix(string(id), "user-")
					return &workspace.Workspace{Slug: slug}, nil
				},
			},
			Workflows:       store,
			Pipelines:       refs,
			Transformations: refs,
			Notifications:   notes,
		},
		store: store,
		notes: notes,
	}
}

func pipeStep(id string) workspace.WorkflowStep {
	return workspace.NewWorkflowStep(workspace.StepKindPipeline, id)
}

func trStep(id string) workspace.WorkflowStep {
	return workspace.NewWorkflowStep(workspace.StepKindTransformation, id)
}

func (fx workflowFixture) create(t *testing.T, name string, steps ...workspace.WorkflowStep) *workspace.Workflow {
	t.Helper()
	w, err := fx.svc.CreateWorkflow(context.Background(), "user-acme", &workspace.Workflow{DisplayName: name, Enabled: true, Steps: steps})
	if err != nil {
		t.Fatalf("CreateWorkflow(%q) error = %v", name, err)
	}
	return w
}

func invalidField(t *testing.T, err error) string {
	t.Helper()
	var inv *workspace.ErrInvalidWorkflow
	if !errors.As(err, &inv) {
		t.Fatalf("error = %v, want *ErrInvalidWorkflow", err)
	}
	return inv.Field
}

// --- Tests ---

func TestWorkflowService_Create(t *testing.T) {
	fx := newWorkflowFixture()
	w := fx.create(t, "nightly", pipeStep(pipeAcme), trStep(trAcme))

	if w.CustomerSlug != "acme" || w.Name != "nightly" || !w.Enabled {
		t.Fatalf("created = %+v, want acme/nightly/enabled", w)
	}
	if len(w.Steps) != 2 || w.Steps[0].Position != 0 || w.Steps[1].Position != 1 {
		t.Fatalf("steps = %+v, want positions 0,1", w.Steps)
	}
	if w.Steps[1].RefID() != trAcme {
		t.Fatalf("step 1 ref = %q", w.Steps[1].RefID())
	}
}

func TestWorkflowService_CreateValidation(t *testing.T) {
	tooMany := make([]workspace.WorkflowStep, workspace.MaxWorkflowSteps+1)
	for i := range tooMany {
		tooMany[i] = pipeStep(fmt.Sprintf("11111111-1111-4111-8111-%012d", i))
	}
	cases := []struct {
		name      string
		w         workspace.Workflow
		wantField string
	}{
		{"name required", workspace.Workflow{DisplayName: "", Steps: []workspace.WorkflowStep{pipeStep(pipeAcme)}}, "name"},
		{"no steps", workspace.Workflow{DisplayName: "x"}, "steps"},
		{"too many steps", workspace.Workflow{DisplayName: "x", Steps: tooMany}, "steps"},
		{"bad kind", workspace.Workflow{DisplayName: "x", Steps: []workspace.WorkflowStep{{Kind: "sql"}}}, "steps[0].kind"},
		{"bad uuid", workspace.Workflow{DisplayName: "x", Steps: []workspace.WorkflowStep{pipeStep("nope")}}, "steps[0].ref_id"},
		{"duplicate step", workspace.Workflow{DisplayName: "x", Steps: []workspace.WorkflowStep{pipeStep(pipeAcme), trStep(trAcme), pipeStep(pipeAcme)}}, "steps[2].ref_id"},
		{"missing ref", workspace.Workflow{DisplayName: "x", Steps: []workspace.WorkflowStep{pipeStep(missing)}}, "steps[0].ref_id"},
		{"kind/ref mismatch", workspace.Workflow{DisplayName: "x", Steps: []workspace.WorkflowStep{trStep(pipeAcme)}}, "steps[0].ref_id"},
		{"cross-tenant ref", workspace.Workflow{DisplayName: "x", Steps: []workspace.WorkflowStep{pipeStep(pipeAcme), pipeStep(pipeEvil)}}, "steps[1].ref_id"},
		{"bad cron", workspace.Workflow{DisplayName: "x", Schedule: "every day", Steps: []workspace.WorkflowStep{pipeStep(pipeAcme)}}, "schedule"},
		{"long description", workspace.Workflow{DisplayName: "x", Description: strings.Repeat("a", 2001), Steps: []workspace.WorkflowStep{pipeStep(pipeAcme)}}, "description"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := newWorkflowFixture()
			w := tc.w
			_, err := fx.svc.CreateWorkflow(context.Background(), "user-acme", &w)
			if got := invalidField(t, err); got != tc.wantField {
				t.Fatalf("field = %q, want %q (err %v)", got, tc.wantField, err)
			}
			if len(fx.store.workflows) != 0 {
				t.Fatal("an invalid workflow was stored")
			}
		})
	}
}

func TestWorkflowService_DuplicateName(t *testing.T) {
	fx := newWorkflowFixture()
	fx.create(t, "nightly", pipeStep(pipeAcme))
	_, err := fx.svc.CreateWorkflow(context.Background(), "user-acme", &workspace.Workflow{DisplayName: "nightly", Steps: []workspace.WorkflowStep{pipeStep(pipe2)}})
	if !errors.Is(err, workspace.ErrWorkflowAlreadyExists) {
		t.Fatalf("error = %v, want ErrWorkflowAlreadyExists", err)
	}
	// Names are unique per workspace, not globally.
	fx.store.workflows["other"] = &workspace.Workflow{ID: "other", CustomerSlug: "evil", Name: "elsewhere"}
	if _, err := fx.svc.CreateWorkflow(context.Background(), "user-evil", &workspace.Workflow{DisplayName: "nightly", Steps: []workspace.WorkflowStep{pipeStep(pipeEvil)}}); err != nil {
		t.Fatalf("same name in another workspace: %v", err)
	}
}

func TestValidateCronSchedule(t *testing.T) {
	valid := []string{
		"", "0 * * * *", "*/15 2-4 1,15 jan-mar mon-fri", "0 0 * * 7", "5 4 * * sun",
		// The demo's schedules.
		"0 0 */6 * *", "0 0 1 * *", "0 5 1 * *",
		// Both day fields restricted: a day matching either runs (README § "One schedule rule").
		"0 0 1,15 * mon", "0 0 */10 * 1-7/2",
		// Leading zeros, a step in a list, ranges through 7.
		"05 00 01 * *", "*/20,5 0 1 * *", "0 0 * * 5-7", "0 0 1-31/2 * *",
	}
	for _, s := range valid {
		if err := workspace.ValidateCronSchedule(s); err != nil {
			t.Errorf("ValidateCronSchedule(%q) = %v, want nil", s, err)
		}
	}
	invalid := []string{"daily", "* * * *", "* * * * * *", "60 * * * *", "* 24 * * *", "* * 0 * *", "* * * 13 *", "*/0 * * * *", "5-1 * * * *", "* * * * funday", "@reboot", "@daily", "@HOURLY"}
	for _, s := range invalid {
		if err := workspace.ValidateCronSchedule(s); err == nil {
			t.Errorf("ValidateCronSchedule(%q) = nil, want error", s)
		}
	}
	// The forms the worker's croniter and the Console's preview read
	// differently are refused with what to write instead.
	disagree := map[string]string{
		"0 0 */3 * *,1": "* already means every value",
		"* * *,1 * *":   "* already means every value",
		"0 0 * * 7/2":   "not a single value: write the value itself, or a list of values",
		"0 0 * * 1/2":   "write 1-6/2",
		"0 0 * * FRİ":   `"frİ" is not a number`,
		"5/10 * * * *":  "write 5-59/10",
		"+5 * * * *":    `"+5" is not a number`,
		"*/+5 * * * *":  "step must be a positive number",
		"0 0 1-+3 * *":  `"+3" is not a number`,
	}
	for s, want := range disagree {
		err := workspace.ValidateCronSchedule(s)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("ValidateCronSchedule(%q) = %v, want an error containing %q", s, err, want)
		}
	}
}

func TestWorkflowService_TenantIsolation(t *testing.T) {
	fx := newWorkflowFixture()
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	ctx := context.Background()

	if _, _, err := fx.svc.GetWorkflow(ctx, "user-evil", w.ID); !errors.Is(err, workspace.ErrWorkflowNotFound) {
		t.Errorf("Get: %v", err)
	}
	if _, err := fx.svc.UpdateWorkflow(ctx, "user-evil", &workspace.Workflow{ID: w.ID, DisplayName: "x", Steps: []workspace.WorkflowStep{pipeStep(pipeEvil)}}); !errors.Is(err, workspace.ErrWorkflowNotFound) {
		t.Errorf("Update: %v", err)
	}
	if err := fx.svc.DeleteWorkflow(ctx, "user-evil", w.ID, workspace.Precondition{}); !errors.Is(err, workspace.ErrWorkflowNotFound) {
		t.Errorf("Delete: %v", err)
	}
	if _, err := fx.svc.TriggerWorkflow(ctx, "user-evil", w.ID); !errors.Is(err, workspace.ErrWorkflowNotFound) {
		t.Errorf("Trigger: %v", err)
	}
	if _, _, err := fx.svc.ListWorkflowRuns(ctx, "user-evil", w.ID, 0, ""); !errors.Is(err, workspace.ErrWorkflowNotFound) {
		t.Errorf("ListRuns: %v", err)
	}
	if list, _ := fx.svc.ListWorkflows(ctx, "user-evil"); len(list) != 0 {
		t.Errorf("List leaked %d workflows", len(list))
	}
	if cfgs, _ := fx.svc.GetWorkflowConfigs(ctx, "evil"); len(cfgs) != 0 {
		t.Errorf("GetWorkflowConfigs leaked %d workflows", len(cfgs))
	}
	err := fx.svc.ReportWorkflowRun(ctx, "evil", &workspace.WorkflowRun{ID: runA, WorkflowID: w.ID, Status: "running"})
	if !errors.Is(err, workspace.ErrWorkflowNotFound) {
		t.Errorf("Report from another tenant: %v", err)
	}
	if len(fx.store.runs) != 0 {
		t.Error("a cross-tenant report was stored")
	}
}

func TestWorkflowService_Update(t *testing.T) {
	fx := newWorkflowFixture()
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	got, err := fx.svc.UpdateWorkflow(context.Background(), "user-acme", &workspace.Workflow{
		ID: w.ID, DisplayName: "nightly", Schedule: "0 2 * * *", Enabled: false,
		Steps: []workspace.WorkflowStep{trStep(trAcme), pipeStep(pipeAcme)},
	})
	if err != nil {
		t.Fatalf("UpdateWorkflow() error = %v", err)
	}
	if got.Enabled || got.Schedule != "0 2 * * *" || got.Steps[0].Kind != workspace.StepKindTransformation || got.Steps[1].Position != 1 {
		t.Fatalf("updated = %+v", got)
	}
	if !got.CreatedAt.Equal(w.CreatedAt) {
		t.Error("CreatedAt changed on update")
	}
}

func TestWorkflowService_Trigger(t *testing.T) {
	fx := newWorkflowFixture()
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	ctx := context.Background()

	run, err := fx.svc.TriggerWorkflow(ctx, "user-acme", w.ID)
	if err != nil {
		t.Fatalf("TriggerWorkflow() error = %v", err)
	}
	if run.Status != "pending" || run.Trigger != "manual" || run.ID == "" {
		t.Fatalf("run = %+v, want a pending manual run", run)
	}
	again, err := fx.svc.TriggerWorkflow(ctx, "user-acme", w.ID)
	if err != nil || again.ID != run.ID {
		t.Fatalf("second trigger = %+v, %v; want the same pending run", again, err)
	}

	// A disabled workflow with a pending run is still served, flagged.
	fx.store.workflows[w.ID].Enabled = false
	cfgs, err := fx.svc.GetWorkflowConfigs(ctx, "acme")
	if err != nil || len(cfgs) != 1 || !cfgs[0].TriggerNow || cfgs[0].PendingRunID != run.ID {
		t.Fatalf("configs = %+v, %v; want the pending run served", cfgs, err)
	}

	// Reporting the pending id clears trigger_now.
	if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{ID: run.ID, WorkflowID: w.ID, Status: "running"}); err != nil {
		t.Fatal(err)
	}
	if cfgs, _ := fx.svc.GetWorkflowConfigs(ctx, "acme"); len(cfgs) != 0 {
		t.Fatalf("disabled workflow still served after its run started: %+v", cfgs)
	}
	if fx.store.runs[run.ID].Trigger != "manual" {
		t.Error("a report without trigger overwrote the stored one")
	}
}

func TestWorkflowService_StepsGoneWithTheirTargets(t *testing.T) {
	fx := newWorkflowFixture()
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	// What the FK cascade leaves behind when the only target is deleted.
	fx.store.workflows[w.ID].Steps = nil

	if _, err := fx.svc.TriggerWorkflow(context.Background(), "user-acme", w.ID); !errors.Is(err, workspace.ErrWorkflowHasNoSteps) {
		t.Fatalf("Trigger on a stepless workflow: %v, want ErrWorkflowHasNoSteps", err)
	}
	if cfgs, _ := fx.svc.GetWorkflowConfigs(context.Background(), "acme"); len(cfgs) != 0 {
		t.Fatalf("stepless workflow served to the worker: %+v", cfgs)
	}
}

func stepRun(pos int, kind workspace.WorkflowStepKind, ref, status string) workspace.WorkflowStepRun {
	return workspace.WorkflowStepRun{Position: pos, Kind: kind, RefID: ref, Name: "n", Status: status}
}

func withRuns(sr workspace.WorkflowStepRun, pipelineRunID, transformationRunID string) workspace.WorkflowStepRun {
	sr.PipelineRunID, sr.TransformationRunID = pipelineRunID, transformationRunID
	return sr
}

// SetLastRun summarises the run's warned steps: how many, and their distinct
// snake_case codes in step order, capped.
func TestWorkflow_SetLastRunWarnings(t *testing.T) {
	warn := func(codes ...string) []workspace.RunWarning {
		out := make([]workspace.RunWarning, 0, len(codes))
		for _, c := range codes {
			out = append(out, workspace.RunWarning{Code: c, Message: c})
		}
		return out
	}
	var w workspace.Workflow
	w.SetLastRun(&workspace.WorkflowRun{Status: "success", StepRuns: []workspace.WorkflowStepRun{
		{Position: 0, Warnings: warn("paginator_fallback", "paginator_fallback")},
		{Position: 1},
		{Position: 2, Warnings: warn("Not A Code", "schema_drift", "paginator_fallback")},
	}})
	if w.LastRunWarnedSteps != 2 || !slices.Equal(w.LastRunWarningCodes, []string{"paginator_fallback", "schema_drift"}) {
		t.Fatalf("summary = %d %q, want 2 [paginator_fallback schema_drift]", w.LastRunWarnedSteps, w.LastRunWarningCodes)
	}

	// A clean run clears it.
	w.SetLastRun(&workspace.WorkflowRun{Status: "success", StepRuns: []workspace.WorkflowStepRun{{Position: 0}}})
	if w.LastRunWarnedSteps != 0 || w.LastRunWarningCodes != nil {
		t.Fatalf("after a clean run: %d %q", w.LastRunWarnedSteps, w.LastRunWarningCodes)
	}

	// The codes stop at ten; the count does not.
	var many [][]workspace.RunWarning
	for i := range 12 {
		many = append(many, warn(fmt.Sprintf("code_%d", i)))
	}
	w.SetLastRunWarnings(many)
	if w.LastRunWarnedSteps != 12 || len(w.LastRunWarningCodes) != 10 || w.LastRunWarningCodes[9] != "code_9" {
		t.Fatalf("capped summary = %d %q", w.LastRunWarnedSteps, w.LastRunWarningCodes)
	}
}

func TestWorkflowService_ReportIdempotent(t *testing.T) {
	fx := newWorkflowFixture()
	w := fx.create(t, "nightly", pipeStep(pipeAcme), trStep(trAcme))
	ctx := context.Background()

	report := func(status string, steps ...workspace.WorkflowStepRun) {
		t.Helper()
		err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{
			ID: runA, WorkflowID: w.ID, Status: status, StepRuns: steps, ErrorMessage: "boom",
		})
		if err != nil {
			t.Fatalf("ReportWorkflowRun(%s) error = %v", status, err)
		}
	}
	report("running", stepRun(0, "pipeline", pipeAcme, "running"), stepRun(1, "transformation", trAcme, "pending"))
	failed := stepRun(0, "pipeline", pipeAcme, "failed")
	failed.ErrorMessage = "source down"
	report("failed", failed, stepRun(1, "transformation", trAcme, "skipped"))
	report("failed", failed, stepRun(1, "transformation", trAcme, "skipped"))

	if len(fx.store.runs) != 1 {
		t.Fatalf("runs = %d, want one row for one run id", len(fx.store.runs))
	}
	got := fx.store.runs[runA]
	if got.Status != "failed" || got.Trigger != "schedule" || len(got.StepRuns) != 2 || got.StepRuns[1].Status != "skipped" {
		t.Fatalf("stored run = %+v", got)
	}
	if len(fx.notes.notes) != 1 {
		t.Fatalf("notifications = %d, want exactly one for the transition into failed", len(fx.notes.notes))
	}
	n := fx.notes.notes[0]
	if n.Type != "workflow_run" || n.CustomerSlug != "acme" || !strings.Contains(n.Body, "source down") || !strings.Contains(n.Title, "nightly") {
		t.Fatalf("notification = %+v", n)
	}
}

func TestWorkflowService_ReportSuccessDoesNotNotify(t *testing.T) {
	fx := newWorkflowFixture()
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	if err := fx.svc.ReportWorkflowRun(context.Background(), "acme", &workspace.WorkflowRun{
		ID: runA, WorkflowID: w.ID, Status: "success", StepRuns: []workspace.WorkflowStepRun{stepRun(0, "pipeline", pipeAcme, "success")},
	}); err != nil {
		t.Fatal(err)
	}
	if len(fx.notes.notes) != 0 {
		t.Fatalf("notifications = %+v, want none", fx.notes.notes)
	}
}

func TestWorkflowService_ReportRunIDBelongsToAnotherWorkflow(t *testing.T) {
	fx := newWorkflowFixture()
	a := fx.create(t, "a", pipeStep(pipeAcme))
	b := fx.create(t, "b", pipeStep(pipe2))
	ctx := context.Background()
	if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{ID: runA, WorkflowID: a.ID, Status: "running"}); err != nil {
		t.Fatal(err)
	}
	err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{ID: runA, WorkflowID: b.ID, Status: "running"})
	if !errors.Is(err, workspace.ErrWorkflowRunNotFound) {
		t.Fatalf("error = %v, want ErrWorkflowRunNotFound", err)
	}
}

func TestWorkflowService_ReportValidation(t *testing.T) {
	fx := newWorkflowFixture()
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	cases := []struct {
		name  string
		run   workspace.WorkflowRun
		field string
	}{
		{"run id", workspace.WorkflowRun{ID: "x", Status: "running"}, "run_id"},
		{"pending is not reportable", workspace.WorkflowRun{ID: runA, Status: "pending"}, "status"},
		{"trigger", workspace.WorkflowRun{ID: runA, Status: "running", Trigger: "chained"}, "trigger"},
		{"step status", workspace.WorkflowRun{ID: runA, Status: "running", StepRuns: []workspace.WorkflowStepRun{stepRun(0, "pipeline", pipeAcme, "done")}}, "step_runs[0].status"},
		{"step position", workspace.WorkflowRun{ID: runA, Status: "running", StepRuns: []workspace.WorkflowStepRun{stepRun(-1, "pipeline", pipeAcme, "running")}}, "step_runs[0].position"},
		{"duplicate position", workspace.WorkflowRun{ID: runA, Status: "running", StepRuns: []workspace.WorkflowStepRun{
			stepRun(0, "pipeline", pipeAcme, "running"), stepRun(0, "pipeline", pipeAcme, "running"),
		}}, "step_runs[1].position"},
		{"step kind", workspace.WorkflowRun{ID: runA, Status: "running", StepRuns: []workspace.WorkflowStepRun{stepRun(0, "sql", pipeAcme, "running")}}, "step_runs[0].kind"},
		// A step links only to a run of its own kind: a pipeline run on a
		// transformation step would show that pipeline's warnings as its own.
		{"pipeline run on a transformation step", workspace.WorkflowRun{ID: runA, Status: "running", StepRuns: []workspace.WorkflowStepRun{
			withRuns(stepRun(0, "transformation", trAcme, "success"), missing, ""),
		}}, "step_runs[0].pipeline_run_id"},
		{"transformation run on a pipeline step", workspace.WorkflowRun{ID: runA, Status: "running", StepRuns: []workspace.WorkflowStepRun{
			withRuns(stepRun(0, "pipeline", pipeAcme, "success"), "", missing),
		}}, "step_runs[0].transformation_run_id"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			run := tc.run
			run.WorkflowID = w.ID
			err := fx.svc.ReportWorkflowRun(context.Background(), "acme", &run)
			if got := invalidField(t, err); got != tc.field {
				t.Fatalf("field = %q, want %q", got, tc.field)
			}
		})
	}
}

func TestWorkflowService_ListRunsPagination(t *testing.T) {
	fx := newWorkflowFixture()
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	ctx := context.Background()
	for i := range 5 {
		id := fmt.Sprintf("55555555-5555-4555-8555-%012d", i)
		if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{ID: id, WorkflowID: w.ID, Status: "success"}); err != nil {
			t.Fatal(err)
		}
	}

	var seen []string
	token := ""
	for page := 0; ; page++ {
		runs, next, err := fx.svc.ListWorkflowRuns(ctx, "user-acme", w.ID, 2, token)
		if err != nil {
			t.Fatalf("page %d: %v", page, err)
		}
		for _, r := range runs {
			seen = append(seen, r.ID)
		}
		if next == "" {
			break
		}
		token = next
		if page > 5 {
			t.Fatal("pagination does not terminate")
		}
	}
	if len(seen) != 5 || seen[0] != "55555555-5555-4555-8555-000000000004" || seen[4] != "55555555-5555-4555-8555-000000000000" {
		t.Fatalf("pages = %v, want all five newest first", seen)
	}

	if _, _, err := fx.svc.ListWorkflowRuns(ctx, "user-acme", w.ID, 2, "garbage!"); !errors.Is(err, workspace.ErrInvalidPageToken) {
		t.Fatalf("bad token: %v, want ErrInvalidPageToken", err)
	}
}

// A dlt failure starts with a preamble that names no cause; the list row
// and the notification carry the cause instead.
func TestWorkflowService_FailureSummaryNamesTheDltCause(t *testing.T) {
	fx := newWorkflowFixture()
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	ctx := context.Background()
	failed := stepRun(0, "pipeline", pipeAcme, "failed")
	failed.Name, failed.ErrorMessage = "orders", dltStepFailed
	if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{
		ID: runA, WorkflowID: w.ID, Status: "failed", ErrorMessage: "step 1 (pipeline 'orders') failed: " + dltStepFailed,
		StepRuns: []workspace.WorkflowStepRun{failed},
	}); err != nil {
		t.Fatal(err)
	}
	got, _, err := fx.svc.GetWorkflow(ctx, "user-acme", w.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got.LastRunError, "400 Client Error") {
		t.Errorf("last_run_error = %q, want the cause", got.LastRunError)
	}
	if body := fx.notes.notes[0].Body; !strings.HasPrefix(body, `Step 1 (pipeline "orders") failed. In processing pipe`) || !strings.Contains(body, "400 Client Error") {
		t.Errorf("notification body = %q", body)
	}
}

// The list/get failure summary names the failed step and the summary line
// of its error, so a list row needs no call of its own.
func TestWorkflowService_GetCarriesFailureSummary(t *testing.T) {
	fx := newWorkflowFixture()
	w := fx.create(t, "nightly", pipeStep(pipeAcme), trStep(trAcme))
	ctx := context.Background()
	failed := stepRun(1, "transformation", trAcme, "failed")
	failed.Name, failed.ErrorMessage = "marts", "dbt failed\nTraceback (most recent call last): ..."
	if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{
		ID: runA, WorkflowID: w.ID, Status: "failed", ErrorMessage: "step 1 failed",
		StepRuns: []workspace.WorkflowStepRun{stepRun(0, "pipeline", pipeAcme, "success"), failed},
	}); err != nil {
		t.Fatal(err)
	}
	got, _, err := fx.svc.GetWorkflow(ctx, "user-acme", w.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.LastRunStatus != "failed" || got.LastRunError != "dbt failed" || got.LastFailedStepPosition == nil ||
		*got.LastFailedStepPosition != 1 || got.LastFailedStepName != "marts" {
		t.Fatalf("summary = %q %q %v %q", got.LastRunStatus, got.LastRunError, got.LastFailedStepPosition, got.LastFailedStepName)
	}
	// D: the notification names the step and carries only the summary line.
	if body := fx.notes.notes[0].Body; body != `Step 2 (transformation "marts") failed. dbt failed` {
		t.Errorf("notification body = %q", body)
	}

	// A later success clears it.
	if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{
		ID: "55555555-5555-4555-8555-555555555555", WorkflowID: w.ID, Status: "success",
	}); err != nil {
		t.Fatal(err)
	}
	got, _, _ = fx.svc.GetWorkflow(ctx, "user-acme", w.ID)
	if got.LastRunStatus != "success" || got.LastRunError != "" || got.LastFailedStepPosition != nil {
		t.Fatalf("summary after success = %+v", got)
	}
}

func TestWorkflowService_SetEnabled(t *testing.T) {
	fx := newWorkflowFixture()
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	ctx := context.Background()
	got, err := fx.svc.SetWorkflowEnabled(ctx, "user-acme", w.ID, false, workspace.Precondition{})
	if err != nil || got.Enabled || len(got.Steps) != 1 || got.Name != "nightly" {
		t.Fatalf("SetWorkflowEnabled = %+v, %v", got, err)
	}
	if _, err := fx.svc.SetWorkflowEnabled(ctx, "user-evil", w.ID, true, workspace.Precondition{}); !errors.Is(err, workspace.ErrWorkflowNotFound) {
		t.Fatalf("another workspace: %v, want ErrWorkflowNotFound", err)
	}
	if fx.store.workflows[w.ID].Enabled {
		t.Fatal("another workspace re-enabled it")
	}
}

// A run queued before its workflow lost every step can never run: serving
// configs fails it, once, with a message saying why.
func TestWorkflowService_StrandedPendingRunIsFailed(t *testing.T) {
	fx := newWorkflowFixture()
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	ctx := context.Background()
	run, err := fx.svc.TriggerWorkflow(ctx, "user-acme", w.ID)
	if err != nil {
		t.Fatal(err)
	}
	fx.store.workflows[w.ID].Steps = nil // the FK cascade

	for range 2 {
		if cfgs, err := fx.svc.GetWorkflowConfigs(ctx, "acme"); err != nil || len(cfgs) != 0 {
			t.Fatalf("configs = %+v, %v", cfgs, err)
		}
	}
	got := fx.store.runs[run.ID]
	if got.Status != "failed" || !strings.Contains(got.ErrorMessage, "every step") || got.CompletedAt == nil {
		t.Fatalf("stranded run = %+v", got)
	}
	if len(fx.notes.notes) != 1 {
		t.Fatalf("notifications = %d, want 1", len(fx.notes.notes))
	}
}

// A workflow whose latest run is still running is not offered to the worker
// (not even with a Run-now queued), so two runs never overlap.
func TestWorkflowService_RunningWorkflowIsWithheld(t *testing.T) {
	fx := newWorkflowFixture()
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	ctx := context.Background()
	started := time.Now()
	if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{
		ID: runA, WorkflowID: w.ID, Status: "running", StartedAt: &started,
		StepRuns: []workspace.WorkflowStepRun{stepRun(0, "pipeline", pipeAcme, "running")},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := fx.svc.TriggerWorkflow(ctx, "user-acme", w.ID); err != nil {
		t.Fatal(err)
	}
	if cfgs, _ := fx.svc.GetWorkflowConfigs(ctx, "acme"); len(cfgs) != 0 {
		t.Fatalf("running workflow served: %+v", cfgs)
	}
	done := started.Add(time.Minute)
	if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{
		ID: runA, WorkflowID: w.ID, Status: "success", StartedAt: &started, CompletedAt: &done,
		StepRuns: []workspace.WorkflowStepRun{stepRun(0, "pipeline", pipeAcme, "success")},
	}); err != nil {
		t.Fatal(err)
	}
	cfgs, _ := fx.svc.GetWorkflowConfigs(ctx, "acme")
	if len(cfgs) != 1 || !cfgs[0].TriggerNow {
		t.Fatalf("after the run finished: %+v, want it served with the queued Run-now", cfgs)
	}
}

func TestWorkflowService_SweepStuckRuns(t *testing.T) {
	fx := newWorkflowFixture()
	w := fx.create(t, "nightly", pipeStep(pipeAcme), trStep(trAcme), pipeStep(pipe2))
	ctx := context.Background()
	report := func(id string, started time.Time) {
		t.Helper()
		if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{
			ID: id, WorkflowID: w.ID, Status: "running", StartedAt: &started,
			StepRuns: []workspace.WorkflowStepRun{stepRun(0, "pipeline", pipeAcme, "success"), stepRun(1, "transformation", trAcme, "running")},
		}); err != nil {
			t.Fatal(err)
		}
	}
	stuckID, freshID := runA, "55555555-5555-4555-8555-555555555555"
	report(stuckID, time.Now().Add(-9*time.Hour))
	report(freshID, time.Now().Add(-time.Hour))

	for range 2 { // a second sweep finds nothing and notifies nothing
		if _, err := fx.svc.SweepStuckRuns(ctx, "acme", workspace.WorkflowStuckPolicy{StepTimeout: 8 * time.Hour}); err != nil {
			t.Fatal(err)
		}
	}
	got := fx.store.runs[stuckID]
	if got.Status != "failed" || got.CompletedAt == nil || !strings.Contains(got.ErrorMessage, "step 2 has been running") {
		t.Fatalf("stuck run = %+v", got)
	}
	want := []string{"success", "failed", "skipped"}
	if len(got.StepRuns) != 3 {
		t.Fatalf("step runs = %+v", got.StepRuns)
	}
	for i, sr := range got.StepRuns {
		if sr.Status != want[i] {
			t.Errorf("step %d status = %q, want %q", i, sr.Status, want[i])
		}
	}
	if fx.store.runs[freshID].Status != "running" {
		t.Error("a run whose step is inside the timeout was failed")
	}
	if len(fx.notes.notes) != 1 {
		t.Fatalf("notifications = %d, want exactly 1", len(fx.notes.notes))
	}
	// Another workspace's sweep leaves acme's runs alone.
	if n, _ := fx.svc.SweepStuckRuns(ctx, "evil", workspace.WorkflowStuckPolicy{StepTimeout: time.Minute, IdleGrace: time.Minute}); n != 0 {
		t.Fatalf("evil sweep failed %d acme runs", n)
	}
}

// timedStep is a step run with its transition times, as the worker reports
// them: started when it began, completed when it ended.
func timedStep(pos int, kind workspace.WorkflowStepKind, ref, status string, started, completed *time.Time) workspace.WorkflowStepRun {
	sr := stepRun(pos, kind, ref, status)
	sr.StartedAt, sr.CompletedAt = started, completed
	return sr
}

func ago(d time.Duration) *time.Time {
	t := time.Now().Add(-d)
	return &t
}

// A long workflow is alive as long as its current step is within what the
// worker allows one step: a second step loading for 10 hours is not stuck.
func TestWorkflowSweep_LongRunningStepIsNotStuck(t *testing.T) {
	fx := newWorkflowFixture()
	w := fx.create(t, "nightly", pipeStep(pipeAcme), pipeStep(pipe2), trStep(trAcme))
	ctx := context.Background()
	if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{
		ID: runA, WorkflowID: w.ID, Status: "running", StartedAt: ago(12 * time.Hour),
		StepRuns: []workspace.WorkflowStepRun{
			timedStep(0, "pipeline", pipeAcme, "success", ago(12*time.Hour), ago(10*time.Hour)),
			timedStep(1, "pipeline", pipe2, "running", ago(10*time.Hour), nil),
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := fx.svc.SweepStuckRuns(ctx, "acme", workflowStuckPolicy()); err != nil {
		t.Fatal(err)
	}
	if got := fx.store.runs[runA].Status; got != "running" {
		t.Fatalf("a workflow whose step is still within the worker's limit was swept: %s", got)
	}
	if len(fx.notes.notes) != 0 {
		t.Errorf("notifications = %d, want none", len(fx.notes.notes))
	}
}

// Between steps the worker moves straight on and reports the next one as
// running; a run with no running step and no transition for an hour is dead.
func TestWorkflowSweep_IdleRunIsStuck(t *testing.T) {
	fx := newWorkflowFixture()
	w := fx.create(t, "nightly", pipeStep(pipeAcme), pipeStep(pipe2), trStep(trAcme))
	ctx := context.Background()
	if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{
		ID: runA, WorkflowID: w.ID, Status: "running", StartedAt: ago(90 * time.Minute),
		StepRuns: []workspace.WorkflowStepRun{
			timedStep(0, "pipeline", pipeAcme, "success", ago(90*time.Minute), ago(time.Hour)),
		},
	}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := fx.svc.SweepStuckRuns(ctx, "acme", workflowStuckPolicy()); err != nil {
			t.Fatal(err)
		}
	}
	got := fx.store.runs[runA]
	if got.Status != "failed" || !strings.Contains(got.ErrorMessage, "no report from the worker") {
		t.Fatalf("idle run = %+v", got)
	}
	want := []string{"success", "skipped", "skipped"}
	for i, sr := range got.StepRuns {
		if sr.Status != want[i] {
			t.Errorf("step %d status = %q, want %q", i, sr.Status, want[i])
		}
	}
	if len(fx.notes.notes) != 1 {
		t.Errorf("notifications = %d, want exactly 1", len(fx.notes.notes))
	}
}

// workflowStuckPolicy is the policy with the default worker's limits: the
// step timeout the pipeline sweep derives, and the default idle grace.
func workflowStuckPolicy() workspace.WorkflowStuckPolicy {
	return workspace.WorkflowStuckPolicy{StepTimeout: workspace.DefaultStuckRunTimeout, IdleGrace: workspace.DefaultWorkflowIdleGrace + 5*time.Minute}
}

// A worker with no time limit leaves no age that proves a step dead: with
// StepTimeout 0 a running step is never swept, while the idle rule stays.
func TestWorkflowSweep_UnboundedWorkerNeverSweepsARunningStep(t *testing.T) {
	fx := newWorkflowFixture()
	w := fx.create(t, "nightly", pipeStep(pipeAcme), trStep(trAcme))
	ctx := context.Background()
	if err := fx.svc.ReportWorkflowRun(ctx, "acme", &workspace.WorkflowRun{
		ID: runA, WorkflowID: w.ID, Status: "running", StartedAt: ago(100 * time.Hour),
		StepRuns: []workspace.WorkflowStepRun{timedStep(0, "pipeline", pipeAcme, "running", ago(100*time.Hour), nil)},
	}); err != nil {
		t.Fatal(err)
	}
	if n, err := fx.svc.SweepStuckRuns(ctx, "acme", workspace.WorkflowStuckPolicy{}); err != nil || n != 0 {
		t.Fatalf("swept %d (%v), want none", n, err)
	}
}

// namedRefs is fakeRefs that also finds acme's targets by name.
type namedRefs struct {
	*fakeRefs
	pipelines, transformations map[string]string // name → id
}

func (n namedRefs) GetPipelineByName(_ context.Context, slug, name string) (*workspace.Pipeline, error) {
	id, ok := n.pipelines[name]
	if !ok || slug != "acme" {
		return nil, workspace.ErrPipelineNotFound
	}
	return &workspace.Pipeline{ID: workspace.PipelineID(id), CustomerSlug: slug, Name: name}, nil
}

func (n namedRefs) GetTransformationByName(_ context.Context, slug, name string) (*workspace.Transformation, error) {
	id, ok := n.transformations[name]
	if !ok || slug != "acme" {
		return nil, workspace.ErrTransformationNotFound
	}
	return &workspace.Transformation{ID: workspace.TransformationID(id), CustomerSlug: slug, Name: name}, nil
}

// A step may name its target by slug, as a file does; given with the id, both
// must name the same one.
func TestWorkflow_StepsByRefSlug(t *testing.T) {
	fx := newWorkflowFixture()
	refs := namedRefs{
		fakeRefs:        fx.svc.Pipelines.(*fakeRefs),
		pipelines:       map[string]string{"orders": pipeAcme, "other": pipe2},
		transformations: map[string]string{"marts": trAcme},
	}
	fx.svc.Pipelines, fx.svc.Transformations = refs, refs

	byName := func(kind workspace.WorkflowStepKind, id, name string) workspace.WorkflowStep {
		s := workspace.NewWorkflowStep(kind, id)
		s.RefName = name
		return s
	}
	w := fx.create(t, "nightly",
		byName(workspace.StepKindPipeline, "", "orders"),
		byName(workspace.StepKindTransformation, trAcme, "marts"))
	if w.Steps[0].RefID() != pipeAcme || w.Steps[1].RefID() != trAcme {
		t.Fatalf("steps = %+v", w.Steps)
	}

	var invalid *workspace.ErrInvalidWorkflow
	for name, step := range map[string]workspace.WorkflowStep{
		"unknown slug":       byName(workspace.StepKindPipeline, "", "nope"),
		"slug and id differ": byName(workspace.StepKindPipeline, pipeAcme, "other"),
	} {
		_, err := fx.svc.CreateWorkflow(context.Background(), "user-acme", &workspace.Workflow{DisplayName: name, Steps: []workspace.WorkflowStep{step}})
		if !errors.As(err, &invalid) || invalid.Field != "steps[0].ref_slug" {
			t.Errorf("%s: err = %v, want a steps[0].ref_slug error", name, err)
		}
	}
}

// An agent's workflow calls (workspace/agentcall.go): created disabled or
// refused, never enabled by it, never run while disabled. A person's calls
// are unchanged.
func TestWorkflowService_AgentStartsNoDataFlow(t *testing.T) {
	fx := newWorkflowFixture()
	agent := workspace.ContextWithAgentCall(context.Background())
	var refused *workspace.ErrAgentMayNotStart

	_, err := fx.svc.CreateWorkflow(agent, "user-acme", &workspace.Workflow{DisplayName: "on", Enabled: true, Steps: []workspace.WorkflowStep{pipeStep(pipeAcme)}})
	if !errors.As(err, &refused) {
		t.Fatalf("agent creates enabled: err = %v", err)
	}
	w, err := fx.svc.CreateWorkflow(agent, "user-acme", &workspace.Workflow{DisplayName: "off", Steps: []workspace.WorkflowStep{pipeStep(pipeAcme)}})
	if err != nil || w.Enabled {
		t.Fatalf("agent creates disabled: %+v, %v", w, err)
	}
	if _, err := fx.svc.SetWorkflowEnabled(agent, "user-acme", w.ID, true, workspace.Precondition{}); !errors.As(err, &refused) {
		t.Errorf("agent enables: err = %v", err)
	}
	upd := *w
	upd.Enabled = true
	upd.Schedule = "0 2 * * *"
	if _, err := fx.svc.UpdateWorkflow(agent, "user-acme", &upd); !errors.As(err, &refused) {
		t.Errorf("agent enables by update: err = %v", err)
	}
	if _, err := fx.svc.TriggerWorkflow(agent, "user-acme", w.ID); !errors.As(err, &refused) {
		t.Errorf("agent runs disabled: err = %v", err)
	}
	if got, _ := fx.store.GetWorkflow(context.Background(), w.ID); got.Enabled {
		t.Fatal("refused calls enabled the workflow")
	}

	// A person enables it; the agent may then run it and stop it.
	if _, err := fx.svc.SetWorkflowEnabled(context.Background(), "user-acme", w.ID, true, workspace.Precondition{}); err != nil {
		t.Fatalf("person enables: %v", err)
	}
	if _, err := fx.svc.TriggerWorkflow(agent, "user-acme", w.ID); err != nil {
		t.Errorf("agent runs enabled: %v", err)
	}
	if _, err := fx.svc.SetWorkflowEnabled(agent, "user-acme", w.ID, false, workspace.Precondition{}); err != nil {
		t.Errorf("agent disables: %v", err)
	}
	// A person may still run a disabled workflow once.
	if _, err := fx.svc.TriggerWorkflow(context.Background(), "user-acme", w.ID); err != nil {
		t.Errorf("person runs disabled: %v", err)
	}
}

// A display name with whitespace at either end, or only whitespace, is
// refused on display_name; a stored one from before the rule still reads and
// may be switched on and off, and the next save must fix it.
func TestWorkflowService_DisplayNameWhitespace(t *testing.T) {
	fx := newWorkflowFixture()
	ctx := context.Background()
	for _, name := range []string{" nightly", "nightly ", "   ", "nightly\t"} {
		_, err := fx.svc.CreateWorkflow(ctx, "user-acme", &workspace.Workflow{DisplayName: name, Enabled: true, Steps: []workspace.WorkflowStep{pipeStep(pipeAcme)}})
		if f := invalidField(t, err); f != "display_name" {
			t.Errorf("create %q: field %q, want display_name", name, f)
		}
	}

	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	fx.store.workflows[w.ID].DisplayName = "Nightly " // saved before the rule
	if got, _, err := fx.svc.GetWorkflow(ctx, "user-acme", w.ID); err != nil || got.DisplayName != "Nightly " {
		t.Fatalf("read of a padded stored name = %+v, %v; want it as stored", got, err)
	}
	if _, err := fx.svc.SetWorkflowEnabled(ctx, "user-acme", w.ID, false, workspace.Precondition{}); err != nil {
		t.Fatalf("SetWorkflowEnabled on a padded stored name: %v", err)
	}
	// An update that sends no display name keeps the stored one, which it
	// must fix first.
	_, err := fx.svc.UpdateWorkflow(ctx, "user-acme", &workspace.Workflow{ID: w.ID, Steps: []workspace.WorkflowStep{pipeStep(pipeAcme)}})
	if f := invalidField(t, err); f != "display_name" {
		t.Errorf("update keeping the padded name: field %q, want display_name", f)
	}
	got, err := fx.svc.UpdateWorkflow(ctx, "user-acme", &workspace.Workflow{ID: w.ID, DisplayName: "Nightly", Steps: []workspace.WorkflowStep{pipeStep(pipeAcme)}})
	if err != nil || got.DisplayName != "Nightly" {
		t.Fatalf("update fixing the name = %+v, %v", got, err)
	}
}
