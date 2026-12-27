package workspace_test

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// --- Fakes ---

// ImportWorkflow gives the in-memory store the hydration write path: the
// caller's id is kept.
func (f *fakeWorkflowStore) ImportWorkflow(_ context.Context, w *workspace.Workflow) error {
	if f.nameTaken(w) {
		return workspace.ErrWorkflowAlreadyExists
	}
	if _, ok := f.workflows[w.ID]; ok {
		return workspace.ErrWorkflowAlreadyExists
	}
	cp := *w
	cp.Steps = append([]workspace.WorkflowStep(nil), w.Steps...)
	f.workflows[w.ID] = &cp
	return nil
}

// fakeWorkflowTargets serves the workspace's pipelines and transformations,
// both by id (the validator) and as lists (file slugs).
type fakeWorkflowTargets struct {
	pipelines       []workspace.Pipeline
	transformations []workspace.Transformation
}

func (f *fakeWorkflowTargets) GetPipeline(_ context.Context, id workspace.PipelineID) (*workspace.Pipeline, error) {
	for i := range f.pipelines {
		if f.pipelines[i].ID == id {
			p := f.pipelines[i]
			return &p, nil
		}
	}
	return nil, workspace.ErrPipelineNotFound
}

func (f *fakeWorkflowTargets) ListPipelinesByCustomer(_ context.Context, slug string) ([]workspace.Pipeline, error) {
	var out []workspace.Pipeline
	for _, p := range f.pipelines {
		if p.CustomerSlug == slug {
			out = append(out, p)
		}
	}
	return out, nil
}

func (f *fakeWorkflowTargets) GetTransformation(_ context.Context, id workspace.TransformationID) (*workspace.Transformation, error) {
	for i := range f.transformations {
		if f.transformations[i].ID == id {
			t := f.transformations[i]
			return &t, nil
		}
	}
	return nil, workspace.ErrTransformationNotFound
}

func (f *fakeWorkflowTargets) ListTransformationsByCustomer(_ context.Context, slug string) ([]workspace.Transformation, error) {
	var out []workspace.Transformation
	for _, t := range f.transformations {
		if t.CustomerSlug == slug {
			out = append(out, t)
		}
	}
	return out, nil
}

// fakeWorkflowRenderStore is the in-memory WorkflowDefinitionRenderStore. It
// drops rows of deleted workflows on read, like the FK cascade + join.
type fakeWorkflowRenderStore struct {
	rows  map[workspace.WorkflowID]workspace.WorkflowDefinitionRender
	store *fakeWorkflowStore
	// failHold, when set, fails MarkWorkflowDefinitionDeletionHeld.
	failHold error
}

func (f *fakeWorkflowRenderStore) UpsertWorkflowDefinitionRender(_ context.Context, r *workspace.WorkflowDefinitionRender) error {
	row := *r
	row.PendingDisplayName = f.rows[r.WorkflowID].PendingDisplayName // a render keeps it, as the upsert does
	f.rows[r.WorkflowID] = row
	return nil
}

func (f *fakeWorkflowRenderStore) SetWorkflowPendingDisplayName(_ context.Context, id workspace.WorkflowID, display string) error {
	row, ok := f.rows[id]
	if !ok {
		return nil
	}
	row.PendingDisplayName = display
	f.rows[id] = row
	return nil
}

func (f *fakeWorkflowRenderStore) GetWorkflowDefinitionRenders(context.Context, string) (map[workspace.WorkflowID]workspace.WorkflowDefinitionRender, error) {
	out := make(map[workspace.WorkflowID]workspace.WorkflowDefinitionRender, len(f.rows))
	for id, r := range f.rows {
		if _, live := f.store.workflows[id]; live {
			out[id] = r
		}
	}
	return out, nil
}

func (f *fakeWorkflowRenderStore) MarkWorkflowDefinitionDeletionHeld(_ context.Context, id workspace.WorkflowID, held bool) error {
	if f.failHold != nil {
		return f.failHold
	}
	row, ok := f.rows[id]
	if !ok {
		return nil // UPDATE … WHERE workflow_id: no row, nothing to mark
	}
	row.DeletionHeld = held
	f.rows[id] = row
	return nil
}

func (f *fakeWorkflowRenderStore) MarkWorkflowDefinitionRefused(_ context.Context, id workspace.WorkflowID, sha string) error {
	row := f.rows[id]
	row.WorkflowID, row.RefusedBlobSHA = id, sha
	f.rows[id] = row
	return nil
}

// workflowMirrorFixture is a box: workflow service + mirror over one
// in-memory transformations repo, with the repo as the source of truth
// (Importer wired).
type workflowMirrorFixture struct {
	svc     *workspace.WorkflowService
	mirror  *workspace.WorkflowMirror
	store   *fakeWorkflowStore
	renders *fakeWorkflowRenderStore
	targets *fakeWorkflowTargets
	repo    *fakeMirrorRepo
	notes   *fakeNotifier
}

const (
	nightlyPath = "workflows/nightly.yaml"
)

func newWorkflowMirrorFixture(t *testing.T) *workflowMirrorFixture {
	t.Helper()
	store := newFakeWorkflowStore()
	targets := &fakeWorkflowTargets{
		pipelines: []workspace.Pipeline{
			{ID: pipeAcme, CustomerSlug: "acme", Name: "orders", DisplayName: "Orders"},
			{ID: pipe2, CustomerSlug: "acme", Name: "customers", DisplayName: "Customers"},
			{ID: pipeEvil, CustomerSlug: "evil", Name: "evil", DisplayName: "Evil"},
		},
		transformations: []workspace.Transformation{{ID: trAcme, CustomerSlug: "acme", Name: "nightly-marts", DisplayName: "Nightly Marts"}},
	}
	renders := &fakeWorkflowRenderStore{rows: map[workspace.WorkflowID]workspace.WorkflowDefinitionRender{}, store: store}
	repo := newFakeMirrorRepo(map[string]string{"dbt_project.yml": "name: acme\n"})
	notes := &fakeNotifier{}
	workspaces := &mockCustomerReader{
		getBySlugFn: func(context.Context, string) (*workspace.Workspace, error) { return boxCustomer(), nil },
		getByUserIDFn: func(_ context.Context, id core.UserID) (*workspace.Workspace, error) {
			slug, _ := strings.CutPrefix(string(id), "user-")
			return &workspace.Workspace{Slug: slug}, nil
		},
	}
	mirror := &workspace.WorkflowMirror{
		Workspaces:        workspaces,
		Credentials:       &fakeCredStore{cred: &workspace.BoxGitCredential{Username: "fairtier-admin", Token: "tok"}},
		Workflows:         store,
		Pipelines:         targets,
		Transformations:   targets,
		DefinitionRenders: renders,
		Notifications:     notes,
		Importer:          store,
		NewClient:         func(string, string, string) workspace.RepoFileClient { return repo },
	}
	svc := &workspace.WorkflowService{
		Workspaces:      workspaces,
		Workflows:       store,
		Pipelines:       targets,
		Transformations: targets,
		Mirror:          mirror,
	}
	return &workflowMirrorFixture{svc: svc, mirror: mirror, store: store, renders: renders, targets: targets, repo: repo, notes: notes}
}

func (fx *workflowMirrorFixture) create(t *testing.T, name, schedule string, steps ...workspace.WorkflowStep) *workspace.Workflow {
	t.Helper()
	w, err := fx.svc.CreateWorkflow(context.Background(), "user-acme", &workspace.Workflow{DisplayName: name, Schedule: schedule, Enabled: true, Steps: steps})
	if err != nil {
		t.Fatalf("CreateWorkflow: %v", err)
	}
	return w
}

func (fx *workflowMirrorFixture) adopt(t *testing.T) {
	t.Helper()
	if err := fx.mirror.AdoptCustomer(context.Background(), "acme"); err != nil {
		t.Fatalf("AdoptCustomer: %v", err)
	}
}

func (fx *workflowMirrorFixture) sync(t *testing.T) {
	t.Helper()
	if err := fx.mirror.SyncCustomer(context.Background(), "acme", nil); err != nil {
		t.Fatalf("SyncCustomer: %v", err)
	}
}

// stored returns the only workflow in the store.
func (fx *workflowMirrorFixture) stored(t *testing.T) *workspace.Workflow {
	t.Helper()
	if len(fx.store.workflows) != 1 {
		t.Fatalf("store holds %d workflows, want 1", len(fx.store.workflows))
	}
	for _, w := range fx.store.workflows {
		return w
	}
	return nil
}

func titles(notes []workspace.Notification) []string {
	out := make([]string, 0, len(notes))
	for _, n := range notes {
		out = append(out, n.Title)
	}
	return out
}

func workflowFiles(repo *fakeMirrorRepo) []string {
	var out []string
	for p := range repo.files {
		if strings.HasPrefix(p, "workflows/") {
			out = append(out, p)
		}
	}
	slices.Sort(out)
	return out
}

// --- Tests ---

func TestWorkflowMirror_RoundTrip(t *testing.T) {
	fx := newWorkflowMirrorFixture(t)
	w := fx.create(t, "Nightly", "0 2 * * *", pipeStep(pipeAcme), pipeStep(pipe2), trStep(trAcme))

	content, ok := fx.repo.files[nightlyPath]
	if !ok {
		t.Fatalf("no %s; files: %v", nightlyPath, workflowFiles(fx.repo))
	}
	// Release B: no id:, the display name as display_name:, steps by name.
	want := renderedHeader + "# yaml-language-server: $schema=../.fairtier/schemas/workflow.schema.json\n" + `display_name: Nightly
schedule: 0 2 * * *
enabled: true
steps:
    - pipeline: orders
    - pipeline: customers
    - transformation: nightly-marts
`
	if content != want {
		t.Errorf("rendered file:\n%s\nwant:\n%s", content, want)
	}
	if row := fx.renders.rows[w.ID]; row.Path != nightlyPath || row.BlobSHA != fx.repo.shas[nightlyPath] {
		t.Errorf("render row = %+v", row)
	}
	if _, ok := fx.repo.files["dbt_project.yml"]; !ok {
		t.Error("the dbt project must never be touched")
	}

	// Loop safety: the mirror's own write is not a foreign commit.
	before := *fx.stored(t)
	fx.adopt(t)
	if got := fx.stored(t); got.UpdatedAt != before.UpdatedAt || len(fx.notes.notes) != 0 {
		t.Errorf("adopting our own write changed something: %+v, notes %v", got, titles(fx.notes.notes))
	}
	puts := fx.repo.puts
	fx.sync(t)
	if fx.repo.puts != puts || fx.repo.deletes != 0 {
		t.Error("an unchanged converge must not commit")
	}

	// Disable via the service: the file follows.
	if _, err := fx.svc.SetWorkflowEnabled(context.Background(), "user-acme", w.ID, false, workspace.Precondition{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(fx.repo.files[nightlyPath], "enabled: false") {
		t.Errorf("disable not mirrored:\n%s", fx.repo.files[nightlyPath])
	}
}

func TestWorkflowMirror_AdoptsHandEdit(t *testing.T) {
	fx := newWorkflowMirrorFixture(t)
	w := fx.create(t, "Nightly", "0 2 * * *", pipeStep(pipeAcme), trStep(trAcme))

	// What a person (or an agent) writes: no header, no id, reordered steps,
	// one added, a new schedule, disabled.
	fx.repo.tamper(nightlyPath, `display_name: Nightly
description: orders first, then the marts
schedule: 30 3 * * 1-5
enabled: false
steps:
  - pipeline: customers
  - pipeline: orders
  - transformation: nightly-marts
`)
	fx.adopt(t)

	got := fx.stored(t)
	if got.ID != w.ID || got.Schedule != "30 3 * * 1-5" || got.Enabled || got.Description != "orders first, then the marts" {
		t.Errorf("not adopted: %+v", got)
	}
	var refs []string
	for _, s := range got.Steps {
		refs = append(refs, s.RefID())
	}
	if want := []string{pipe2, pipeAcme, trAcme}; !slices.Equal(refs, want) {
		t.Errorf("steps = %v, want %v", refs, want)
	}
	if fx.renders.rows[w.ID].BlobSHA != fx.repo.shas[nightlyPath] {
		t.Error("the adopted commit must become the row's blob sha")
	}
	if got := titles(fx.notes.notes); !slices.Equal(got, []string{"Workflow updated from your repo"}) {
		t.Errorf("notifications = %v", got)
	}

	// A second pass sees nothing new; the next converge normalises the file
	// to the rendered form without calling it drift.
	fx.notes.notes = nil
	fx.adopt(t)
	fx.sync(t)
	if len(fx.notes.notes) != 0 {
		t.Errorf("no notification expected, got %v", titles(fx.notes.notes))
	}
	if c := fx.repo.files[nightlyPath]; !strings.HasPrefix(c, renderedHeader) || strings.Contains(c, "id:") || !strings.Contains(c, "display_name: Nightly\n") {
		t.Errorf("converge should re-render the adopted file:\n%s", c)
	}
}

func TestWorkflowMirror_RefusesInvalidEdits(t *testing.T) {
	cases := []struct {
		name, content, reason string
	}{
		{"unresolvable pipeline", "display_name: Nightly\nsteps:\n  - pipeline: no-such-thing\n", `pipeline "no-such-thing", which does not exist`},
		{"another tenant's pipeline by id", "display_name: Nightly\nsteps:\n  - pipeline: " + pipeEvil + "\n", "which does not exist"},
		{"misspelt key", "display_name: Nightly\nsteps:\n  - pipline: orders\n", "field pipline not found"},
		{"duplicate target", "display_name: Nightly\nsteps:\n  - pipeline: orders\n  - pipeline: orders\n", "step 2: this pipeline is already step 1"},
		{"cron macro", "display_name: Nightly\nschedule: '@daily'\nsteps:\n  - pipeline: orders\n", `use "0 0 * * *" instead`},
		{"no steps", "display_name: Nightly\nsteps: []\n", "at least one step"},
		{"both kinds in a step", "display_name: Nightly\nsteps:\n  - pipeline: orders\n    transformation: nightly-marts\n", "names both"},
		{"not yaml", ": [", "not valid YAML"},
		{"an id: line (step 8)", "id: " + missing + "\ndisplay_name: Nightly\nsteps:\n  - pipeline: orders\n", "has an id: line"},
		{"a name: line (step 8)", "name: Nightly\nsteps:\n  - pipeline: orders\n", "rename it to display_name:"},
		{"too many steps", "display_name: Nightly\nsteps:\n" + strings.Repeat("  - pipeline: orders\n", 21), "at most 20 steps"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := newWorkflowMirrorFixture(t)
			fx.create(t, "Nightly", "0 2 * * *", pipeStep(pipeAcme))
			fx.repo.tamper(nightlyPath, tc.content)

			for range 2 {
				fx.adopt(t)
			}
			got := fx.stored(t)
			if got.Schedule != "0 2 * * *" || len(got.Steps) != 1 {
				t.Errorf("refused edit must leave the row alone: %+v", got)
			}
			if len(fx.notes.notes) != 1 {
				t.Fatalf("want exactly one notification, got %v", titles(fx.notes.notes))
			}
			n := fx.notes.notes[0]
			if n.Title != "Workflow file edit could not be applied" || !strings.Contains(n.Body, tc.reason) {
				t.Errorf("notification = %q / %q, want reason containing %q", n.Title, n.Body, tc.reason)
			}
			if _, ok := fx.repo.files[nightlyPath]; !ok {
				t.Error("a refused file stays in the repo")
			}
		})
	}
}

func TestWorkflowMirror_RefusesNameTakenByAnother(t *testing.T) {
	fx := newWorkflowMirrorFixture(t)
	fx.create(t, "Nightly", "", pipeStep(pipeAcme))
	fx.create(t, "Hourly", "", pipeStep(pipe2))
	fx.repo.tamper(nightlyPath, "display_name: Hourly\nsteps:\n  - pipeline: orders\n")
	fx.adopt(t)
	if len(fx.notes.notes) != 1 || !strings.Contains(fx.notes.notes[0].Body, "another workflow already uses that display name") {
		t.Errorf("notifications = %+v", fx.notes.notes)
	}
}

func TestWorkflowMirror_AddedFileIsImported(t *testing.T) {
	fx := newWorkflowMirrorFixture(t)
	const path = "workflows/morning.yaml"
	fx.repo.files[path] = "display_name: Morning\nschedule: 0 6 * * *\nsteps:\n  - pipeline: orders\n  - transformation: nightly-marts\n"
	fx.repo.shas[path] = "agent1"

	fx.adopt(t)
	w := fx.stored(t)
	if w.Name != "morning" || w.DisplayName != "Morning" || !w.Enabled || len(w.Steps) != 2 || uuid.Validate(string(w.ID)) != nil {
		t.Fatalf("imported = %+v", w)
	}
	if row := fx.renders.rows[w.ID]; row.Path != path || row.BlobSHA != "agent1" {
		t.Errorf("render row = %+v", row)
	}
	if got := titles(fx.notes.notes); !slices.Equal(got, []string{"Workflow added from your repo"}) {
		t.Errorf("notifications = %v", got)
	}

	// Loop safety: nothing to adopt twice; the next converge renders the
	// file (no id:), and adopting that is a no-op.
	fx.notes.notes = nil
	fx.adopt(t)
	fx.sync(t)
	fx.adopt(t)
	if len(fx.store.workflows) != 1 || len(fx.notes.notes) != 0 {
		t.Errorf("workflows %d, notes %v", len(fx.store.workflows), titles(fx.notes.notes))
	}
	if c := fx.repo.files[path]; strings.Contains(c, "id:") || !strings.Contains(c, "display_name: Morning\n") {
		t.Errorf("converge should render the file without the minted id:\n%s", c)
	}
}

func TestWorkflowMirror_RefusedNewFileIsReportedOnceAndKept(t *testing.T) {
	fx := newWorkflowMirrorFixture(t)
	const path = "workflows/broken.yaml"
	fx.repo.files[path] = "display_name: Broken\nsteps:\n  - transformation: nope\n"
	fx.repo.shas[path] = "agent1"

	fx.adopt(t)
	fx.adopt(t)
	if len(fx.store.workflows) != 0 {
		t.Fatal("an unresolvable file must not create a workflow")
	}
	if len(fx.notes.notes) != 1 || !strings.Contains(fx.notes.notes[0].Body, `transformation "nope"`) {
		t.Errorf("want one refusal naming the bad key, got %+v", fx.notes.notes)
	}

	// A Console save elsewhere must not collect it: it is nobody's render.
	fx.create(t, "Nightly", "", pipeStep(pipeAcme))
	if _, ok := fx.repo.files[path]; !ok {
		t.Error("a refused hand-written file is the only copy and must survive a converge")
	}
}

func TestWorkflowMirror_NewFilesNeedTheImporter(t *testing.T) {
	fx := newWorkflowMirrorFixture(t)
	fx.mirror.Importer = nil
	fx.repo.files["workflows/morning.yaml"] = "display_name: Morning\nsteps:\n  - pipeline: orders\n"
	fx.repo.shas["workflows/morning.yaml"] = "agent1"
	fx.adopt(t)
	if len(fx.store.workflows) != 0 || len(fx.notes.notes) != 0 {
		t.Errorf("without an importer a new file is not adopted: %d workflows, %v", len(fx.store.workflows), titles(fx.notes.notes))
	}
}

func TestWorkflowMirror_Deletion(t *testing.T) {
	t.Run("file removed from git deletes the workflow", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		delete(fx.repo.files, nightlyPath)
		delete(fx.repo.shas, nightlyPath)

		fx.adopt(t)
		if len(fx.store.workflows) != 0 {
			t.Fatal("workflow should be deleted")
		}
		if got := titles(fx.notes.notes); !slices.Equal(got, []string{"Workflow deleted from your repo"}) {
			t.Errorf("notifications = %v", got)
		}
	})

	t.Run("not without the importer", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		fx.mirror.Importer = nil
		fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		delete(fx.repo.files, nightlyPath)
		fx.adopt(t)
		if len(fx.store.workflows) != 1 {
			t.Fatal("central-style mirror must not delete")
		}
	})

	t.Run("not on an empty repo listing", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		fx.repo.files, fx.repo.shas = map[string]string{}, map[string]string{}
		fx.adopt(t)
		if len(fx.store.workflows) != 1 {
			t.Fatal("an empty repo is a reset, not a deletion")
		}
	})

	t.Run("Console delete removes the file, hand-written or not", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		const path = "workflows/morning.yaml"
		fx.repo.files[path] = "display_name: Morning\nsteps:\n  - pipeline: orders\n"
		fx.repo.shas[path] = "agent1"
		fx.adopt(t) // imported, file still has no header or id
		w := fx.stored(t)

		if err := fx.svc.DeleteWorkflow(context.Background(), "user-acme", w.ID, workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
		if _, ok := fx.repo.files[path]; ok {
			t.Fatal("the deleted workflow's file must go, or the next pass re-imports it")
		}
		fx.adopt(t)
		if len(fx.store.workflows) != 0 {
			t.Error("deleted workflow came back")
		}
	})
}

// removeFile simulates a commit that deletes one workflow file.
func (fx *workflowMirrorFixture) removeFile(path string) {
	delete(fx.repo.files, path)
	delete(fx.repo.shas, path)
}

// removedFile is a workflow file taken out of the repo, to put back later.
type removedFile struct{ path, content, sha string }

// removeFileKeep removes a file and returns it for restoreFile.
func (fx *workflowMirrorFixture) removeFileKeep(path string) removedFile {
	f := removedFile{path, fx.repo.files[path], fx.repo.shas[path]}
	fx.removeFile(path)
	return f
}

// restoreFile simulates a commit restoring a file from git history: same
// content, so the same blob sha.
func (fx *workflowMirrorFixture) restoreFile(f removedFile) {
	fx.repo.files[f.path] = f.content
	fx.repo.shas[f.path] = f.sha
}

// heldPath reports whether the render row for path holds its deletion.
func (fx *workflowMirrorFixture) heldPath(path string) bool {
	for _, r := range fx.renders.rows {
		if r.Path == path {
			return r.DeletionHeld
		}
	}
	return false
}

// restart replaces the mirror with a fresh one over the same stores and
// repo: what a pod restart keeps (the database) and loses (memory).
func (fx *workflowMirrorFixture) restart() {
	old := fx.mirror
	fx.mirror = &workspace.WorkflowMirror{
		Workspaces:        old.Workspaces,
		Credentials:       old.Credentials,
		Workflows:         old.Workflows,
		Pipelines:         old.Pipelines,
		Transformations:   old.Transformations,
		DefinitionRenders: old.DefinitionRenders,
		Notifications:     old.Notifications,
		Importer:          old.Importer,
		NewClient:         old.NewClient,
		Logger:            old.Logger,
	}
	fx.svc.Mirror = fx.mirror
}

func TestWorkflowMirror_MassDeletionGuard(t *testing.T) {
	const (
		morningPath = "workflows/morning.yaml"
		eveningPath = "workflows/evening.yaml"
	)

	t.Run("two files gone in one sweep delete nothing and notify once", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		fx.create(t, "Morning", "", pipeStep(pipe2))
		fx.create(t, "Evening", "", trStep(trAcme))
		fx.removeFile(nightlyPath)
		fx.removeFile(morningPath)

		fx.adopt(t)
		fx.adopt(t) // the files are still gone: held again, not reported again
		if len(fx.store.workflows) != 3 {
			t.Fatalf("store holds %d workflows, want all 3 kept", len(fx.store.workflows))
		}
		if got := titles(fx.notes.notes); !slices.Equal(got, []string{"Workflow files removed: nothing deleted"}) {
			t.Fatalf("notifications = %v", got)
		}
		body := fx.notes.notes[0].Body
		for _, want := range []string{"2 workflow files", morningPath, nightlyPath} {
			if !strings.Contains(body, want) {
				t.Errorf("body %q does not mention %q", body, want)
			}
		}

		// A different set of missing files is a new event and is reported.
		fx.removeFile(eveningPath)
		fx.adopt(t)
		if len(fx.store.workflows) != 3 || len(fx.notes.notes) != 2 {
			t.Errorf("after a third removal: %d workflows, notifications %v", len(fx.store.workflows), titles(fx.notes.notes))
		}

		// Any Console save converges the repo and writes the files back,
		// which releases the holds.
		fx.sync(t)
		if got := workflowFiles(fx.repo); !slices.Equal(got, []string{eveningPath, morningPath, nightlyPath}) {
			t.Errorf("files after a converge = %v", got)
		}
		for _, p := range []string{eveningPath, morningPath, nightlyPath} {
			if fx.heldPath(p) {
				t.Errorf("%s still held after a converge", p)
			}
		}
	})

	t.Run("a held set does not decay while it is repaired", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		morning := fx.create(t, "Morning", "", pipeStep(pipe2))
		fx.create(t, "Evening", "", trStep(trAcme))
		nightly := fx.removeFileKeep(nightlyPath)
		fx.removeFile(morningPath)
		fx.adopt(t) // both held

		// The customer restores one file; the other is still missing. It
		// stays held: this sweep, after a restart, and the one after.
		fx.restoreFile(nightly)
		fx.adopt(t)
		fx.restart()
		fx.adopt(t)
		fx.adopt(t)
		if len(fx.store.workflows) != 3 {
			t.Fatalf("store holds %d workflows, want all 3 kept", len(fx.store.workflows))
		}
		if got := titles(fx.notes.notes); !slices.Equal(got, []string{"Workflow files removed: nothing deleted"}) {
			t.Errorf("notifications = %v", got)
		}
		for path, wantHeld := range map[string]bool{nightlyPath: false, morningPath: true} {
			if got := fx.heldPath(path); got != wantHeld {
				t.Errorf("%s held = %v, want %v", path, got, wantHeld)
			}
		}

		// A removal next to a held file is held too, not deleted.
		fx.removeFile(eveningPath)
		fx.adopt(t)
		if len(fx.store.workflows) != 3 || !fx.heldPath(eveningPath) {
			t.Fatalf("a removal next to a held file: %d workflows, evening held %v", len(fx.store.workflows), fx.heldPath(eveningPath))
		}

		// The restored file is an ordinary file again: removing it alone,
		// once nothing else is missing, deletes its workflow. Deleting the
		// held workflows in the Console is the way to let them go.
		if err := fx.svc.DeleteWorkflow(context.Background(), "user-acme", morning.ID, workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
		for _, w := range fx.store.workflows {
			if w.DisplayName == "Evening" {
				if err := fx.svc.DeleteWorkflow(context.Background(), "user-acme", w.ID, workspace.Precondition{}); err != nil {
					t.Fatal(err)
				}
			}
		}
		fx.removeFile(nightlyPath)
		fx.adopt(t)
		if len(fx.store.workflows) != 0 {
			t.Errorf("store holds %d workflows, want none", len(fx.store.workflows))
		}
		if got := titles(fx.notes.notes); got[len(got)-1] != "Workflow deleted from your repo" {
			t.Errorf("notifications = %v", got)
		}
	})

	t.Run("a held workflow is deleted only in the Console", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		morning := fx.create(t, "Morning", "", pipeStep(pipe2))
		fx.create(t, "Evening", "", trStep(trAcme))
		nightly := fx.removeFileKeep(nightlyPath)
		fx.removeFile(morningPath)
		fx.adopt(t)
		fx.restoreFile(nightly)
		for range 3 {
			fx.adopt(t)
		}
		if _, kept := fx.store.workflows[morning.ID]; !kept {
			t.Fatal("the held workflow was deleted by the adopt pass")
		}
		if err := fx.svc.DeleteWorkflow(context.Background(), "user-acme", morning.ID, workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
		fx.adopt(t)
		if _, kept := fx.store.workflows[morning.ID]; kept || len(fx.store.workflows) != 2 {
			t.Errorf("after the Console delete: %d workflows, morning kept %v", len(fx.store.workflows), kept)
		}
	})

	t.Run("the same mass deletion is reported again once it was resolved", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		fx.create(t, "Morning", "", pipeStep(pipe2))
		fx.create(t, "Evening", "", trStep(trAcme))
		nightly := fx.removeFileKeep(nightlyPath)
		morning := fx.removeFileKeep(morningPath)
		fx.adopt(t)
		fx.restoreFile(nightly)
		fx.restoreFile(morning)
		fx.adopt(t) // nothing held any more
		if fx.heldPath(nightlyPath) || fx.heldPath(morningPath) {
			t.Fatal("restored files are still held")
		}

		fx.removeFile(nightlyPath)
		fx.removeFile(morningPath)
		fx.adopt(t)
		want := []string{"Workflow files removed: nothing deleted", "Workflow files removed: nothing deleted"}
		if got := titles(fx.notes.notes); !slices.Equal(got, want) {
			t.Errorf("notifications = %v, want %v", got, want)
		}
		if len(fx.store.workflows) != 3 {
			t.Errorf("store holds %d workflows, want all 3 kept", len(fx.store.workflows))
		}
	})

	t.Run("a hold that cannot be stored deletes nothing", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		fx.create(t, "Morning", "", pipeStep(pipe2))
		fx.removeFile(nightlyPath)
		fx.removeFile(morningPath)
		fx.renders.failHold = errors.New("db down")
		if err := fx.mirror.AdoptCustomer(context.Background(), "acme"); err == nil {
			t.Fatal("AdoptCustomer succeeded although the hold was not stored")
		}
		if len(fx.store.workflows) != 2 || len(fx.notes.notes) != 0 {
			t.Errorf("%d workflows, notifications %v", len(fx.store.workflows), titles(fx.notes.notes))
		}
	})

	t.Run("exactly one file gone still deletes its workflow", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		fx.create(t, "Morning", "", pipeStep(pipe2))
		fx.removeFile(nightlyPath)

		fx.adopt(t)
		if w := fx.stored(t); w.DisplayName != "Morning" {
			t.Fatalf("kept %q, want Morning", w.DisplayName)
		}
		if got := titles(fx.notes.notes); !slices.Equal(got, []string{"Workflow deleted from your repo"}) {
			t.Errorf("notifications = %v", got)
		}
	})

	t.Run("a moved file's old path counts as gone", func(t *testing.T) {
		// Release B: a move is a create and a delete, so two files moved in
		// one commit are two files missing.
		fx := newWorkflowMirrorFixture(t)
		fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		fx.create(t, "Morning", "", pipeStep(pipe2))
		fx.repo.files["workflows/night.yaml"] = fx.repo.files[nightlyPath]
		fx.repo.shas["workflows/night.yaml"] = "moved1"
		fx.repo.files["workflows/dawn.yaml"] = fx.repo.files[morningPath]
		fx.repo.shas["workflows/dawn.yaml"] = "moved2"
		fx.removeFile(nightlyPath)
		fx.removeFile(morningPath)

		fx.adopt(t)
		if len(fx.store.workflows) != 4 {
			t.Fatalf("store holds %d workflows, want the 2 new ones and the 2 held", len(fx.store.workflows))
		}
		if got := titles(fx.notes.notes); !slices.Contains(got, "Workflow files removed: nothing deleted") {
			t.Errorf("notifications = %v", got)
		}
	})

	t.Run("not on a central-style mirror", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		fx.mirror.Importer = nil
		fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		fx.create(t, "Morning", "", pipeStep(pipe2))
		fx.removeFile(nightlyPath)
		fx.removeFile(morningPath)

		fx.adopt(t)
		if len(fx.store.workflows) != 2 || len(fx.notes.notes) != 0 {
			t.Errorf("without the importer nothing is deleted or reported: %d workflows, %v", len(fx.store.workflows), titles(fx.notes.notes))
		}
	})
}

func TestWorkflowMirror_Rename(t *testing.T) {
	t.Run("Console rename changes the display name, not the file", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		w := fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		w.DisplayName = "Night Owl"
		if _, err := fx.svc.UpdateWorkflow(context.Background(), "user-acme", w); err != nil {
			t.Fatal(err)
		}
		if got := workflowFiles(fx.repo); !slices.Equal(got, []string{nightlyPath}) {
			t.Errorf("files = %v", got)
		}
		if !strings.Contains(fx.repo.files[nightlyPath], "name: Night Owl") {
			t.Errorf("file does not carry the new display name:\n%s", fx.repo.files[nightlyPath])
		}
		fx.adopt(t)
		if len(fx.store.workflows) != 1 || len(fx.notes.notes) != 0 {
			t.Errorf("rename must not read as delete+add: %d workflows, %v", len(fx.store.workflows), titles(fx.notes.notes))
		}
	})

	t.Run("git move is a create and a delete", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		w := fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		content := fx.repo.files[nightlyPath]
		fx.removeFile(nightlyPath)
		const moved = "workflows/night.yaml"
		fx.repo.files[moved] = content
		fx.repo.shas[moved] = "moved1"

		fx.adopt(t)
		got := fx.stored(t)
		if got.ID == w.ID || got.Name != "night" {
			t.Fatalf("the moved file must be a new workflow named by its path: %+v", got)
		}
		// The display name was still the deleted workflow's when the file was
		// imported; the same pass gives it out after the deletion.
		if got.DisplayName != "Nightly" {
			t.Errorf("display name = %q, want Nightly", got.DisplayName)
		}
		fx.adopt(t)
		fx.sync(t)
		want := []string{"Workflow added from your repo", "Workflow deleted from your repo"}
		if titles := titles(fx.notes.notes); !slices.Equal(titles, want) {
			t.Errorf("notifications = %v, want %v", titles, want)
		}
		if got := workflowFiles(fx.repo); !slices.Equal(got, []string{moved}) {
			t.Errorf("files = %v", got)
		}
	})

	t.Run("a release A file moved with its id is refused", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		w := fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		fx.removeFile(nightlyPath)
		const moved = "workflows/night.yaml"
		fx.repo.files[moved] = "id: " + string(w.ID) + "\ndisplay_name: Nightly\nsteps:\n  - pipeline: orders\n"
		fx.repo.shas[moved] = "moved1"
		fx.notes.notes = nil

		fx.adopt(t)
		for _, x := range fx.store.workflows {
			if x.Name == "night" {
				t.Fatalf("a file with an id: line must not be imported: %+v", x)
			}
		}
		if countNotes(fx.notes.notes, "has an id: line") != 1 {
			t.Errorf("notifications = %v", fx.notes.notes)
		}
	})

	t.Run("a copy whose display name is taken for good is reported once and shows its name", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		const copyPath = "workflows/copy.yaml"
		fx.repo.files[copyPath] = fx.repo.files[nightlyPath]
		fx.repo.shas[copyPath] = "copy1"
		fx.adopt(t)
		fx.adopt(t)
		fx.adopt(t)
		if len(fx.store.workflows) != 2 {
			t.Fatalf("store holds %d workflows, want 2", len(fx.store.workflows))
		}
		// The original's file is still there: the name is not on its way
		// free, so the wait ends at once, with one notification.
		want := []string{"Workflow added from your repo", "Workflow display name already taken"}
		if got := titles(fx.notes.notes); !slices.Equal(got, want) {
			t.Errorf("notifications = %v, want %v", got, want)
		}
		var orig, copied *workspace.Workflow
		for _, w := range fx.store.workflows {
			if w.Name == "nightly" {
				orig = w
			} else {
				copied = w
			}
		}
		if copied.DisplayName != "copy" {
			t.Fatalf("copy shows %q, want its name", copied.DisplayName)
		}
		for _, r := range fx.renders.rows {
			if r.PendingDisplayName != "" {
				t.Errorf("%s still waits for %q", r.Path, r.PendingDisplayName)
			}
		}
		// The next render says so in the copy's file.
		fx.sync(t)
		if got := fx.repo.files[copyPath]; !strings.Contains(got, "display_name: copy\n") {
			t.Errorf("copy's file after the wait ended:\n%s", got)
		}
		// Freed later, the display name is the copy's once its file asks
		// for it again.
		if err := fx.svc.DeleteWorkflow(context.Background(), "user-acme", orig.ID, workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
		fx.repo.tamper(copyPath, strings.Replace(fx.repo.files[copyPath], "display_name: copy", "display_name: Nightly", 1))
		fx.adopt(t)
		if copied = fx.store.workflows[copied.ID]; copied.DisplayName != "Nightly" {
			t.Errorf("copy shows %q once its file asks for the free Nightly, want Nightly", copied.DisplayName)
		}
	})

	t.Run("a render during a held move keeps the file's display name", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		fx.create(t, "Morning", "", pipeStep(pipe2))
		for from, to := range map[string]string{nightlyPath: "workflows/night.yaml", "workflows/morning.yaml": "workflows/morn.yaml"} {
			fx.repo.files[to] = fx.repo.files[from]
			fx.repo.shas[to] = "moved-" + to
			fx.removeFile(from)
		}
		fx.adopt(t)
		fx.sync(t)
		got := fx.repo.files["workflows/night.yaml"]
		if !strings.Contains(got, "display_name: Nightly\n") {
			t.Errorf("a render during the wait rewrote the display name:\n%s", got)
		}
		for _, w := range fx.store.workflows {
			if w.Name == "night" && w.DisplayName != "night" {
				t.Errorf("night shows %q while Nightly is held, want its name", w.DisplayName)
			}
		}
	})

	t.Run("a held move's display name survives a restart", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		a := fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		b := fx.create(t, "Morning", "", pipeStep(pipe2))
		// Both files move in one commit: the guard holds both deletions, so
		// the moved files wait for their display names.
		for from, to := range map[string]string{nightlyPath: "workflows/night.yaml", "workflows/morning.yaml": "workflows/morn.yaml"} {
			fx.repo.files[to] = fx.repo.files[from]
			fx.repo.shas[to] = "moved-" + to
			fx.removeFile(from)
		}
		fx.adopt(t)
		if !fx.heldPath(nightlyPath) {
			t.Fatal("the guard should hold the deletions")
		}
		fx.restart()
		for _, id := range []workspace.WorkflowID{a.ID, b.ID} {
			if err := fx.svc.DeleteWorkflow(context.Background(), "user-acme", id, workspace.Precondition{}); err != nil {
				t.Fatal(err)
			}
		}
		fx.adopt(t)
		got := map[string]string{}
		for _, w := range fx.store.workflows {
			got[w.Name] = w.DisplayName
		}
		if got["night"] != "Nightly" || got["morn"] != "Morning" {
			t.Errorf("after a restart and the holders' delete: %v, want night=Nightly morn=Morning", got)
		}
		for _, n := range fx.notes.notes {
			if n.Title == "Workflow display name already taken" {
				t.Errorf("a held move is not a taken name: %s", n.Body)
			}
		}
	})
}

func TestWorkflowMirror_TargetChangesRerenderWorkflowFiles(t *testing.T) {
	fx := newWorkflowMirrorFixture(t)
	w := fx.create(t, "Nightly", "", pipeStep(pipeAcme), pipeStep(pipe2))
	primary := &hardFailMirror{}
	then := &workspace.ThenSyncWorkflows{Primary: primary, Workflows: fx.mirror}

	// A pipeline's display rename leaves its key alone: the key is its name.
	fx.targets.pipelines[0].DisplayName = "Orders EU"
	if err := then.SyncCustomer(context.Background(), "acme", nil); err != nil {
		t.Fatal(err)
	}
	if c := fx.repo.files[nightlyPath]; !strings.Contains(c, "pipeline: orders\n") {
		t.Errorf("the target's key must stay its name:\n%s", c)
	}

	// Delete a target: the FK cascade drops the step, the file follows.
	fx.targets.pipelines = slices.DeleteFunc(fx.targets.pipelines, func(p workspace.Pipeline) bool { return p.ID == pipe2 })
	stored := fx.store.workflows[w.ID]
	stored.Steps = stored.Steps[:1]
	if err := then.SyncCustomer(context.Background(), "acme", nil); err != nil {
		t.Fatal(err)
	}
	if c := fx.repo.files[nightlyPath]; strings.Contains(c, "customers") {
		t.Errorf("cascaded step still in the file:\n%s", c)
	}
	if len(fx.notes.notes) != 0 {
		t.Errorf("mirror writes are not drift: %v", titles(fx.notes.notes))
	}

	// The primary's failure is the save's failure; the workflow converge is
	// skipped.
	primary.err = workspace.ErrBoxUnreachable
	if err := then.SyncCustomer(context.Background(), "acme", nil); !errors.Is(err, workspace.ErrBoxUnreachable) {
		t.Errorf("err = %v", err)
	}
}

func TestWorkflowMirror_SaveOverwritesDrift(t *testing.T) {
	fx := newWorkflowMirrorFixture(t)
	w := fx.create(t, "Nightly", "", pipeStep(pipeAcme))
	fx.repo.tamper(nightlyPath, "display_name: Nightly\nsteps:\n  - pipeline: customers\n")
	// A Console save before the adopt pass ran: the save wins, and says so.
	w.Schedule = "0 1 * * *"
	if _, err := fx.svc.UpdateWorkflow(context.Background(), "user-acme", w); err != nil {
		t.Fatal(err)
	}
	if c := fx.repo.files[nightlyPath]; strings.Contains(c, "customers") || !strings.Contains(c, "0 1 * * *") {
		t.Errorf("save must overwrite the out-of-band edit:\n%s", c)
	}
	if got := titles(fx.notes.notes); !slices.Equal(got, []string{"Workflow file changed outside the Console"}) {
		t.Errorf("notifications = %v", got)
	}
}

// failingWorkflowMirror fails every converge.
type failingWorkflowMirror struct{ err error }

func (m *failingWorkflowMirror) SyncCustomer(context.Context, string, *workspace.CommitAuthor) error {
	return m.err
}

func (m *failingWorkflowMirror) SyncCustomerAfterDelete(context.Context, string, *workspace.CommitAuthor, *workspace.Workflow) error {
	return m.err
}

func TestWorkflowService_GitPrimary(t *testing.T) {
	ctx := context.Background()
	setup := func(t *testing.T) (*workflowMirrorFixture, *workspace.Workflow) {
		t.Helper()
		fx := newWorkflowMirrorFixture(t)
		w := fx.create(t, "Nightly", "0 2 * * *", pipeStep(pipeAcme))
		fx.svc.Mirror = &failingWorkflowMirror{err: workspace.ErrBoxUnreachable}
		return fx, w
	}

	t.Run("create compensates", func(t *testing.T) {
		fx, _ := setup(t)
		_, err := fx.svc.CreateWorkflow(ctx, "user-acme", &workspace.Workflow{DisplayName: "Other", Steps: []workspace.WorkflowStep{pipeStep(pipe2)}})
		if !errors.Is(err, workspace.ErrBoxUnreachable) || len(fx.store.workflows) != 1 {
			t.Errorf("err = %v, workflows = %d", err, len(fx.store.workflows))
		}
	})

	t.Run("update restores the previous definition", func(t *testing.T) {
		fx, w := setup(t)
		w.Schedule = "0 5 * * *"
		if _, err := fx.svc.UpdateWorkflow(ctx, "user-acme", w); !errors.Is(err, workspace.ErrBoxUnreachable) {
			t.Fatalf("err = %v", err)
		}
		if got := fx.store.workflows[w.ID].Schedule; got != "0 2 * * *" {
			t.Errorf("schedule = %q, want the old one back", got)
		}
	})

	t.Run("enable toggle restores the flag", func(t *testing.T) {
		fx, w := setup(t)
		if _, err := fx.svc.SetWorkflowEnabled(ctx, "user-acme", w.ID, false, workspace.Precondition{}); !errors.Is(err, workspace.ErrBoxUnreachable) {
			t.Fatalf("err = %v", err)
		}
		if !fx.store.workflows[w.ID].Enabled {
			t.Error("enabled flag must be restored")
		}
	})

	t.Run("delete re-inserts under the same id", func(t *testing.T) {
		fx, w := setup(t)
		if err := fx.svc.DeleteWorkflow(ctx, "user-acme", w.ID, workspace.Precondition{}); !errors.Is(err, workspace.ErrBoxUnreachable) {
			t.Fatalf("err = %v", err)
		}
		if _, ok := fx.store.workflows[w.ID]; !ok {
			t.Errorf("workflow %s not restored; have %v", w.ID, slices.Collect(maps.Keys(fx.store.workflows)))
		}
	})
}

// The path names a new workflow; name: in the file is its display name, and
// the file stays where it is.
func TestWorkflowMirror_ImportedFileIsNamedByItsPath(t *testing.T) {
	fx := newWorkflowMirrorFixture(t)
	const path = "workflows/draft-by-agent.yaml"
	fx.repo.files[path] = "display_name: Morning\nsteps:\n  - pipeline: orders\n"
	fx.repo.shas[path] = "agent1"
	fx.adopt(t)
	if w := fx.stored(t); w.Name != "draft-by-agent" || w.DisplayName != "Morning" {
		t.Fatalf("imported %q (%q), want draft-by-agent (Morning)", w.Name, w.DisplayName)
	}
	fx.sync(t)
	if got := workflowFiles(fx.repo); !slices.Equal(got, []string{path}) {
		t.Fatalf("files = %v, want the file kept at its path", got)
	}
	fx.notes.notes = nil
	fx.adopt(t)
	if len(fx.store.workflows) != 1 || len(fx.notes.notes) != 0 {
		t.Errorf("workflows %d, notes %v", len(fx.store.workflows), titles(fx.notes.notes))
	}
}

// An agent's workflow file is held to the rule that an agent starts no data
// flow: a file not on record says enabled: false (a missing enabled is
// enabled), and an edit does not turn a disabled workflow on.
func TestWorkflowMirror_GuardAgentWorkflowWrite(t *testing.T) {
	fx := newWorkflowMirrorFixture(t)
	ctx := context.Background()
	w := fx.create(t, "nightly", "0 2 * * *", pipeStep(pipeAcme))
	commits := 0
	commit := func(context.Context) (workspace.RepoPutResult, error) {
		commits++
		return workspace.RepoPutResult{SHA: "x"}, nil
	}
	guard := func(path, content string) error {
		_, err := fx.mirror.GuardAgentWorkflowWrite(ctx, "acme", workspace.AgentFileWrite{
			Path: path, Content: content, Commit: commit,
			Current: func(context.Context) (string, bool, error) {
				cur, ok := fx.repo.files[path]
				return cur, ok, nil
			},
		})
		return err
	}
	step := "steps:\n  - pipeline: orders\n"
	var refused *workspace.ErrAgentMayNotStart

	for _, content := range []string{step, "enabled: true\n" + step} {
		if err := guard("workflows/new.yaml", content); !errors.As(err, &refused) {
			t.Errorf("new file %q: err = %v", content, err)
		}
	}
	// An unknown key the adopt pass refuses today is still held to the rule,
	// and a file that is not YAML is refused.
	if err := guard("workflows/new.yaml", "colour: red\n"+step); !errors.As(err, &refused) {
		t.Errorf("new file with an unknown key: err = %v", err)
	}
	var invalid *workspace.ErrInvalidWorkflow
	if err := guard("workflows/new.yaml", "steps: [\n"); !errors.As(err, &invalid) {
		t.Errorf("not YAML: err = %v", err)
	}
	if err := guard("workflows/new.yaml", "enabled: false\n"+step); err != nil {
		t.Errorf("new disabled file: %v", err)
	}
	// Enabled: edits, disabling included, are the agent's.
	if err := guard(nightlyPath, step); err != nil {
		t.Errorf("edit of an enabled workflow: %v", err)
	}
	if _, err := fx.svc.SetWorkflowEnabled(ctx, "user-acme", w.ID, false, workspace.Precondition{}); err != nil {
		t.Fatal(err)
	}
	if err := guard(nightlyPath, step); !errors.As(err, &refused) {
		t.Errorf("edit enabling a disabled workflow: err = %v", err)
	}
	if err := guard(nightlyPath, "enabled: false\nschedule: \"0 3 * * *\"\n"+step); err != nil {
		t.Errorf("edit keeping it disabled: %v", err)
	}
	if commits != 3 {
		t.Errorf("commits = %d, want 3 (refusals commit nothing)", commits)
	}
}

// A display name waiting since before 0.87.0 for its holder to go, from a
// file's padded display_name, is not applied: the workflow keeps its name.
func TestWorkflowMirror_PaddedPendingDisplayNameIsDropped(t *testing.T) {
	fx := newWorkflowMirrorFixture(t)
	w := fx.create(t, "copy", "", pipeStep(pipeAcme))
	fx.sync(t)
	row := fx.renders.rows[w.ID]
	row.PendingDisplayName = "Nightly "
	fx.renders.rows[w.ID] = row
	fx.adopt(t)
	if got := fx.store.workflows[w.ID].DisplayName; got != "copy" {
		t.Errorf("display name = %q, want the name kept", got)
	}
	if r := fx.renders.rows[w.ID]; r.PendingDisplayName != "" {
		t.Errorf("still waits for %q", r.PendingDisplayName)
	}
}

// A step's failure policy goes to the file only where it is not the default
// (so a file of a workflow that sets none still reads in a release before
// it), and an edit of it in the file is adopted; a key the file leaves out
// is the default, never the row's.
func TestWorkflowMirror_StepFailurePolicy(t *testing.T) {
	fx := newWorkflowMirrorFixture(t)
	retried := pipeStep(pipeAcme)
	retried.Retries, retried.RetryDelaySeconds = 2, 60
	carryOn := pipeStep(pipe2)
	carryOn.OnFailure = workspace.OnFailureContinue
	fx.create(t, "Nightly", "", retried, carryOn, trStep(trAcme))

	want := renderedHeader + "# yaml-language-server: $schema=../.fairtier/schemas/workflow.schema.json\n" + `display_name: Nightly
enabled: true
steps:
    - pipeline: orders
      retries: 2
      retry_delay_seconds: 60
    - pipeline: customers
      on_failure: continue
    - transformation: nightly-marts
`
	if got := fx.repo.files[nightlyPath]; got != want {
		t.Fatalf("rendered file:\n%s\nwant:\n%s", got, want)
	}

	fx.repo.tamper(nightlyPath, `display_name: Nightly
steps:
  - pipeline: orders
  - pipeline: customers
    retries: 5
    retry_delay_seconds: 3600
    on_failure: stop
  - transformation: nightly-marts
    on_failure: continue
`)
	fx.adopt(t)
	got := fx.stored(t).Steps
	if s := got[0]; s.Retries != 0 || s.RetryDelaySeconds != 0 || s.StepOnFailure() != workspace.OnFailureStop {
		t.Errorf("step 1 = %+v, want the defaults its file line leaves", s)
	}
	if s := got[1]; s.Retries != 5 || s.RetryDelaySeconds != 3600 || s.StepOnFailure() != workspace.OnFailureStop {
		t.Errorf("step 2 = %+v, want 5 retries, 3600s, stop", s)
	}
	if s := got[2]; s.StepOnFailure() != workspace.OnFailureContinue {
		t.Errorf("step 3 = %+v, want continue", s)
	}

	fx.repo.tamper(nightlyPath, "display_name: Nightly\nsteps:\n  - pipeline: orders\n    retries: 9\n")
	fx.adopt(t)
	if n := fx.notes.notes[len(fx.notes.notes)-1]; !strings.Contains(n.Body, "step 1: retries must be 0 to 5") {
		t.Errorf("refusal = %q / %q, want the retries bound", n.Title, n.Body)
	}
	if fx.stored(t).Steps[1].Retries != 5 {
		t.Error("a refused edit changed the row")
	}
}
