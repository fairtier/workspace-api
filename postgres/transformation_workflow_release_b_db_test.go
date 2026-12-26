package postgres

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// Workspace as code, step 1, release B for transformations and workflows,
// against Postgres (the trigger's name and the steps' names come from the
// real joins): the writer drops id: and name:, names the trigger and the
// steps by name, a moved file is a create and a delete, and the startup
// converge renders an older release's files in this shape.

func TestReleaseB_TransformationAndWorkflowFileShape(t *testing.T) {
	f := newBoxFixture(t, "relbshape")
	orders := f.pipeline(t, "orders")
	marts := f.transformation(t, "marts", orders.ID)
	f.workflow(t, "nightly",
		workspace.NewWorkflowStep(workspace.StepKindPipeline, string(orders.ID)),
		workspace.NewWorkflowStep(workspace.StepKindTransformation, string(marts.ID)))
	f.render(t)

	tr := f.git.repo("transformations")["transformations/marts.yaml"]
	for _, want := range []string{"display_name: marts\n", "trigger_after_pipeline: orders\n"} {
		if !strings.Contains(tr, want) {
			t.Errorf("transformation file lacks %q:\n%s", want, tr)
		}
	}
	wf := f.git.repo("transformations")["workflows/nightly.yaml"]
	for _, want := range []string{"display_name: nightly\n", "- pipeline: orders\n", "- transformation: marts\n"} {
		if !strings.Contains(wf, want) {
			t.Errorf("workflow file lacks %q:\n%s", want, wf)
		}
	}
	for path, content := range map[string]string{"transformations/marts.yaml": tr, "workflows/nightly.yaml": wf} {
		if strings.Contains(content, "id:") || strings.Contains(content, "\nname:") || strings.Contains(content, string(orders.ID)) {
			t.Errorf("%s carries an id or name: line:\n%s", path, content)
		}
	}

	// Loop safety: the sweep takes the files as the mirror's own.
	before := len(f.notes.notes)
	f.sweep(t)
	if len(f.notes.notes) != before {
		t.Errorf("a sweep over the mirror's own files notified: %+v", f.notes.notes[before:])
	}
}

// A transformation file moved in git is a new transformation and a deletion
// of the old one. The workflow edit in the same commit is adopted before the
// deletion is tried, so the reference check lets it through in one sweep;
// the display name, still the old one's while it lived, is taken on the next.
func TestReleaseB_MovedTransformationIsCreateAndDelete(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "relbmove")
	orders := f.pipeline(t, "orders")
	marts := f.transformation(t, "marts", orders.ID)
	marts.DisplayName = "Marts"
	marts.UpdatedAt = time.Now()
	if err := f.r.UpdateTransformation(ctx, marts); err != nil {
		t.Fatal(err)
	}
	f.workflow(t, "nightly", workspace.NewWorkflowStep(workspace.StepKindTransformation, string(marts.ID)))
	f.render(t)

	repo := f.git.repo("transformations")
	repo["transformations/marts-v2.yaml"] = repo["transformations/marts.yaml"]
	delete(repo, "transformations/marts.yaml")
	repo["workflows/nightly.yaml"] = strings.Replace(repo["workflows/nightly.yaml"], "transformation: marts\n", "transformation: marts-v2\n", 1)
	f.sweep(t)

	if _, err := f.r.GetTransformation(ctx, marts.ID); !errors.Is(err, workspace.ErrTransformationNotFound) {
		t.Fatalf("the old transformation is still there: err = %v", err)
	}
	moved, err := f.r.GetTransformationByName(ctx, f.slug, "marts-v2")
	if err != nil {
		t.Fatal(err)
	}
	if moved.ID == marts.ID || moved.TriggerAfterPipelineID != orders.ID {
		t.Fatalf("moved = %+v, want a new transformation run after orders", moved)
	}
	if moved.DisplayName != "Marts" {
		t.Errorf("display name = %q, want Marts, given out after the deletion in the same sweep", moved.DisplayName)
	}
	w, err := f.r.GetWorkflowByName(ctx, f.slug, "nightly")
	if err != nil || len(w.Steps) != 1 || w.Steps[0].TransformationID != moved.ID {
		t.Fatalf("workflow = %+v, %v; want its step on the moved transformation", w, err)
	}
}

// Moved without the workflow edit, the old transformation is still in use:
// its deletion is refused (and retried), the new one exists beside it.
func TestReleaseB_MovedTransformationStillReferenced(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "relbref")
	marts := f.transformation(t, "marts", "")
	f.workflow(t, "nightly", workspace.NewWorkflowStep(workspace.StepKindTransformation, string(marts.ID)))
	f.render(t)

	repo := f.git.repo("transformations")
	repo["transformations/marts-v2.yaml"] = repo["transformations/marts.yaml"]
	delete(repo, "transformations/marts.yaml")
	f.sweep(t)
	f.sweep(t)

	if _, err := f.r.GetTransformation(ctx, marts.ID); err != nil {
		t.Fatalf("a transformation a workflow runs was deleted: %v", err)
	}
	if _, err := f.r.GetTransformationByName(ctx, f.slug, "marts-v2"); err != nil {
		t.Fatalf("the moved file was not imported: %v", err)
	}
	if n := f.notes.titled("Transformation file removed, but the transformation is still in use"); n != 1 {
		t.Errorf("refusal notified %d times, want once", n)
	}

	// The step moved on: the old one goes, and the new one takes the
	// display name the old one held, without a notification about an edit.
	repo["workflows/nightly.yaml"] = strings.Replace(repo["workflows/nightly.yaml"], "transformation: marts\n", "transformation: marts-v2\n", 1)
	f.sweep(t)
	f.sweep(t)
	if _, err := f.r.GetTransformation(ctx, marts.ID); !errors.Is(err, workspace.ErrTransformationNotFound) {
		t.Fatalf("old transformation: err = %v, want deleted", err)
	}
	if moved, _ := f.r.GetTransformationByName(ctx, f.slug, "marts-v2"); moved.DisplayName != "marts" {
		t.Errorf("display name = %q, want marts", moved.DisplayName)
	}
	if n := f.notes.titled("Transformation file edit could not be applied"); n != 0 {
		t.Errorf("a move was reported as a refused edit %d times", n)
	}
}

// A save before any sweep adopts first: the moved workflow keeps its display
// name in the database and in the file, and nothing reads as drift.
func TestReleaseB_SaveRightAfterAMove(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "relbsave")
	orders := f.pipeline(t, "orders")
	w := f.workflow(t, "nightly", workspace.NewWorkflowStep(workspace.StepKindPipeline, string(orders.ID)))
	w.DisplayName, w.UpdatedAt = "Nightly", time.Now()
	if err := f.r.UpdateWorkflow(ctx, w); err != nil {
		t.Fatal(err)
	}
	f.render(t)

	repo := f.git.repo("transformations")
	repo["workflows/night.yaml"] = repo["workflows/nightly.yaml"]
	delete(repo, "workflows/nightly.yaml")
	if err := f.flows.SyncCustomer(ctx, f.slug, nil); err != nil {
		t.Fatal(err)
	}
	got, err := f.r.GetWorkflowByName(ctx, f.slug, "night")
	if err != nil || got.DisplayName != "Nightly" {
		t.Fatalf("moved workflow = %+v, %v; want display name Nightly", got, err)
	}
	if c := repo["workflows/night.yaml"]; !strings.Contains(c, "display_name: Nightly\n") {
		t.Errorf("file after the save:\n%s", c)
	}
	if n := f.notes.titled("Workflow file changed outside the Console"); n != 0 {
		t.Errorf("the move read as drift %d times", n)
	}
}

// Two files moved in one commit are two files missing: the guard holds both
// deletions, as it would for two removals.
func TestReleaseB_TwoMovesAreHeld(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "relbmass")
	a := f.transformation(t, "alpha", "")
	w := f.workflow(t, "nightly", workspace.NewWorkflowStep(workspace.StepKindTransformation, string(a.ID)))
	f.render(t)

	repo := f.git.repo("transformations")
	repo["transformations/alpha-2.yaml"] = repo["transformations/alpha.yaml"]
	delete(repo, "transformations/alpha.yaml")
	repo["workflows/nightly-2.yaml"] = repo["workflows/nightly.yaml"]
	delete(repo, "workflows/nightly.yaml")
	f.sweep(t)

	if _, err := f.r.GetTransformation(ctx, a.ID); err != nil {
		t.Errorf("a held transformation was deleted: %v", err)
	}
	if _, err := f.r.GetWorkflow(ctx, w.ID); err != nil {
		t.Errorf("a held workflow was deleted: %v", err)
	}
	if f.notes.titled("Workflow files removed: nothing deleted")+f.notes.titled("Transformation files removed: nothing deleted") == 0 {
		t.Errorf("no hold notified: %+v", f.notes.notes)
	}
}

// Release A wrote id:, name: and the trigger's id. A box that starts this
// release with such files takes them as its own (no adoption) and its
// startup converge renders them in release B's shape; one of them moved
// with its id: still in it becomes a new transformation, not the old one.
func TestReleaseB_StartupConvergeRewritesReleaseAFiles(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "relbstart")
	orders := f.pipeline(t, "orders")
	marts := f.transformation(t, "marts", orders.ID)
	other := f.transformation(t, "other", "")
	f.workflow(t, "nightly", workspace.NewWorkflowStep(workspace.StepKindTransformation, string(marts.ID)))
	f.render(t)

	// What release A rendered, with the render rows pointing at it.
	repo := f.git.repo("transformations")
	releaseA := map[string]string{
		"transformations/marts.yaml": "# Rendered by the FairTier Console — a Console save overwrites this file.\nid: " + string(marts.ID) + "\nname: marts\nrepo_ref: main\ntrigger_after_pipeline: " + string(orders.ID) + "\nenabled: true\n",
		"workflows/nightly.yaml":     "# Rendered by the FairTier Console — a Console save overwrites this file.\nid: x\nname: nightly\nenabled: true\nsteps:\n    - transformation: marts\n",
	}
	for path, content := range releaseA {
		repo[path] = content
	}
	stampRenders(t, f)

	// other.yaml moved by hand to other-2.yaml with its release A id: line
	// (and enabled:, which every rendered file carries).
	repo["transformations/other-2.yaml"] = "id: " + string(other.ID) + "\nname: other\nrepo_ref: main\nenabled: true\n"
	delete(repo, "transformations/other.yaml")

	runOnce(t, f)

	if c := repo["transformations/marts.yaml"]; strings.Contains(c, "id:") || !strings.Contains(c, "trigger_after_pipeline: orders\n") || !strings.Contains(c, "display_name: marts\n") {
		t.Errorf("startup converge left transformations/marts.yaml:\n%s", c)
	}
	if c := repo["workflows/nightly.yaml"]; strings.Contains(c, "id:") || !strings.Contains(c, "display_name: nightly\n") {
		t.Errorf("startup converge left workflows/nightly.yaml:\n%s", c)
	}
	for _, n := range f.notes.notes {
		if strings.Contains(n.Body, "marts.yaml") || strings.Contains(n.Body, "nightly.yaml") {
			t.Errorf("release A's own file was taken for an edit: %s: %s", n.Title, n.Body)
		}
	}
	if _, err := f.r.GetTransformation(ctx, other.ID); !errors.Is(err, workspace.ErrTransformationNotFound) {
		t.Errorf("the moved transformation's old row: err = %v, want deleted", err)
	}
	// The hand-moved file kept its release A id: line, which step 8 refuses:
	// it is kept for its author and said once.
	if _, err := f.r.GetTransformationByName(ctx, f.slug, "other-2"); !errors.Is(err, workspace.ErrTransformationNotFound) {
		t.Errorf("a file with an id: line was imported: err = %v", err)
	}
	if c := repo["transformations/other-2.yaml"]; !strings.Contains(c, "id: ") {
		t.Errorf("the refused file was rewritten:\n%s", c)
	}
	refused := 0
	for _, n := range f.notes.notes {
		if strings.Contains(n.Body, "other-2.yaml") && strings.Contains(n.Body, "has an id: line") {
			refused++
		}
	}
	if refused != 1 {
		t.Errorf("want the refusal said once, got %+v", f.notes.notes)
	}
}

// stampRenders records the repo's current blob shas as the mirror's own
// renders, as release A's render rows would have them.
func stampRenders(t *testing.T, f *boxFixture) {
	t.Helper()
	ctx := context.Background()
	repo := f.git.repo("transformations")
	trs, err := f.r.GetTransformationDefinitionRenders(ctx, f.slug)
	if err != nil {
		t.Fatal(err)
	}
	for id, row := range trs {
		row.TransformationID, row.BlobSHA = id, blobSHA(repo[row.Path])
		if err := f.r.UpsertTransformationDefinitionRender(ctx, &row); err != nil {
			t.Fatal(err)
		}
	}
	wfs, err := f.r.GetWorkflowDefinitionRenders(ctx, f.slug)
	if err != nil {
		t.Fatal(err)
	}
	for id, row := range wfs {
		row.WorkflowID, row.BlobSHA = id, blobSHA(repo[row.Path])
		if err := f.r.UpsertWorkflowDefinitionRender(ctx, &row); err != nil {
			t.Fatal(err)
		}
	}
}

// onceLister lists the workspace once, then stops Run.
type onceLister struct {
	slug   string
	cancel func()
	calls  int
}

func (l *onceLister) ListVMWorkspaceSlugs(context.Context) ([]string, error) {
	l.calls++
	if l.calls > 1 {
		l.cancel()
		return nil, nil
	}
	return []string{l.slug}, nil
}

// runOnce runs the box's sweeper as it starts: one sweep, then the startup
// converge.
func runOnce(t *testing.T, f *boxFixture) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &workspace.AdoptSweeper{
		Mirror: f.pipes, Transformations: f.trans, Workflows: f.flows,
		Workspaces:      &onceLister{slug: f.slug, cancel: cancel},
		Logger:          slog.New(slog.NewTextHandler(testWriter{t}, nil)),
		ConvergeOnStart: true,
	}
	s.Run(ctx, time.Millisecond)
}
