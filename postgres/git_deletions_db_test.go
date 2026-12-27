package postgres

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// Workspace as code, step 7: a definition file deleted in git deletes its
// resource, behind the mass-deletion guard and the reference check, and a
// save's converge adopts first. Against Postgres, so the reference check and
// the persisted holds are the real ones.

type noteSink struct{ notes []workspace.Notification }

func (n *noteSink) Notify(_ context.Context, note workspace.Notification) error {
	n.notes = append(n.notes, note)
	return nil
}

func (n *noteSink) titled(title string) int {
	c := 0
	for _, note := range n.notes {
		if note.Title == title {
			c++
		}
	}
	return c
}

// boxFixture is the mirror fixture in box mode: importers wired, one saves
// lock, notifications collected, and the workflow mirror too.
type boxFixture struct {
	*mirrorFixture
	flows   *workspace.WorkflowMirror
	notes   *noteSink
	schemas *workspace.TransformationSchemas
	// rendered is every file as the last render wrote it: the git history a
	// person restores a file from.
	rendered map[string]string
}

func newBoxFixture(t *testing.T, prefix string) *boxFixture {
	t.Helper()
	f := &boxFixture{mirrorFixture: newMirrorFixture(t, prefix), notes: &noteSink{}}
	// No catalog: the dataset checks only read the reserved namespaces.
	f.schemas = &workspace.TransformationSchemas{Workspaces: f.pipes.Workspaces, Reserved: f.r}
	// The seeded repos are never empty; an empty listing deletes nothing.
	f.git.repo("pipelines")["README.md"] = "pipelines"
	f.git.repo("transformations")["dbt_project.yml"] = "name: t"
	f.pipes.Importer, f.pipes.Notifications, f.pipes.Schemas = f.r, f.notes, f.schemas
	f.trans.Importer, f.trans.Notifications, f.trans.Schemas, f.trans.WorkflowRenders = f.r, f.notes, f.schemas, f.r
	f.flows = &workspace.WorkflowMirror{
		Workspaces: f.pipes.Workspaces, Credentials: f.pipes.Credentials, Workflows: f.r,
		Pipelines: f.r, Transformations: f.r, DefinitionRenders: f.r, Importer: f.r,
		Notifications: f.notes, Schemas: f.schemas, TransformationRenders: f.r,
		NewClient: f.pipes.NewClient,
	}
	return f
}

func (f *boxFixture) pipeline(t *testing.T, name string) *workspace.Pipeline {
	t.Helper()
	now := time.Now()
	p := &workspace.Pipeline{
		CustomerSlug: f.slug, Name: name, DisplayName: name, SourceType: "sql_database",
		SourceConfig: []byte(`{"tables":["t"]}`), SourceCredentials: []byte(`{"connection_string":"postgres://u:p@db.example.com/app"}`),
		DatasetName: "raw_" + name, Enabled: true, CreatedAt: now, UpdatedAt: now,
	}
	if err := f.r.CreatePipeline(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	return p
}

func (f *boxFixture) transformation(t *testing.T, name string, after workspace.PipelineID) *workspace.Transformation {
	t.Helper()
	now := time.Now()
	tr := &workspace.Transformation{
		CustomerSlug: f.slug, Name: name, DisplayName: name, RepoRef: "main",
		TriggerAfterPipelineID: after, Enabled: true, CreatedAt: now, UpdatedAt: now,
	}
	if err := f.r.CreateTransformation(context.Background(), tr); err != nil {
		t.Fatal(err)
	}
	return tr
}

func (f *boxFixture) workflow(t *testing.T, name string, steps ...workspace.WorkflowStep) *workspace.Workflow {
	t.Helper()
	now := time.Now()
	for i := range steps {
		steps[i].Position = i
	}
	w := &workspace.Workflow{CustomerSlug: f.slug, Name: name, DisplayName: name, Enabled: true, Steps: steps, CreatedAt: now, UpdatedAt: now}
	if err := f.r.CreateWorkflow(context.Background(), w); err != nil {
		t.Fatal(err)
	}
	return w
}

// render converges every repo, as saves would.
func (f *boxFixture) render(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	for _, sync := range []func(context.Context, string, *workspace.CommitAuthor) error{f.pipes.SyncCustomer, f.trans.SyncCustomer, f.flows.SyncCustomer} {
		if err := sync(ctx, f.slug, nil); err != nil {
			t.Fatal(err)
		}
	}
	f.rendered = map[string]string{}
	for _, files := range f.git.files {
		for path, content := range files {
			f.rendered[path] = content
		}
	}
}

func (f *boxFixture) remove(t *testing.T, repo, path string) {
	t.Helper()
	if _, ok := f.git.repo(repo)[path]; !ok {
		t.Fatalf("%s/%s is not in the repo", repo, path)
	}
	delete(f.git.repo(repo), path)
}

// sweep runs one adopt sweep over every mirror, as the box does.
func (f *boxFixture) sweep(t *testing.T) {
	t.Helper()
	s := &workspace.AdoptSweeper{
		Mirror: f.pipes, Transformations: f.trans, Workflows: f.flows,
		Workspaces: f.pipes.Workspaces.(*workspace.StaticResolver),
		Logger:     slog.New(slog.NewTextHandler(testWriter{t}, nil)),
	}
	s.SweepOnce(context.Background())
}

func (f *boxFixture) live(t *testing.T, id workspace.PipelineID) bool {
	t.Helper()
	_, err := f.r.GetPipeline(context.Background(), id)
	if err != nil && !errors.Is(err, workspace.ErrPipelineNotFound) {
		t.Fatal(err)
	}
	return err == nil
}

func (f *boxFixture) pipelineRender(t *testing.T, id workspace.PipelineID) (workspace.PipelineDefinitionRender, bool) {
	t.Helper()
	rows, err := f.r.GetPipelineDefinitionRenders(context.Background(), f.slug)
	if err != nil {
		t.Fatal(err)
	}
	row, ok := rows[id]
	return row, ok
}

func TestGitDeletion_ArchivesPipelineAndDeletesTransformation(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "gitdel")
	orders := f.pipeline(t, "orders")
	marts := f.transformation(t, "marts", "")
	f.render(t)
	if err := f.r.CreatePipelineRun(ctx, &workspace.PipelineRun{PipelineID: orders.ID, Status: "success"}); err != nil {
		t.Fatal(err)
	}

	f.remove(t, "pipelines", "pipelines/orders.yaml")
	f.sweep(t)
	if f.live(t, orders.ID) {
		t.Fatal("a pipeline whose file was deleted in git is still live")
	}
	got, err := f.r.GetPipelineIncludingArchived(ctx, orders.ID)
	if err != nil || got.ArchivedAt == nil {
		t.Fatalf("not archived: %+v, %v", got, err)
	}
	if runs, _ := f.r.ListRecentRuns(ctx, orders.ID, 10); len(runs) != 1 {
		t.Errorf("run history = %d runs, want it kept", len(runs))
	}
	f.sweep(t)
	if n := f.notes.titled("Pipeline deleted from your repo"); n != 1 {
		t.Errorf("deletion notified %d times, want once", n)
	}

	// The file coming back restores it, same id, history kept.
	f.git.repo("pipelines")["pipelines/orders.yaml"] = renderedOf(t, f, orders)
	f.sweep(t)
	if !f.live(t, orders.ID) {
		t.Fatal("the returning file did not restore the pipeline")
	}

	f.remove(t, "transformations", "transformations/marts.yaml")
	f.sweep(t)
	if _, err := f.r.GetTransformation(ctx, marts.ID); !errors.Is(err, workspace.ErrTransformationNotFound) {
		t.Fatalf("a transformation whose file was deleted in git: err = %v", err)
	}
	if n := f.notes.titled("Transformation deleted from your repo"); n != 1 {
		t.Errorf("transformation deletion notified %d times, want once", n)
	}
}

// renderedOf is the file the mirror rendered for p before it was removed,
// kept by the test as a person's git history would.
func renderedOf(t *testing.T, f *boxFixture, p *workspace.Pipeline) string {
	t.Helper()
	content, ok := f.rendered["pipelines/"+p.Name+".yaml"]
	if !ok {
		t.Fatalf("no rendered copy of %s", p.Name)
	}
	return content
}

func TestGitDeletion_MassDeletionHeld(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "gitmass")
	a, b := f.pipeline(t, "alpha"), f.pipeline(t, "beta")
	f.render(t)

	f.remove(t, "pipelines", "pipelines/alpha.yaml")
	f.remove(t, "pipelines", "pipelines/beta.yaml")
	f.sweep(t)
	f.sweep(t)
	if !f.live(t, a.ID) || !f.live(t, b.ID) {
		t.Fatal("two files gone at once archived a pipeline")
	}
	if n := f.notes.titled("Pipeline files removed: nothing deleted"); n != 1 {
		t.Errorf("hold notified %d times, want once", n)
	}
	for _, id := range []workspace.PipelineID{a.ID, b.ID} {
		if row, _ := f.pipelineRender(t, id); !row.DeletionHeld {
			t.Errorf("hold of %s not persisted: %+v", id, row)
		}
	}
	// The held set does not decay: one file back leaves the other held.
	f.git.repo("pipelines")["pipelines/alpha.yaml"] = f.rendered["pipelines/alpha.yaml"]
	f.sweep(t)
	if !f.live(t, b.ID) {
		t.Fatal("a held deletion went through once the other file came back")
	}
	if row, _ := f.pipelineRender(t, a.ID); row.DeletionHeld {
		t.Error("the hold of a file that is back was not released")
	}

	// The read surface says the deletion is pending.
	svc := &workspace.PipelineService{Workspaces: f.pipes.Workspaces, Pipelines: f.r, RepoFiles: f.r}
	got, _, err := svc.GetPipeline(ctx, "user-1", b.ID)
	if err != nil || !got.RepoFile.DeletionPending || got.RepoFile.DeletionRefused {
		t.Fatalf("read of a held pipeline: %+v, %v; want pending, not refused", got.RepoFile, err)
	}
}

// A held file is never reference-checked, so a held pipeline that something
// also names reads as held, not refused: its dependants do not say why it
// waits, and removing them would not release it.
func TestGitDeletion_HeldWinsOverReference(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "githeldref")
	a, b := f.pipeline(t, "alpha"), f.pipeline(t, "beta")
	f.workflow(t, "nightly", workspace.NewWorkflowStep(workspace.StepKindPipeline, string(a.ID)))
	f.render(t)

	f.remove(t, "pipelines", "pipelines/alpha.yaml")
	f.remove(t, "pipelines", "pipelines/beta.yaml")
	f.sweep(t)
	if !f.live(t, a.ID) || !f.live(t, b.ID) {
		t.Fatal("two files gone at once archived a pipeline")
	}
	svc := &workspace.PipelineService{Workspaces: f.pipes.Workspaces, Pipelines: f.r, RepoFiles: f.r}
	got, _, err := svc.GetPipeline(ctx, "user-1", a.ID)
	if err != nil || !got.RepoFile.DeletionPending || got.RepoFile.DeletionRefused {
		t.Fatalf("read of a held, referenced pipeline: %+v, %v; want pending, not refused", got.RepoFile, err)
	}
	if deps, err := svc.PipelineDependants(ctx, "user-1", a.ID); err != nil || len(deps) != 1 || deps[0].Slug != "nightly" {
		t.Fatalf("dependants of the held pipeline = %+v, %v; want nightly", deps, err)
	}
}

// A save during a mass deletion keeps its own resource, but its missing
// file still counts: the other file stays held instead of going through as
// a single deletion.
func TestGitDeletion_SaveDuringMassDeletionHolds(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "gitmasssave")
	a, b := f.pipeline(t, "alpha"), f.pipeline(t, "beta")
	f.render(t)
	f.remove(t, "pipelines", "pipelines/alpha.yaml")
	f.remove(t, "pipelines", "pipelines/beta.yaml")

	svc := &workspace.PipelineService{
		Workspaces: f.pipes.Workspaces, Pipelines: f.r, Mirror: f.pipes,
		Schemas: f.schemas, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	a.DisplayName = "Alpha, saved"
	if _, err := svc.UpdatePipeline(ctx, "user-1", a); err != nil {
		t.Fatal(err)
	}
	if !f.live(t, b.ID) {
		t.Fatal("a save during a two-file deletion let the other file through")
	}
	// The save's converge writes both files back: a held file is repaired
	// like the accident a mass deletion usually is.
	for _, path := range []string{"pipelines/alpha.yaml", "pipelines/beta.yaml"} {
		if _, ok := f.git.repo("pipelines")[path]; !ok {
			t.Errorf("%s was not written back", path)
		}
	}
}

func TestGitDeletion_GuardCountsPerRepository(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "gitrepo")
	p := f.pipeline(t, "orders")
	marts := f.transformation(t, "marts", "")
	nightly := f.workflow(t, "nightly", workspace.NewWorkflowStep(workspace.StepKindPipeline, string(p.ID)))
	f.render(t)

	f.remove(t, "transformations", "transformations/marts.yaml")
	f.remove(t, "transformations", "workflows/nightly.yaml")
	f.sweep(t)
	if _, err := f.r.GetTransformation(ctx, marts.ID); err != nil {
		t.Fatalf("one transformation and one workflow file gone at once deleted the transformation: %v", err)
	}
	if _, err := f.r.GetWorkflow(ctx, nightly.ID); err != nil {
		t.Fatalf("one transformation and one workflow file gone at once deleted the workflow: %v", err)
	}
	rows, _ := f.r.GetTransformationDefinitionRenders(ctx, f.slug)
	if !rows[marts.ID].DeletionHeld {
		t.Errorf("transformation not held: %+v", rows[marts.ID])
	}
	wrows, _ := f.r.GetWorkflowDefinitionRenders(ctx, f.slug)
	if !wrows[nightly.ID].DeletionHeld {
		t.Errorf("workflow not held: %+v", wrows[nightly.ID])
	}
}

func TestGitDeletion_RefusedWhileReferenced(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "gitref")
	orders := f.pipeline(t, "orders")
	other := f.pipeline(t, "customers")
	f.workflow(t, "nightly",
		workspace.NewWorkflowStep(workspace.StepKindPipeline, string(orders.ID)),
		workspace.NewWorkflowStep(workspace.StepKindPipeline, string(other.ID)))
	f.render(t)

	f.remove(t, "pipelines", "pipelines/orders.yaml")
	f.sweep(t)
	f.sweep(t)
	if !f.live(t, orders.ID) {
		t.Fatal("a pipeline a workflow runs was archived from git")
	}
	if n := f.notes.titled("Pipeline file removed, but the pipeline is still in use"); n != 1 {
		t.Fatalf("refusal notified %d times, want once", n)
	}
	for _, n := range f.notes.notes {
		if n.Title == "Pipeline file removed, but the pipeline is still in use" && !strings.Contains(n.Body, "used by workflow nightly; remove it there first") {
			t.Errorf("refusal body = %q", n.Body)
		}
	}
	if row, _ := f.pipelineRender(t, orders.ID); !row.DeletionRefused {
		t.Errorf("refusal not persisted: %+v", row)
	}
	svc := &workspace.PipelineService{Workspaces: f.pipes.Workspaces, Pipelines: f.r, RepoFiles: f.r}
	if got, _, err := svc.GetPipeline(ctx, "user-1", orders.ID); err != nil || !got.RepoFile.DeletionPending || !got.RepoFile.DeletionRefused {
		t.Fatalf("read of a refused deletion: %+v, %v; want pending and refused", got, err)
	}
	// A save's converge does not write the file back meanwhile.
	if err := f.pipes.SyncCustomer(ctx, f.slug, nil); err != nil {
		t.Fatal(err)
	}
	if _, ok := f.git.repo("pipelines")["pipelines/orders.yaml"]; ok {
		t.Fatal("a converge wrote back a file deleted in git")
	}

	// The commit that removes the step too goes through in one sweep: the
	// workflow edit is adopted before the deletion is tried.
	wf := f.git.repo("transformations")["workflows/nightly.yaml"]
	edited := strings.Replace(wf, "  - pipeline: orders\n", "", 1)
	if edited == wf {
		t.Fatalf("no orders step in\n%s", wf)
	}
	f.git.repo("transformations")["workflows/nightly.yaml"] = edited
	f.sweep(t)
	if f.live(t, orders.ID) {
		t.Fatal("the pipeline is still live after the step that ran it was removed in the same commit")
	}
}

func TestGitDeletion_SyncAdoptsFirst(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "gitsync")
	orders := f.pipeline(t, "orders")
	f.pipeline(t, "customers")
	f.render(t)

	// Deleted in git, then any save converges before a sweep has run: the
	// save must not resurrect the file.
	f.remove(t, "pipelines", "pipelines/orders.yaml")
	if err := f.pipes.SyncCustomer(ctx, f.slug, nil); err != nil {
		t.Fatal(err)
	}
	if _, ok := f.git.repo("pipelines")["pipelines/orders.yaml"]; ok {
		t.Fatal("the converge wrote back a file deleted in git")
	}
	if f.live(t, orders.ID) {
		t.Fatal("the converge did not adopt the deletion first")
	}
}

func TestGitDeletion_APIRefusesAndSaveIsNewerIntent(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "gitapi")
	orders := f.pipeline(t, "orders")
	marts := f.transformation(t, "marts", orders.ID)
	f.render(t)
	svc := &workspace.PipelineService{
		Workspaces: f.pipes.Workspaces, Pipelines: f.r, Mirror: f.pipes,
		Schemas: f.schemas, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	caller := core.UserID("user-1")

	err := svc.DeletePipeline(ctx, caller, orders.ID, workspace.Precondition{})
	if !errors.Is(err, workspace.ErrResourceInUse) || err.Error() != "used by transformation marts; remove it there first" {
		t.Fatalf("delete of a triggering pipeline: err = %v", err)
	}

	marts.TriggerAfterPipelineID = ""
	if err := f.r.UpdateTransformation(ctx, marts); err != nil {
		t.Fatal(err)
	}
	// The delete's converge runs the adopt pass under the lock the delete
	// holds (no deadlock), and leaves the deleted pipeline's file, still in
	// the tree, alone: taking it would un-archive the pipeline.
	done := make(chan error, 1)
	go func() { done <- svc.DeletePipeline(ctx, caller, orders.ID, workspace.Precondition{}) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("DeletePipeline deadlocked on the saves lock")
	}
	if f.live(t, orders.ID) {
		t.Fatal("the delete's own converge brought the pipeline back")
	}
	if _, ok := f.git.repo("pipelines")["pipelines/orders.yaml"]; ok {
		t.Fatal("the deleted pipeline's file is still in the repo")
	}
}

// testWriter sends a logger's output to the test log.
type testWriter struct{ t *testing.T }

func (w testWriter) Write(p []byte) (int, error) {
	w.t.Log(strings.TrimSpace(string(p)))
	return len(p), nil
}

// A git mv to a file the workspace refuses is not a deletion: the pipeline
// stays live under its old name, the old file is not written back over the
// move, and fixing the moved file completes the move; removing it instead
// lets the deletion through.
func TestGitDeletion_RefusedMoveKeepsThePipeline(t *testing.T) {
	for _, tc := range []struct {
		name   string
		broken func(rendered string) string
	}{
		// The schema refuses it, so no pass parses it.
		{"schema", func(r string) string { return r + "primary_key: id\n" }},
		// It parses, and the restore pass refuses it as the move.
		{"restore", func(r string) string {
			return strings.Replace(r, "source_type: sql_database", "source_type: filesystem", 1)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			f := newBoxFixture(t, "gitmv")
			orders := f.pipeline(t, "orders")
			f.render(t)
			rendered := renderedOf(t, f, orders)
			if !strings.Contains(rendered, "dlt_name: ") {
				t.Fatalf("the rendered file carries no dlt_name:\n%s", rendered)
			}

			repo := f.git.repo("pipelines")
			f.remove(t, "pipelines", "pipelines/orders.yaml")
			repo["pipelines/sales.yaml"] = tc.broken(rendered)
			f.sweep(t)
			f.sweep(t)
			if !f.live(t, orders.ID) {
				t.Fatal("a move to a refused file archived the pipeline")
			}
			if row, _ := f.pipelineRender(t, orders.ID); !row.DeletionRefused || row.Path != "pipelines/orders.yaml" {
				t.Errorf("render row = %+v, want the deletion refused at the old path", row)
			}
			if n := f.notes.titled("Pipeline file moved, but the moved file was refused"); n != 1 {
				t.Errorf("the held move notified %d times, want once", n)
			}
			if n := f.notes.titled("Pipeline deleted from your repo"); n != 0 {
				t.Errorf("deletion notified %d times, want none", n)
			}
			// A converge leaves the move in place: no old file written back.
			if err := f.pipes.SyncCustomer(ctx, f.slug, nil); err != nil {
				t.Fatal(err)
			}
			if _, back := repo["pipelines/orders.yaml"]; back {
				t.Fatal("a converge wrote the moved file back to its old path")
			}

			// The fixed file completes the move: same id, the new name.
			repo["pipelines/sales.yaml"] = rendered
			f.sweep(t)
			got, err := f.r.GetPipeline(ctx, orders.ID)
			if err != nil || got.Name != "sales" {
				t.Fatalf("after the fix: %+v, %v; want the pipeline moved to sales", got, err)
			}
			if row, _ := f.pipelineRender(t, orders.ID); row.DeletionPending() || row.Path != "pipelines/sales.yaml" {
				t.Errorf("render row after the move = %+v, want the new path and nothing pending", row)
			}
		})
	}

	t.Run("removing the moved file deletes the pipeline", func(t *testing.T) {
		f := newBoxFixture(t, "gitmvdel")
		orders := f.pipeline(t, "orders")
		f.render(t)
		repo := f.git.repo("pipelines")
		f.remove(t, "pipelines", "pipelines/orders.yaml")
		repo["pipelines/sales.yaml"] = renderedOf(t, f, orders) + "primary_key: id\n"
		f.sweep(t)
		if !f.live(t, orders.ID) {
			t.Fatal("a move to a refused file archived the pipeline")
		}
		f.remove(t, "pipelines", "pipelines/sales.yaml")
		f.sweep(t)
		if f.live(t, orders.ID) {
			t.Fatal("with the moved file removed too, the pipeline is still live")
		}
	})
}

// A refused move counts toward the mass-deletion guard but is never held, so
// it stays refused and its old file is not written back; another file
// removed in the same commit is held, as two missing files are.
func TestGitDeletion_RefusedMoveIsNotHeld(t *testing.T) {
	refusedRow := func(t *testing.T, f *boxFixture, id workspace.PipelineID, path string) {
		t.Helper()
		row, _ := f.pipelineRender(t, id)
		if !row.DeletionRefused || row.DeletionHeld || row.Path != path {
			t.Errorf("render row = %+v, want the deletion refused, not held, at %s", row, path)
		}
	}
	converge := func(t *testing.T, f *boxFixture) {
		t.Helper()
		if err := f.pipes.SyncCustomer(context.Background(), f.slug, nil); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("with another file removed", func(t *testing.T) {
		f := newBoxFixture(t, "gitmvrm")
		orders, beta := f.pipeline(t, "orders"), f.pipeline(t, "beta")
		f.render(t)
		repo := f.git.repo("pipelines")
		f.remove(t, "pipelines", "pipelines/orders.yaml")
		f.remove(t, "pipelines", "pipelines/beta.yaml")
		repo["pipelines/sales.yaml"] = renderedOf(t, f, orders) + "primary_key: id\n"
		f.sweep(t)
		f.sweep(t)
		if !f.live(t, orders.ID) {
			t.Fatal("a move to a refused file archived the pipeline")
		}
		refusedRow(t, f, orders.ID, "pipelines/orders.yaml")
		if !f.live(t, beta.ID) {
			t.Error("a file removed beside a refused move was deleted, not held")
		}
		if row, _ := f.pipelineRender(t, beta.ID); !row.DeletionHeld {
			t.Errorf("beta's render row = %+v, want held", row)
		}
		if n := f.notes.titled("Pipeline files removed: nothing deleted"); n != 1 {
			t.Errorf("mass deletion notified %d times, want once", n)
		}
		converge(t, f)
		if _, back := repo["pipelines/orders.yaml"]; back {
			t.Fatal("a converge wrote the moved file back to its old path")
		}
		if _, back := repo["pipelines/beta.yaml"]; !back {
			t.Error("the converge did not write the held file back")
		}
	})

	t.Run("two refused moves", func(t *testing.T) {
		f := newBoxFixture(t, "gitmv2")
		orders, beta := f.pipeline(t, "orders"), f.pipeline(t, "beta")
		f.render(t)
		repo := f.git.repo("pipelines")
		for _, mv := range []struct {
			p  *workspace.Pipeline
			to string
		}{{orders, "sales"}, {beta, "gamma"}} {
			f.remove(t, "pipelines", "pipelines/"+mv.p.Name+".yaml")
			repo["pipelines/"+mv.to+".yaml"] = renderedOf(t, f, mv.p) + "primary_key: id\n"
		}
		f.sweep(t)
		f.sweep(t)
		for _, p := range []*workspace.Pipeline{orders, beta} {
			if !f.live(t, p.ID) {
				t.Fatalf("a refused move archived %s", p.Name)
			}
			refusedRow(t, f, p.ID, "pipelines/"+p.Name+".yaml")
		}
		converge(t, f)
		for _, old := range []string{"pipelines/orders.yaml", "pipelines/beta.yaml"} {
			if _, back := repo[old]; back {
				t.Errorf("a converge wrote %s back beside its moved file", old)
			}
		}
	})

	t.Run("a row held before", func(t *testing.T) {
		f := newBoxFixture(t, "gitmvheld")
		orders := f.pipeline(t, "orders")
		f.render(t)
		repo := f.git.repo("pipelines")
		f.remove(t, "pipelines", "pipelines/orders.yaml")
		repo["pipelines/sales.yaml"] = renderedOf(t, f, orders) + "primary_key: id\n"
		// As a guard that counted the move left it.
		if err := f.r.MarkPipelineDefinitionDeletion(context.Background(), orders.ID, true, false); err != nil {
			t.Fatal(err)
		}
		f.sweep(t)
		refusedRow(t, f, orders.ID, "pipelines/orders.yaml")
		converge(t, f)
		if _, back := repo["pipelines/orders.yaml"]; back {
			t.Fatal("a converge wrote the moved file back to its old path")
		}
	})
}
