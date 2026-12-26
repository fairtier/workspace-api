package postgres

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// Workspace as code, step 2: a version on every resource (migration 000024).
// Gated on TEST_DATABASE_URL like the other DB tests.

func conflictAt(t *testing.T, err error) int64 {
	t.Helper()
	var c *workspace.ErrVersionConflict
	if !errors.As(err, &c) {
		t.Fatalf("err = %v, want a version conflict", err)
	}
	return c.Current
}

func (f *boxFixture) pipelineVersion(t *testing.T, id workspace.PipelineID) int64 {
	t.Helper()
	p, err := f.r.GetPipelineIncludingArchived(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return p.Version
}

func (f *boxFixture) pipelineService() *workspace.PipelineService {
	return &workspace.PipelineService{
		Workspaces: f.pipes.Workspaces, Pipelines: f.r, Mirror: f.pipes, Ownership: f.r,
		Schemas: f.schemas, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

// The version moves on a change to any column but the ones the trigger
// names, and never on a write that changes nothing.
func TestResourceVersion_MovesOnChangeOnly(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "rv-moves")
	p := f.pipeline(t, "orders")
	if p.Version == 0 {
		t.Fatal("create returned no version")
	}
	v := p.Version

	// updated_at alone, and the mirror's to-do mark: not the pipeline's state.
	p.UpdatedAt = time.Now().Add(time.Minute)
	if err := f.r.UpdatePipeline(ctx, p); err != nil {
		t.Fatal(err)
	}
	if err := f.r.MarkPipelineCredentialsRenderPending(ctx, p.ID); err != nil {
		t.Fatal(err)
	}
	if got := f.pipelineVersion(t, p.ID); got != v || p.Version != v {
		t.Fatalf("version %d (returned %d) after writes that change nothing, want %d", got, p.Version, v)
	}

	// A credential change alone, a Postgres-only field alone, the
	// box-managed credential file's blob: each moves it, and never back.
	seen := map[int64]bool{v: true}
	step := func(what string, write func() error) {
		t.Helper()
		if err := write(); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		got := f.pipelineVersion(t, p.ID)
		if seen[got] {
			t.Fatalf("%s: version %d did not move to a new value", what, got)
		}
		seen[got] = true
	}
	step("credentials", func() error {
		p.SourceCredentials = []byte(`{"connection_string":"postgres://u:other@db.example.com/app"}`)
		return f.r.UpdatePipeline(ctx, p)
	})
	step("enabled", func() error { p.Enabled = false; return f.r.UpdatePipeline(ctx, p) })
	step("external credentials", func() error { return f.r.SetPipelineCredentialsExternal(ctx, p.ID, true, "sha-1") })
	step("another commit to them", func() error { return f.r.SetPipelineCredentialsExternal(ctx, p.ID, true, "sha-2") })
	step("archive", func() error { return f.r.ArchivePipeline(ctx, p.ID, time.Now(), workspace.Precondition{}) })

	// A workflow's steps are part of it; a save of the same steps is not a
	// change.
	q := f.pipeline(t, "customers")
	w := f.workflow(t, "nightly", workspace.WorkflowStep{Kind: workspace.StepKindPipeline, PipelineID: q.ID})
	v = w.Version
	w.UpdatedAt = time.Now().Add(time.Minute)
	if err := f.r.UpdateWorkflow(ctx, w); err != nil {
		t.Fatal(err)
	}
	if w.Version != v {
		t.Fatalf("an unchanged workflow save moved the version %d → %d", v, w.Version)
	}
	r := f.pipeline(t, "refunds")
	w.Steps = append(w.Steps, workspace.WorkflowStep{Kind: workspace.StepKindPipeline, PipelineID: r.ID, Position: 1})
	if err := f.r.UpdateWorkflow(ctx, w); err != nil {
		t.Fatal(err)
	}
	if w.Version == v {
		t.Fatal("a new step did not move the workflow's version")
	}
	got, err := f.r.GetWorkflow(ctx, w.ID)
	if err != nil || got.Version != w.Version {
		t.Fatalf("read version %v (%v), the update returned %d", got, err, w.Version)
	}
}

// A resource made again under a deleted one's name never takes a version the
// old one had: an old read cannot pass for the new resource.
func TestResourceVersion_NotReusedAfterRecreate(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "rv-recreate")
	old := f.workflow(t, "nightly")
	if err := f.r.DeleteWorkflow(ctx, old.ID, workspace.IfVersion(old.Version)); err != nil {
		t.Fatal(err)
	}
	fresh := f.workflow(t, "nightly")
	if fresh.Version <= old.Version {
		t.Fatalf("recreated at version %d, the deleted one was at %d", fresh.Version, old.Version)
	}
	err := f.r.DeleteWorkflow(ctx, fresh.ID, workspace.IfVersion(old.Version))
	if conflictAt(t, err) != fresh.Version {
		t.Fatalf("conflict names %d, want %d", conflictAt(t, err), fresh.Version)
	}
}

// Every store write that takes a version refuses a stale one with the
// current version and writes nothing; without one it writes as before.
func TestResourceVersion_StaleWritesRefused(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "rv-stale")

	t.Run("pipeline", func(t *testing.T) {
		p := f.pipeline(t, "orders")
		stale := p.Version
		p.Schedule = "0 1 * * *"
		if err := f.r.UpdatePipeline(ctx, p); err != nil {
			t.Fatal(err)
		}
		cur := p.Version
		p.Schedule, p.IfVersion = "0 2 * * *", workspace.IfVersion(stale)
		if conflictAt(t, f.r.UpdatePipeline(ctx, p)) != cur {
			t.Fatal("the conflict does not carry the current version")
		}
		if got, _ := f.r.GetPipeline(ctx, p.ID); got.Schedule != "0 1 * * *" {
			t.Fatalf("a refused update wrote schedule %q", got.Schedule)
		}
		conflictAt(t, f.r.ArchivePipeline(ctx, p.ID, time.Now(), workspace.IfVersion(stale)))
		if err := f.r.ArchivePipeline(ctx, p.ID, time.Now(), workspace.IfVersion(cur)); err != nil {
			t.Fatal(err)
		}
		conflictAt(t, f.r.PurgePipeline(ctx, p.ID, workspace.IfVersion(cur)))
		if err := f.r.PurgePipeline(ctx, p.ID, workspace.IfVersion(f.pipelineVersion(t, p.ID))); err != nil {
			t.Fatal(err)
		}
		p.IfVersion = workspace.IfVersion(cur)
		if err := f.r.UpdatePipeline(ctx, p); !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("update of a purged pipeline: err = %v, want not found", err)
		}
	})

	t.Run("transformation", func(t *testing.T) {
		tr := f.transformation(t, "marts", "")
		stale := tr.Version
		tr.DBTSelector = "tag:a"
		if err := f.r.UpdateTransformation(ctx, tr); err != nil {
			t.Fatal(err)
		}
		tr.DBTSelector, tr.IfVersion = "tag:b", workspace.IfVersion(stale)
		if conflictAt(t, f.r.UpdateTransformation(ctx, tr)) != tr.Version {
			t.Fatal("the conflict does not carry the current version")
		}
		conflictAt(t, f.r.DeleteTransformation(ctx, tr.ID, workspace.IfVersion(stale)))
		if err := f.r.DeleteTransformation(ctx, tr.ID, workspace.IfVersion(tr.Version)); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("workflow", func(t *testing.T) {
		w := f.workflow(t, "hourly")
		stale := w.Version
		if _, err := f.r.SetWorkflowEnabled(ctx, w.ID, false, time.Now(), workspace.IfVersion(stale)); err != nil {
			t.Fatal(err)
		}
		_, err := f.r.SetWorkflowEnabled(ctx, w.ID, true, time.Now(), workspace.IfVersion(stale))
		conflictAt(t, err)
		w.IfVersion = workspace.IfVersion(stale)
		conflictAt(t, f.r.UpdateWorkflow(ctx, w))
		conflictAt(t, f.r.DeleteWorkflow(ctx, w.ID, workspace.IfVersion(stale)))
		if err := f.r.DeleteWorkflow(ctx, w.ID, workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("connection", func(t *testing.T) {
		c := &workspace.Connection{ID: "c1-" + f.slug, CustomerSlug: f.slug, Type: "google", Name: "finance", DisplayName: "Finance", Status: "active", Credentials: []byte(`{}`)}
		if err := f.r.CreateConnection(ctx, c); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _, _ = f.r.DB.Exec(`DELETE FROM connections WHERE customer_slug = $1`, f.slug) })
		v, err := f.r.UpdateConnectionDisplayName(ctx, f.slug, c.ID, "Finance team", workspace.IfVersion(c.Version))
		if err != nil || v == c.Version {
			t.Fatalf("rename: version %d, %v", v, err)
		}
		_, err = f.r.UpdateConnectionDisplayName(ctx, f.slug, c.ID, "Money", workspace.IfVersion(c.Version))
		if conflictAt(t, err) != v {
			t.Fatal("the conflict does not carry the current version")
		}
		conflictAt(t, f.r.DeleteConnection(ctx, f.slug, c.ID, workspace.IfVersion(c.Version)))
		// Reconnecting replaces the credentials: a change.
		if _, err := f.r.ReauthorizeConnection(ctx, f.slug, c.ID, []byte(`{"refresh_token":"new"}`), workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
		conflictAt(t, f.r.DeleteConnection(ctx, f.slug, c.ID, workspace.IfVersion(v)))
		got, _ := f.r.GetConnection(ctx, f.slug, c.ID)
		if err := f.r.DeleteConnection(ctx, f.slug, c.ID, workspace.IfVersion(got.Version)); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("warehouse", func(t *testing.T) {
		t.Cleanup(func() { _, _ = f.r.DB.Exec(`DELETE FROM warehouses WHERE customer_slug = $1`, f.slug) })
		w := core.Warehouse{ID: "w1-" + f.slug, Name: "sales", DisplayName: "Sales"}
		// No label yet is version 0, and only the first label may claim it.
		v, err := f.r.SetWarehouseLabel(ctx, f.slug, w, workspace.IfVersion(0))
		if err != nil || v == 0 {
			t.Fatalf("first label: version %d, %v", v, err)
		}
		w.DisplayName = "Sales data"
		_, err = f.r.SetWarehouseLabel(ctx, f.slug, w, workspace.IfVersion(0))
		if conflictAt(t, err) != v {
			t.Fatal("a second first label was not refused with the current version")
		}
		if _, err := f.r.SetWarehouseLabel(ctx, f.slug, w, workspace.IfVersion(v)); err != nil {
			t.Fatal(err)
		}
		_, err = f.r.SetWarehouseLabel(ctx, f.slug, core.Warehouse{ID: "w2-" + f.slug, Name: "other"}, workspace.IfVersion(v))
		if conflictAt(t, err) != 0 {
			t.Fatal("a version for a warehouse with no label was not refused at 0")
		}
		labels, _ := f.r.ListWarehouseLabels(ctx, f.slug)
		if labels[w.ID].DisplayName != "Sales data" || len(labels) != 1 {
			t.Fatalf("labels = %v", labels)
		}
	})
}

// Concurrent writers that read the same version: exactly one wins, in the
// database, also when they bypass the saves hold.
func TestResourceVersion_ConcurrentWriters(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "rv-race")
	const writers = 8

	race := func(t *testing.T, write func(i int) error, refusals ...error) {
		t.Helper()
		var wg sync.WaitGroup
		errs := make([]error, writers)
		start := make(chan struct{})
		for i := range writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				errs[i] = write(i)
			}()
		}
		close(start)
		wg.Wait()
		won := 0
		for _, err := range errs {
			switch {
			case err == nil:
				won++
			case errors.Is(err, workspace.ErrResourceChanged):
			case len(refusals) > 0 && errors.Is(err, refusals[0]):
			default:
				t.Fatalf("writer failed otherwise: %v", err)
			}
		}
		if won != 1 {
			t.Fatalf("%d writers won, want exactly 1", won)
		}
	}

	t.Run("pipeline updates", func(t *testing.T) {
		p := f.pipeline(t, "orders")
		read := p.Version
		race(t, func(i int) error {
			mine := *p
			mine.Schedule = []string{"0 1 * * *", "0 2 * * *", "0 3 * * *", "0 4 * * *", "0 5 * * *", "0 6 * * *", "0 7 * * *", "0 8 * * *"}[i]
			mine.IfVersion = workspace.IfVersion(read)
			return f.r.UpdatePipeline(ctx, &mine)
		})
	})
	t.Run("workflow update against delete", func(t *testing.T) {
		w := f.workflow(t, "nightly")
		read := w.Version
		race(t, func(i int) error {
			if i%2 == 0 {
				return f.r.DeleteWorkflow(ctx, w.ID, workspace.IfVersion(read))
			}
			mine := *w
			mine.Description = "writer"
			mine.IfVersion = workspace.IfVersion(read)
			return f.r.UpdateWorkflow(ctx, &mine)
		}, workspace.ErrWorkflowNotFound) // a writer after the delete finds it gone
	})
	t.Run("connection renames", func(t *testing.T) {
		c := &workspace.Connection{ID: "race-" + f.slug, CustomerSlug: f.slug, Type: "google", Name: "race", DisplayName: "Race", Status: "active", Credentials: []byte(`{}`)}
		if err := f.r.CreateConnection(ctx, c); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _, _ = f.r.DB.Exec(`DELETE FROM connections WHERE customer_slug = $1`, f.slug) })
		race(t, func(i int) error {
			_, err := f.r.UpdateConnectionDisplayName(ctx, f.slug, c.ID, "Race "+strings.Repeat("x", i+1), workspace.IfVersion(c.Version))
			return err
		})
	})
	t.Run("first warehouse labels", func(t *testing.T) {
		t.Cleanup(func() { _, _ = f.r.DB.Exec(`DELETE FROM warehouses WHERE customer_slug = $1`, f.slug) })
		race(t, func(i int) error {
			_, err := f.r.SetWarehouseLabel(ctx, f.slug,
				core.Warehouse{ID: "wr-" + f.slug, Name: "sales", DisplayName: "Sales " + strings.Repeat("x", i+1)}, workspace.IfVersion(0))
			return err
		})
	})
}

// Through the service: a stale API save is refused before anything reaches
// git; a git edit adopted by the sweep moves the version, a sweep with no
// edit moves nothing, and a commit to a box-managed credential file moves it.
func TestResourceVersion_APIAndGit(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "rv-git")
	orders := f.pipeline(t, "orders")
	f.pipeline(t, "customers")
	f.pipes.Ownership = f.r
	f.render(t)
	svc := f.pipelineService()
	caller := core.UserID("user-1")

	read := f.pipelineVersion(t, orders.ID)
	f.sweep(t)
	if got := f.pipelineVersion(t, orders.ID); got != read {
		t.Fatalf("a sweep with nothing to adopt moved the version %d → %d", read, got)
	}

	before := f.git.repo("pipelines")["pipelines/orders.yaml"]
	f.edit(t, "pipelines", "pipelines/orders.yaml", "enabled: true", "enabled: false")
	f.sweep(t)
	adopted := f.pipelineVersion(t, orders.ID)
	if adopted == read {
		t.Fatal("an adopted git edit did not move the version")
	}

	// The Console read before the push: its save is refused, and nothing
	// is written to the database or the repository.
	stale := *orders
	stale.IfVersion = workspace.IfVersion(read)
	stale.Schedule = "0 3 * * *"
	stale.SourceCredentials = nil
	_, err := svc.UpdatePipeline(ctx, caller, &stale)
	if conflictAt(t, err) != adopted {
		t.Fatalf("conflict names %d, want %d", conflictAt(t, err), adopted)
	}
	if f.git.repo("pipelines")["pipelines/orders.yaml"] == before {
		t.Fatal("the adopted edit is gone from the repo")
	}
	if strings.Contains(f.git.repo("pipelines")["pipelines/orders.yaml"], "0 3 * * *") {
		t.Fatal("a refused save reached the repo")
	}
	if err := svc.DeletePipeline(ctx, caller, orders.ID, workspace.IfVersion(read)); !errors.Is(err, workspace.ErrResourceChanged) {
		t.Fatalf("stale delete: err = %v", err)
	}

	// With the version it read the save goes through, and returns the
	// version it left the pipeline at.
	fresh, err := f.r.GetPipeline(ctx, orders.ID)
	if err != nil {
		t.Fatal(err)
	}
	fresh.IfVersion = workspace.IfVersion(adopted)
	fresh.Schedule = "0 3 * * *"
	fresh.SourceCredentials = nil
	saved, err := svc.UpdatePipeline(ctx, caller, fresh)
	if err != nil {
		t.Fatal(err)
	}
	if got := f.pipelineVersion(t, orders.ID); saved.Version != got || got == adopted {
		t.Fatalf("save returned version %d, the row is at %d (was %d)", saved.Version, got, adopted)
	}

	// Box-managed credentials: every new commit to the file moves it.
	if err := f.r.SetPipelineCredentialsExternal(ctx, orders.ID, true, ""); err != nil {
		t.Fatal(err)
	}
	v := f.pipelineVersion(t, orders.ID)
	f.git.repo("pipelines")["pipelines/orders.credentials.age"] = "-----BEGIN AGE ENCRYPTED FILE-----\none\n"
	f.sweep(t)
	v1 := f.pipelineVersion(t, orders.ID)
	if v1 == v {
		t.Fatal("a commit to a box-managed credential file did not move the version")
	}
	f.sweep(t)
	if got := f.pipelineVersion(t, orders.ID); got != v1 {
		t.Fatal("a sweep with no new credential commit moved the version")
	}
	f.git.repo("pipelines")["pipelines/orders.credentials.age"] = "-----BEGIN AGE ENCRYPTED FILE-----\ntwo\n"
	f.sweep(t)
	if got := f.pipelineVersion(t, orders.ID); got == v1 {
		t.Fatal("a second commit to the credential file did not move the version")
	}
}
