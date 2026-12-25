package postgres

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// Gated on TEST_DATABASE_URL like the other DB tests. Migration 000017: a
// delete archives, the name is free again, the dlt_name stays reserved, and
// only a purge removes the row.
func TestPipelineArchive(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	r := &Repository{DB: db}
	ctx := context.Background()
	slug := fmt.Sprintf("archive-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM workflows WHERE customer_slug = $1`, slug)
		_, _ = db.Exec(`DELETE FROM transformations WHERE customer_slug = $1`, slug)
		_, _ = db.Exec(`DELETE FROM pipelines WHERE customer_slug = $1`, slug)
	})
	create := func(t *testing.T, name, display string) *workspace.Pipeline {
		t.Helper()
		now := time.Now()
		p := &workspace.Pipeline{CustomerSlug: slug, Name: name, DisplayName: display, SourceType: "rest_api", SourceConfig: []byte(`{}`), SourceCredentials: []byte(`{"secrets":{}}`), DatasetName: "raw", Enabled: true, CreatedAt: now, UpdatedAt: now}
		if err := r.CreatePipeline(ctx, p); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		return p
	}

	orders := create(t, "orders", "Orders")
	if err := r.CreatePipelineRun(ctx, &workspace.PipelineRun{PipelineID: orders.ID, Status: "success"}); err != nil {
		t.Fatal(err)
	}
	pending := &workspace.PipelineRun{PipelineID: orders.ID, Status: "pending", CreatedAt: time.Now().Add(time.Second)}
	if err := r.CreatePipelineRun(ctx, pending); err != nil {
		t.Fatal(err)
	}
	tr := &workspace.Transformation{CustomerSlug: slug, Name: "marts", RepoRef: "main", TriggerAfterPipelineID: orders.ID, CreatedAt: time.Now(), UpdatedAt: time.Now()}
	if err := r.CreateTransformation(ctx, tr); err != nil {
		t.Fatal(err)
	}
	w := &workspace.Workflow{
		CustomerSlug: slug, Name: "nightly", Enabled: true, CreatedAt: time.Now(), UpdatedAt: time.Now(),
		Steps: []workspace.WorkflowStep{workspace.NewWorkflowStep(workspace.StepKindPipeline, string(orders.ID))},
	}
	if err := r.CreateWorkflow(ctx, w); err != nil {
		t.Fatal(err)
	}
	if err := r.UpsertPipelineDefinitionRender(ctx, &workspace.PipelineDefinitionRender{PipelineID: orders.ID, Path: "pipelines/orders.yaml", BlobSHA: "abc"}); err != nil {
		t.Fatal(err)
	}
	if err := r.UpsertPipelineCredentialRender(ctx, &workspace.PipelineCredentialRender{PipelineID: orders.ID, Fingerprint: "fp", BlobSHA: "def"}); err != nil {
		t.Fatal(err)
	}

	t.Run("archive refuses a pipeline something still names", func(t *testing.T) {
		err := r.ArchivePipeline(ctx, orders.ID, time.Now(), workspace.Precondition{})
		var inUse *workspace.ErrInUse
		if !errors.As(err, &inUse) || !errors.Is(err, workspace.ErrResourceInUse) {
			t.Fatalf("archive of a referenced pipeline: err = %v", err)
		}
		if want := "used by workflow nightly and transformation marts; remove it there first"; err.Error() != want {
			t.Errorf("message = %q, want %q", err, want)
		}
		if _, err := r.GetPipeline(ctx, orders.ID); err != nil {
			t.Fatalf("the refused archive changed the row: %v", err)
		}
		runs, _ := r.ListRecentRuns(ctx, orders.ID, 10)
		for _, run := range runs {
			if run.ID == pending.ID && run.Status != "pending" {
				t.Errorf("the refused archive failed the pending run: %q", run.Status)
			}
		}
		// Remove the references, as a user would, and the archive goes
		// through.
		tr.TriggerAfterPipelineID = ""
		if err := r.UpdateTransformation(ctx, tr); err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, `DELETE FROM workflow_steps WHERE workflow_id = $1`, w.ID); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("archive keeps the row and its history, and hides it from everything live", func(t *testing.T) {
		if err := r.ArchivePipeline(ctx, orders.ID, time.Now(), workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
		if err := r.ArchivePipeline(ctx, orders.ID, time.Now(), workspace.Precondition{}); !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("archive twice: err = %v", err)
		}
		got, err := r.GetPipelineIncludingArchived(ctx, orders.ID)
		if err != nil || got.ArchivedAt == nil || got.Name != "orders" || got.DltName != orders.DltName {
			t.Fatalf("archived row: %+v, %v", got, err)
		}
		if _, err := r.GetPipeline(ctx, orders.ID); !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("GetPipeline of an archived pipeline: err = %v", err)
		}
		if _, err := r.GetPipelineByName(ctx, slug, "orders"); !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("GetPipelineByName of an archived pipeline: err = %v", err)
		}
		if err := r.UpdatePipeline(ctx, got); !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("update of an archived pipeline: err = %v", err)
		}
		// A trigger racing the archive can't queue a run that would stay
		// pending for good; a worker's report of a run it had started is
		// still recorded.
		if err := r.CreatePipelineRun(ctx, &workspace.PipelineRun{PipelineID: orders.ID, Status: "pending"}); !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("pending run for an archived pipeline: err = %v", err)
		}
		if err := r.CreatePipelineRun(ctx, &workspace.PipelineRun{PipelineID: orders.ID, Status: "success"}); err != nil {
			t.Fatal(err)
		}
		live, _ := r.ListPipelinesByCustomer(ctx, slug)
		enabled, _ := r.GetEnabledPipelines(ctx, slug)
		creds, _ := r.ListPipelineCredentialsByCustomer(ctx, slug)
		if len(live) != 0 || len(enabled) != 0 || len(creds) != 0 {
			t.Fatalf("live %d, served to the worker %d, rendered credentials %d; want none", len(live), len(enabled), len(creds))
		}
		archived, err := r.ListArchivedPipelinesByCustomer(ctx, slug)
		if err != nil || len(archived) != 1 || archived[0].ID != orders.ID || archived[0].ArchivedAt == nil {
			t.Fatalf("archived list: %+v, %v", archived, err)
		}

		runs, err := r.ListRecentRuns(ctx, orders.ID, 10)
		if err != nil || len(runs) != 3 {
			t.Fatalf("run history: %+v, %v", runs, err)
		}
		_, _ = db.ExecContext(ctx, `DELETE FROM pipeline_runs WHERE pipeline_id = $1 AND status = 'pending'`, orders.ID)
		for _, run := range runs {
			if run.ID == pending.ID && (run.Status != "failed" || run.ErrorMessage != archivedRunMessage) {
				t.Errorf("pending run left as %q (%q)", run.Status, run.ErrorMessage)
			}
		}

		// Nothing may name it while it is archived.
		tr.TriggerAfterPipelineID = orders.ID
		if err := r.UpdateTransformation(ctx, tr); err == nil {
			t.Error("a transformation was chained after an archived pipeline")
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO workflow_steps (workflow_id, position, kind, pipeline_id) VALUES ($1, 0, 'pipeline', $2)`, w.ID, orders.ID); err == nil {
			t.Error("a workflow step names an archived pipeline")
		}
		tr.TriggerAfterPipelineID = ""
		defs, _ := r.GetPipelineDefinitionRenders(ctx, slug)
		credRenders, _ := r.GetPipelineCredentialRenders(ctx, slug)
		if len(defs) != 0 || len(credRenders) != 0 {
			t.Errorf("render bookkeeping kept: %+v %+v", defs, credRenders)
		}
	})

	var fresh *workspace.Pipeline
	t.Run("the name and display name are free, with fresh load state", func(t *testing.T) {
		fresh = create(t, "orders", "Orders")
		if fresh.ID == orders.ID || fresh.DltName == orders.DltName || fresh.DltName != workspace.IDDltName(fresh.ID) {
			t.Fatalf("archived %s/%s, new %s/%s", orders.ID, orders.DltName, fresh.ID, fresh.DltName)
		}
		runs, _ := r.ListRecentRuns(ctx, fresh.ID, 10)
		if len(runs) != 0 {
			t.Fatalf("a new pipeline under an archived one's name inherits its runs: %+v", runs)
		}
		got, err := r.GetPipelineByName(ctx, slug, "orders")
		if err != nil || got.ID != fresh.ID {
			t.Fatalf("by name: %+v, %v", got, err)
		}
	})

	t.Run("the dlt_name stays reserved", func(t *testing.T) {
		p := &workspace.Pipeline{CustomerSlug: slug, Name: "copy", DisplayName: "Copy", DltName: orders.DltName, SourceType: "rest_api", SourceConfig: []byte(`{}`), DatasetName: "raw", CreatedAt: time.Now(), UpdatedAt: time.Now()}
		if err := r.ImportPipeline(ctx, p); !errors.Is(err, workspace.ErrPipelineAlreadyExists) {
			t.Fatalf("import under an archived dlt_name: err = %v", err)
		}
	})

	t.Run("un-archive refuses a name a live pipeline has, then takes another", func(t *testing.T) {
		back, _ := r.GetPipelineIncludingArchived(ctx, orders.ID)
		back.UpdatedAt = time.Now()
		if err := r.UnarchivePipeline(ctx, back); !errors.Is(err, workspace.ErrPipelineAlreadyExists) {
			t.Fatalf("un-archive onto a live name: err = %v", err)
		}
		back.Name, back.DisplayName, back.Schedule = "orders-old", "Orders (old)", "0 5 * * *"
		if err := r.UnarchivePipeline(ctx, back); err != nil {
			t.Fatal(err)
		}
		got, err := r.GetPipeline(ctx, orders.ID)
		if err != nil || got.Name != "orders-old" || got.DltName != orders.DltName || got.Schedule != "0 5 * * *" || got.ArchivedAt != nil {
			t.Fatalf("un-archived: %+v, %v", got, err)
		}
		runs, _ := r.ListRecentRuns(ctx, orders.ID, 10)
		if len(runs) != 3 {
			t.Fatalf("history lost: %+v", runs)
		}
		if err := r.UnarchivePipeline(ctx, back); !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("un-archive a live pipeline: err = %v", err)
		}
	})

	t.Run("a live pipeline's name is still fixed", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `UPDATE pipelines SET name = 'renamed' WHERE id = $1`, orders.ID); err == nil {
			t.Fatal("renamed a live pipeline")
		}
	})

	t.Run("move renames a live pipeline and keeps the rest", func(t *testing.T) {
		moved, _ := r.GetPipeline(ctx, orders.ID)
		moved.Name, moved.UpdatedAt = "orders-archive", time.Now()
		if err := r.MovePipeline(ctx, moved); err != nil {
			t.Fatal(err)
		}
		got, err := r.GetPipeline(ctx, orders.ID)
		if err != nil || got.Name != "orders-archive" || got.DltName != orders.DltName {
			t.Fatalf("moved: %+v, %v", got, err)
		}
		moved.Name = "orders"
		if err := r.MovePipeline(ctx, moved); !errors.Is(err, workspace.ErrPipelineAlreadyExists) {
			t.Fatalf("move onto a live name: err = %v", err)
		}
		if got, _ := r.GetPipeline(ctx, orders.ID); got == nil || got.Name != "orders-archive" {
			t.Fatalf("a refused move left %+v", got)
		}
	})

	t.Run("purge removes only an archived pipeline, history and dlt_name with it", func(t *testing.T) {
		if err := r.PurgePipeline(ctx, orders.ID, workspace.Precondition{}); !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("purge of a live pipeline: err = %v", err)
		}
		if err := r.ArchivePipeline(ctx, orders.ID, time.Now(), workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
		if err := r.PurgePipeline(ctx, orders.ID, workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
		if _, err := r.GetPipelineIncludingArchived(ctx, orders.ID); !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("purged row: err = %v", err)
		}
		var n int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM pipeline_runs WHERE pipeline_id = $1`, orders.ID).Scan(&n); err != nil || n != 0 {
			t.Fatalf("runs after purge: %d, %v", n, err)
		}
		p := &workspace.Pipeline{CustomerSlug: slug, Name: "copy", DisplayName: "Copy", DltName: orders.DltName, SourceType: "rest_api", SourceConfig: []byte(`{}`), DatasetName: "raw", CreatedAt: time.Now(), UpdatedAt: time.Now()}
		if err := r.ImportPipeline(ctx, p); err != nil {
			t.Fatalf("the purged dlt_name is still taken: %v", err)
		}
	})

	t.Run("a trigger racing the archive waits for it, then queues nothing", func(t *testing.T) {
		racer := create(t, "racer", "Racer")
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE pipelines SET archived_at = now() WHERE id = $1`, racer.ID); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			done <- r.CreatePipelineRun(ctx, &workspace.PipelineRun{PipelineID: racer.ID, Status: "pending"})
		}()
		select {
		case err := <-done:
			t.Fatalf("the insert did not wait for the archive: %v", err)
		case <-time.After(200 * time.Millisecond):
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if err := <-done; !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("pending run queued after the archive committed: err = %v", err)
		}
	})

	t.Run("a reference racing the archive waits for it, then is refused", func(t *testing.T) {
		target := create(t, "target", "Target")
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		// The archive's first step: lock the row, then read its references.
		if _, err := tx.ExecContext(ctx, `SELECT id FROM pipelines WHERE id = $1 FOR UPDATE`, target.ID); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			_, err := db.ExecContext(ctx, `INSERT INTO workflow_steps (workflow_id, position, kind, pipeline_id) VALUES ($1, 0, 'pipeline', $2)`, w.ID, target.ID)
			done <- err
		}()
		select {
		case err := <-done:
			t.Fatalf("the step did not wait for the archive: %v", err)
		case <-time.After(200 * time.Millisecond):
		}
		if _, err := tx.ExecContext(ctx, `UPDATE pipelines SET archived_at = now() WHERE id = $1`, target.ID); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err == nil {
			t.Fatal("a step was added to a pipeline archived concurrently")
		}
	})

	t.Run("rolling back below 000017 deletes archived rows", func(t *testing.T) {
		if err := r.ArchivePipeline(ctx, fresh.ID, time.Now(), workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
		twin := create(t, "orders", "Orders")
		migrateTo(t, db, 16)
		t.Cleanup(func() {
			if err := Migrate(db); err != nil {
				t.Errorf("migrate back up: %v", err)
			}
		})
		var n int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM pipelines WHERE id = $1`, fresh.ID).Scan(&n); err != nil || n != 0 {
			t.Fatalf("archived row after the down migration: %d, %v", n, err)
		}
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM pipelines WHERE id = $1`, twin.ID).Scan(&n); err != nil || n != 1 {
			t.Fatalf("live row after the down migration: %d, %v", n, err)
		}
	})
}
