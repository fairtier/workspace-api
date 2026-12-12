package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fairtier/workspace-api/workspace"
)

func TestTransformationStore_GetPendingTransformationRun(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()

	if run, err := fx.repo.GetPendingTransformationRun(ctx, fx.tr); err != nil || run != nil {
		t.Fatalf("no runs: run %+v, err %v", run, err)
	}
	now := time.Now()
	for i, status := range []string{"success", "pending", "pending"} {
		run := &workspace.TransformationRun{TransformationID: fx.tr, Status: status, CreatedAt: now.Add(time.Duration(i) * time.Second)}
		if err := fx.repo.CreateTransformationRun(ctx, run); err != nil {
			t.Fatalf("create run: %v", err)
		}
	}
	run, err := fx.repo.GetPendingTransformationRun(ctx, fx.tr)
	if err != nil || run == nil || run.Status != "pending" || !run.CreatedAt.Equal(now.Add(time.Second).Truncate(time.Microsecond)) {
		t.Fatalf("oldest pending: run %+v, err %v", run, err)
	}
}

func TestTransformationStore_Schemas(t *testing.T) {
	fx := newWorkflowDBFixture(t)
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = fx.repo.DB.Exec(`DELETE FROM transformation_schema_imports WHERE customer_slug = $1`, fx.slug)
	})

	got, err := fx.repo.GetTransformation(ctx, fx.tr)
	if err != nil || got.Schemas != nil {
		t.Fatalf("new row: schemas %v, err %v; want none", got.Schemas, err)
	}
	got.Schemas = []string{"marts", "staging"}
	if err := fx.repo.UpdateTransformation(ctx, got); err != nil {
		t.Fatal(err)
	}
	got, err = fx.repo.GetTransformation(ctx, fx.tr)
	if err != nil || len(got.Schemas) != 2 || got.Schemas[0] != "marts" || got.Schemas[1] != "staging" {
		t.Fatalf("after update: %v, %v", got.Schemas, err)
	}
	list, err := fx.repo.ListTransformationsByCustomer(ctx, fx.slug)
	if err != nil || len(list) != 1 || len(list[0].Schemas) != 2 {
		t.Fatalf("list: %+v, %v", list, err)
	}

	imported := &workspace.Transformation{ID: workspace.TransformationID(uuid.NewString()), CustomerSlug: fx.slug, Name: "imported", RepoRef: "main", Schemas: []string{"x"}, CreatedAt: time.Now(), UpdatedAt: time.Now()}
	if err := fx.repo.ImportTransformation(ctx, imported); err != nil {
		t.Fatal(err)
	}
	if got, err := fx.repo.GetTransformation(ctx, imported.ID); err != nil || len(got.Schemas) != 1 || got.Schemas[0] != "x" {
		t.Fatalf("imported: %+v, %v", got, err)
	}

	if done, err := fx.repo.TransformationSchemaImportDone(ctx, fx.slug); err != nil || done {
		t.Fatalf("import done before: %v, %v", done, err)
	}
	for range 2 {
		if err := fx.repo.MarkTransformationSchemaImportDone(ctx, fx.slug); err != nil {
			t.Fatal(err)
		}
	}
	if done, err := fx.repo.TransformationSchemaImportDone(ctx, fx.slug); err != nil || !done {
		t.Fatalf("import done after: %v, %v", done, err)
	}
}
