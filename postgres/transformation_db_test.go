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
		_, _ = fx.repo.DB.Exec(`DELETE FROM transformation_namespaces WHERE customer_slug = $1`, fx.slug)
		_, _ = fx.repo.DB.Exec(`DELETE FROM transformation_import_closed WHERE customer_slug = $1`, fx.slug)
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

	if got, err := fx.repo.ReservedTransformationNamespaces(ctx, fx.slug); err != nil || len(got) != 0 {
		t.Fatalf("reserved before: %v, %v", got, err)
	}
	for _, id := range []string{"id-1", "id-2"} {
		if err := fx.repo.ReserveTransformationNamespace(ctx, fx.slug, "Marts", id); err != nil {
			t.Fatal(err)
		}
	}
	if err := fx.repo.ReserveTransformationNamespace(ctx, fx.slug, "staging", "id-3"); err != nil {
		t.Fatal(err)
	}
	reserved, err := fx.repo.ReservedTransformationNamespaces(ctx, fx.slug)
	if err != nil || len(reserved) != 2 || reserved["marts"] != "id-2" || reserved["staging"] != "id-3" {
		t.Fatalf("reserved after: %v, %v", reserved, err)
	}

	if closed, err := fx.repo.TransformationImportClosed(ctx, fx.slug); err != nil || closed {
		t.Fatalf("closed before: %v, %v", closed, err)
	}
	for range 2 {
		if err := fx.repo.CloseTransformationImport(ctx, fx.slug); err != nil {
			t.Fatal(err)
		}
	}
	if closed, err := fx.repo.TransformationImportClosed(ctx, fx.slug); err != nil || !closed {
		t.Fatalf("closed after: %v, %v", closed, err)
	}
}
