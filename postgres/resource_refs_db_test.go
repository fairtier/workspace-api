package postgres

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// Gated on TEST_DATABASE_URL like the other DB tests. What still names a
// pipeline or a transformation is read by one query, whether a delete is
// refused (the *ErrInUse it returns) or a client asks beforehand
// (PipelineDependants / TransformationDependants): both answer the same
// dependants, by id, slug and display name, each once, sorted by kind and
// slug.
func TestResourceDependants(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	r := &Repository{DB: db}
	ctx := context.Background()
	slug := fmt.Sprintf("refs-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM workflows WHERE customer_slug = $1`, slug)
		_, _ = db.Exec(`DELETE FROM transformations WHERE customer_slug = $1`, slug)
		_, _ = db.Exec(`DELETE FROM pipelines WHERE customer_slug = $1`, slug)
	})
	now := time.Now()

	orders := &workspace.Pipeline{CustomerSlug: slug, Name: "orders", DisplayName: "Orders", SourceType: "rest_api", SourceConfig: []byte(`{}`), SourceCredentials: []byte(`{"secrets":{}}`), DatasetName: "raw", Enabled: true, CreatedAt: now, UpdatedAt: now}
	if err := r.CreatePipeline(ctx, orders); err != nil {
		t.Fatal(err)
	}
	marts := &workspace.Transformation{CustomerSlug: slug, Name: "marts", DisplayName: "Sales marts", RepoRef: "main", TriggerAfterPipelineID: orders.ID, CreatedAt: now, UpdatedAt: now}
	if err := r.CreateTransformation(ctx, marts); err != nil {
		t.Fatal(err)
	}
	// Two workflows, created out of slug order; "nightly" runs the pipeline
	// and the transformation, "adhoc" the pipeline only.
	nightly := &workspace.Workflow{
		CustomerSlug: slug, Name: "nightly", DisplayName: "Nightly load", Enabled: true, CreatedAt: now, UpdatedAt: now,
		Steps: []workspace.WorkflowStep{
			workspace.NewWorkflowStep(workspace.StepKindPipeline, string(orders.ID)),
			workspace.NewWorkflowStep(workspace.StepKindTransformation, string(marts.ID)),
		},
	}
	adhoc := &workspace.Workflow{
		CustomerSlug: slug, Name: "adhoc", DisplayName: "Ad hoc", Enabled: true, CreatedAt: now, UpdatedAt: now,
		Steps: []workspace.WorkflowStep{workspace.NewWorkflowStep(workspace.StepKindPipeline, string(orders.ID))},
	}
	for _, w := range []*workspace.Workflow{nightly, adhoc} {
		for i := range w.Steps {
			w.Steps[i].Position = i + 1
		}
		if err := r.CreateWorkflow(ctx, w); err != nil {
			t.Fatal(err)
		}
	}

	wantPipeline := []workspace.Dependant{
		{Kind: workspace.DependantTransformation, ID: string(marts.ID), Slug: "marts", DisplayName: "Sales marts"},
		{Kind: workspace.DependantWorkflow, ID: string(adhoc.ID), Slug: "adhoc", DisplayName: "Ad hoc"},
		{Kind: workspace.DependantWorkflow, ID: string(nightly.ID), Slug: "nightly", DisplayName: "Nightly load"},
	}
	wantTransformation := []workspace.Dependant{
		{Kind: workspace.DependantWorkflow, ID: string(nightly.ID), Slug: "nightly", DisplayName: "Nightly load"},
	}

	t.Run("the read and the refused delete answer the same", func(t *testing.T) {
		got, err := r.PipelineDependants(ctx, orders.ID)
		if err != nil || !reflect.DeepEqual(got, wantPipeline) {
			t.Fatalf("PipelineDependants = %+v, %v; want %+v", got, err, wantPipeline)
		}
		var inUse *workspace.ErrInUse
		if err := r.ArchivePipeline(ctx, orders.ID, time.Now(), workspace.Precondition{}); !errors.As(err, &inUse) || !reflect.DeepEqual(inUse.Dependants, wantPipeline) {
			t.Fatalf("ArchivePipeline = %v (%+v); want the dependants %+v", err, inUse, wantPipeline)
		}
		if want := "used by workflows adhoc, nightly and transformation marts; remove it there first"; inUse.Error() != want {
			t.Errorf("message = %q, want %q", inUse.Error(), want)
		}

		got, err = r.TransformationDependants(ctx, marts.ID)
		if err != nil || !reflect.DeepEqual(got, wantTransformation) {
			t.Fatalf("TransformationDependants = %+v, %v; want %+v", got, err, wantTransformation)
		}
		inUse = nil
		if err := r.DeleteTransformation(ctx, marts.ID, workspace.Precondition{}); !errors.As(err, &inUse) || !reflect.DeepEqual(inUse.Dependants, wantTransformation) {
			t.Fatalf("DeleteTransformation = %v (%+v); want the dependants %+v", err, inUse, wantTransformation)
		}
	})

	t.Run("nothing names it once the references are gone", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `DELETE FROM workflow_steps WHERE workflow_id IN ($1, $2)`, nightly.ID, adhoc.ID); err != nil {
			t.Fatal(err)
		}
		if got, err := r.TransformationDependants(ctx, marts.ID); err != nil || len(got) != 0 {
			t.Fatalf("TransformationDependants = %+v, %v; want none", got, err)
		}
		if err := r.DeleteTransformation(ctx, marts.ID, workspace.Precondition{}); err != nil {
			t.Fatalf("DeleteTransformation with nothing naming it: %v", err)
		}
		if got, err := r.PipelineDependants(ctx, orders.ID); err != nil || len(got) != 0 {
			t.Fatalf("PipelineDependants = %+v, %v; want none", got, err)
		}
		if err := r.ArchivePipeline(ctx, orders.ID, time.Now(), workspace.Precondition{}); err != nil {
			t.Fatalf("ArchivePipeline with nothing naming it: %v", err)
		}
	})
}
