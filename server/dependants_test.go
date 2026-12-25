package server

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	transformationv1 "github.com/fairtier/workspace-api/proto/transformation/v1"
	"github.com/fairtier/workspace-api/workspace"
)

var nightlyDependant = workspace.Dependant{Kind: workspace.DependantWorkflow, ID: "w1", Slug: "nightly", DisplayName: "Nightly"}

// dependantsPipelineRepo serves archivedRepo's pipelines, and nightly as what
// names the live one.
type dependantsPipelineRepo struct{ archivedRepo }

func (dependantsPipelineRepo) PipelineDependants(_ context.Context, id workspace.PipelineID) ([]workspace.Dependant, error) {
	if id == "live-1" {
		return []workspace.Dependant{nightlyDependant}, nil
	}
	return nil, nil
}

type dependantsTransformationRepo struct {
	workspace.TransformationRepository
	t workspace.Transformation
}

func (r dependantsTransformationRepo) GetTransformation(_ context.Context, id workspace.TransformationID) (*workspace.Transformation, error) {
	if id != r.t.ID {
		return nil, workspace.ErrTransformationNotFound
	}
	t := r.t
	return &t, nil
}

func (dependantsTransformationRepo) TransformationDependants(context.Context, workspace.TransformationID) ([]workspace.Dependant, error) {
	return []workspace.Dependant{nightlyDependant}, nil
}

// ListPipelineDependants and ListTransformationDependants answer the
// repository's dependants on the wire, for the caller's workspace only.
func TestListDependants(t *testing.T) {
	at := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	resolver := &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme"}}
	pipelines := &PipelineServer{Service: &workspace.PipelineService{
		Workspaces: resolver,
		Pipelines: dependantsPipelineRepo{archivedRepo{
			live:     workspace.Pipeline{ID: "live-1", CustomerSlug: "acme", Name: "orders"},
			archived: workspace.Pipeline{ID: "gone-1", CustomerSlug: "acme", Name: "orders", ArchivedAt: &at},
		}},
	}}
	transformations := &TransformationServer{Service: &workspace.TransformationService{
		Workspaces:      resolver,
		Transformations: dependantsTransformationRepo{t: workspace.Transformation{ID: "t1", CustomerSlug: "acme"}},
	}}
	others := &TransformationServer{Service: &workspace.TransformationService{
		Workspaces:      resolver,
		Transformations: dependantsTransformationRepo{t: workspace.Transformation{ID: "t1", CustomerSlug: "other"}},
	}}
	ctx := core.ContextWithUserID(context.Background(), "user-1")
	wantNightly := func(t *testing.T, got []*pipelinev1.Dependant) {
		t.Helper()
		if len(got) != 1 || got[0].Kind != "workflow" || got[0].Id != "w1" || got[0].Slug != "nightly" || got[0].DisplayName != "Nightly" {
			t.Fatalf("dependants = %v, want nightly", got)
		}
	}

	resp, err := pipelines.ListPipelineDependants(ctx, connect.NewRequest(&pipelinev1.ListPipelineDependantsRequest{Id: "live-1"}))
	if err != nil {
		t.Fatal(err)
	}
	wantNightly(t, resp.Msg.Dependants)

	resp, err = pipelines.ListPipelineDependants(ctx, connect.NewRequest(&pipelinev1.ListPipelineDependantsRequest{Id: "gone-1"}))
	if err != nil || len(resp.Msg.Dependants) != 0 {
		t.Fatalf("archived pipeline: %v, %v; want none", resp, err)
	}
	if _, err := pipelines.ListPipelineDependants(ctx, connect.NewRequest(&pipelinev1.ListPipelineDependantsRequest{})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("without an id: %v", err)
	}
	if _, err := pipelines.ListPipelineDependants(context.Background(), connect.NewRequest(&pipelinev1.ListPipelineDependantsRequest{Id: "live-1"})); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("unauthenticated: %v", err)
	}

	tresp, err := transformations.ListTransformationDependants(ctx, connect.NewRequest(&transformationv1.ListTransformationDependantsRequest{Id: "t1"}))
	if err != nil {
		t.Fatal(err)
	}
	wantNightly(t, tresp.Msg.Dependants)
	if _, err := others.ListTransformationDependants(ctx, connect.NewRequest(&transformationv1.ListTransformationDependantsRequest{Id: "t1"})); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("another workspace's transformation: %v", err)
	}
}
