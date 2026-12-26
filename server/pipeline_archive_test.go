package server

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// archivedRepo serves one live and one archived pipeline.
type archivedRepo struct {
	workspace.PipelineRepository
	live, archived workspace.Pipeline
}

func (r archivedRepo) ListPipelinesByCustomer(context.Context, string) ([]workspace.Pipeline, error) {
	return []workspace.Pipeline{r.live}, nil
}

func (r archivedRepo) ListArchivedPipelinesByCustomer(context.Context, string) ([]workspace.Pipeline, error) {
	return []workspace.Pipeline{r.archived}, nil
}

func (r archivedRepo) GetPipelineIncludingArchived(_ context.Context, id workspace.PipelineID) (*workspace.Pipeline, error) {
	for _, p := range []workspace.Pipeline{r.live, r.archived} {
		if p.ID == id {
			return &p, nil
		}
	}
	return nil, workspace.ErrPipelineNotFound
}

func TestPipelineServer_Archive(t *testing.T) {
	at := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	repo := archivedRepo{
		live:     workspace.Pipeline{ID: "live-1", CustomerSlug: "acme", Name: "orders"},
		archived: workspace.Pipeline{ID: "gone-1", CustomerSlug: "acme", Name: "orders", ArchivedAt: &at},
	}
	srv := &PipelineServer{Service: &workspace.PipelineService{
		Workspaces: &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme"}},
		Pipelines:  repo,
		Members:    &workspace.StaticMemberDirectory{Members: []workspace.Member{{Subject: "user-1"}}},
	}}
	ctx := core.ContextWithUserID(context.Background(), "user-1")

	live, err := srv.ListPipelines(ctx, connect.NewRequest(&pipelinev1.ListPipelinesRequest{}))
	if err != nil || len(live.Msg.Pipelines) != 1 || live.Msg.Pipelines[0].Id != "live-1" || live.Msg.Pipelines[0].ArchivedAt != "" {
		t.Fatalf("live list: %+v, %v", live, err)
	}
	gone, err := srv.ListPipelines(ctx, connect.NewRequest(&pipelinev1.ListPipelinesRequest{Archived: true}))
	if err != nil || len(gone.Msg.Pipelines) != 1 || gone.Msg.Pipelines[0].ArchivedAt != "2026-12-25T10:00:00Z" {
		t.Fatalf("archived list: %+v, %v", gone, err)
	}

	_, err = srv.PurgePipeline(ctx, connect.NewRequest(&pipelinev1.PurgePipelineRequest{Id: "gone-1", ExpectedVersion: "0"}))
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("purge by a member: %v", err)
	}
	_, err = srv.PurgePipeline(ctx, connect.NewRequest(&pipelinev1.PurgePipelineRequest{ExpectedVersion: "0"}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("purge without an id: %v", err)
	}
}
