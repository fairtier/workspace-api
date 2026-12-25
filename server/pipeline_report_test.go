package server

import (
	"context"
	"testing"

	"connectrpc.com/connect"

	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// reportRepo answers a dlt_name lookup and records the runs a report makes.
type reportRepo struct {
	workspace.PipelineRepository // panic on unused methods
	byDltName                    map[string]workspace.Pipeline
	created                      []workspace.PipelineRun
}

func (r *reportRepo) GetPipelineByDltName(_ context.Context, slug, dltName string) (*workspace.Pipeline, error) {
	p, ok := r.byDltName[dltName]
	if !ok || p.CustomerSlug != slug {
		return nil, workspace.ErrPipelineNotFound
	}
	return &p, nil
}

func (r *reportRepo) CreatePipelineRun(_ context.Context, run *workspace.PipelineRun) error {
	r.created = append(r.created, *run)
	return nil
}

// The handler passes dlt_name through, and refuses a report that names its
// pipeline by slug alone.
func TestReportPipelineRun_NamesThePipelineByDltName(t *testing.T) {
	repo := &reportRepo{byDltName: map[string]workspace.Pipeline{
		"orders_state": {ID: "5f5cf1cd-4b0e-4a3f-9a1e-1f6a4a1a0001", CustomerSlug: "acme", DltName: "orders_state"},
	}}
	srv := NewInternalPipelineServer(&workspace.PipelineService{Pipelines: repo}, nil)
	ctx := withBoxCaller("dlt-worker", "acme")

	_, err := srv.ReportPipelineRun(ctx, connect.NewRequest(&pipelinev1.ReportPipelineRunRequest{
		DltName: "orders_state", PipelineSlug: "orders", Status: "success",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if len(repo.created) != 1 || repo.created[0].PipelineID != "5f5cf1cd-4b0e-4a3f-9a1e-1f6a4a1a0001" {
		t.Fatalf("created = %+v", repo.created)
	}

	_, err = srv.ReportPipelineRun(ctx, connect.NewRequest(&pipelinev1.ReportPipelineRunRequest{PipelineSlug: "orders", Status: "success"}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("slug alone: error = %v, want InvalidArgument", err)
	}
	_, err = srv.ReportPipelineRun(ctx, connect.NewRequest(&pipelinev1.ReportPipelineRunRequest{DltName: "nope", Status: "success"}))
	if connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("unknown dlt_name: error = %v, want NotFound", err)
	}
}
