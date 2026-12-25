package server

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	transformationv1 "github.com/fairtier/workspace-api/proto/transformation/v1"
	workflowv1 "github.com/fairtier/workspace-api/proto/workflow/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// The wire keeps name as the display name for older clients; slug is the
// fixed name, display_name the label.
func TestTransformationAndWorkflowNamesOnTheWire(t *testing.T) {
	tr := transformationToPB(&workspace.Transformation{ID: "t1", Name: "marts", DisplayName: "Marts", TriggerAfterPipelineID: "p1", TriggerAfterPipelineName: "orders", CreatedAt: time.Now(), UpdatedAt: time.Now()})
	if tr.Name != "Marts" || tr.DisplayName != "Marts" || tr.Slug != "marts" || tr.TriggerAfterPipelineSlug != "orders" {
		t.Errorf("transformation = %+v", tr)
	}
	w := &workspace.Workflow{ID: "w1", Name: "nightly", DisplayName: "Nightly", Steps: []workspace.WorkflowStep{
		{Kind: workspace.StepKindTransformation, TransformationID: "t1", Name: "Marts", RefName: "marts"},
	}}
	wf := workflowToPB(w)
	if wf.Name != "Nightly" || wf.DisplayName != "Nightly" || wf.Slug != "nightly" || wf.Steps[0].RefSlug != "marts" {
		t.Errorf("workflow = %+v", wf)
	}
	cfg := workflowConfigToPB(w)
	if cfg.Name != "Nightly" || cfg.Slug != "nightly" || cfg.Steps[0].RefSlug != "marts" {
		t.Errorf("workflow config = %+v", cfg)
	}
}

func TestGetByIDOrSlugNeedsExactlyOne(t *testing.T) {
	ctx := core.ContextWithUserID(context.Background(), "customer-acme/alice")
	ts := &TransformationServer{}
	for _, req := range []*transformationv1.GetTransformationRequest{{}, {Id: "x", Slug: "y"}} {
		if _, err := ts.GetTransformation(ctx, connect.NewRequest(req)); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("transformation %+v: code = %v", req, connect.CodeOf(err))
		}
	}
	ws := &WorkflowServer{}
	for _, req := range []*workflowv1.GetWorkflowRequest{{}, {Id: "x", Slug: "y"}} {
		if _, err := ws.GetWorkflow(ctx, connect.NewRequest(req)); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("workflow %+v: code = %v", req, connect.CodeOf(err))
		}
	}
}
