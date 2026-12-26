package server

import (
	"context"
	"strings"
	"testing"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	connectionv1 "github.com/fairtier/workspace-api/proto/connection/v1"
	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	transformationv1 "github.com/fairtier/workspace-api/proto/transformation/v1"
	warehousev1 "github.com/fairtier/workspace-api/proto/warehouse/v1"
	workflowv1 "github.com/fairtier/workspace-api/proto/workflow/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// Since step 8 of workspace as code an update or delete of a pipeline,
// transformation, workflow, connection or warehouse names the version it was
// made against; one without is refused before anything is read or written.
func TestRequiredVersions(t *testing.T) {
	ctx := core.ContextWithUserID(context.Background(), "u1")
	ws := &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme"}}
	p, tr, wf := &PipelineServer{}, &TransformationServer{}, &WorkflowServer{}
	c, wh := &ConnectionServer{Workspaces: ws}, &WarehouseServer{}
	for name, call := range map[string]func() error{
		"UpdatePipeline": func() error {
			_, err := p.UpdatePipeline(ctx, connect.NewRequest(&pipelinev1.UpdatePipelineRequest{Id: "p1"}))
			return err
		},
		"DeletePipeline": func() error {
			_, err := p.DeletePipeline(ctx, connect.NewRequest(&pipelinev1.DeletePipelineRequest{Id: "p1"}))
			return err
		},
		"PurgePipeline": func() error {
			_, err := p.PurgePipeline(ctx, connect.NewRequest(&pipelinev1.PurgePipelineRequest{Id: "p1"}))
			return err
		},
		"RestorePipelineVersion": func() error {
			_, err := p.RestorePipelineVersion(ctx, connect.NewRequest(&pipelinev1.RestorePipelineVersionRequest{PipelineId: "p1", Sha: "abc"}))
			return err
		},
		"UpdateTransformation": func() error {
			_, err := tr.UpdateTransformation(ctx, connect.NewRequest(&transformationv1.UpdateTransformationRequest{Id: "t1"}))
			return err
		},
		"DeleteTransformation": func() error {
			_, err := tr.DeleteTransformation(ctx, connect.NewRequest(&transformationv1.DeleteTransformationRequest{Id: "t1"}))
			return err
		},
		"UpdateWorkflow": func() error {
			_, err := wf.UpdateWorkflow(ctx, connect.NewRequest(&workflowv1.UpdateWorkflowRequest{Id: "w1"}))
			return err
		},
		"SetWorkflowEnabled": func() error {
			_, err := wf.SetWorkflowEnabled(ctx, connect.NewRequest(&workflowv1.SetWorkflowEnabledRequest{Id: "w1"}))
			return err
		},
		"DeleteWorkflow": func() error {
			_, err := wf.DeleteWorkflow(ctx, connect.NewRequest(&workflowv1.DeleteWorkflowRequest{Id: "w1"}))
			return err
		},
		"UpdateConnection": func() error {
			_, err := c.UpdateConnection(ctx, connect.NewRequest(&connectionv1.UpdateConnectionRequest{Id: "c1", DisplayName: "x"}))
			return err
		},
		"DeleteConnection": func() error {
			_, err := c.DeleteConnection(ctx, connect.NewRequest(&connectionv1.DeleteConnectionRequest{Id: "c1"}))
			return err
		},
		"UpdateWarehouse": func() error {
			_, err := wh.UpdateWarehouse(ctx, connect.NewRequest(&warehousev1.UpdateWarehouseRequest{Id: "default"}))
			return err
		},
		"DeleteWarehouse": func() error {
			_, err := wh.DeleteWarehouse(ctx, connect.NewRequest(&warehousev1.DeleteWarehouseRequest{Id: "default"}))
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := call()
			if connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), "expected_version is required") {
				t.Errorf("err = %v", err)
			}
		})
	}
}
