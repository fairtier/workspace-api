package server

import (
	"context"
	"strings"
	"testing"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	boxrepov1 "github.com/fairtier/workspace-api/proto/boxrepo/v1"
	connectionv1 "github.com/fairtier/workspace-api/proto/connection/v1"
	lakekeeperuserv1 "github.com/fairtier/workspace-api/proto/lakekeeper_user/v1"
	oauthclientv1 "github.com/fairtier/workspace-api/proto/oauthclient/v1"
	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	transformationv1 "github.com/fairtier/workspace-api/proto/transformation/v1"
	warehousev1 "github.com/fairtier/workspace-api/proto/warehouse/v1"
	workflowv1 "github.com/fairtier/workspace-api/proto/workflow/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// Since step 8 of workspace as code an update or delete of a pipeline,
// transformation, workflow, connection or warehouse names the version it was
// made against (0.65.0), and since 0.67.0 one of a push mirror, the OAuth
// client or a catalog service account does too; one without is refused
// before anything is read or written.
func TestRequiredVersions(t *testing.T) {
	ctx := core.ContextWithUserID(context.Background(), "u1")
	ws := &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme"}}
	p, tr, wf := &PipelineServer{}, &TransformationServer{}, &WorkflowServer{}
	c, wh := &ConnectionServer{Workspaces: ws}, &WarehouseServer{}
	users, repos, oauth := &LakekeeperUserServer{}, &BoxRepoServer{}, &OAuthClientServer{Workspaces: ws}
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
		"SetPipelineEnabled": func() error {
			_, err := p.SetPipelineEnabled(ctx, connect.NewRequest(&pipelinev1.SetPipelineEnabledRequest{Id: "p1"}))
			return err
		},
		"SetTransformationEnabled": func() error {
			_, err := tr.SetTransformationEnabled(ctx, connect.NewRequest(&transformationv1.SetTransformationEnabledRequest{Id: "t1"}))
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
		"UpdateUser": func() error {
			_, err := users.UpdateUser(ctx, connect.NewRequest(&lakekeeperuserv1.UpdateUserRequest{UserId: "sa1", Role: "reader"}))
			return err
		},
		"RotateUserSecret": func() error {
			_, err := users.RotateUserSecret(ctx, connect.NewRequest(&lakekeeperuserv1.RotateUserSecretRequest{UserId: "sa1"}))
			return err
		},
		"RemoveUser": func() error {
			_, err := users.RemoveUser(ctx, connect.NewRequest(&lakekeeperuserv1.RemoveUserRequest{UserId: "sa1"}))
			return err
		},
		"SetOAuthClient": func() error {
			_, err := oauth.SetOAuthClient(ctx, connect.NewRequest(&oauthclientv1.SetOAuthClientRequest{ClientId: "cid", ClientSecret: "s"}))
			return err
		},
		"DeleteOAuthClient": func() error {
			_, err := oauth.DeleteOAuthClient(ctx, connect.NewRequest(&oauthclientv1.DeleteOAuthClientRequest{}))
			return err
		},
		"SetPushMirror": func() error {
			_, err := repos.SetPushMirror(ctx, connect.NewRequest(&boxrepov1.SetPushMirrorRequest{Repo: "rill", RemoteUrl: "https://git.example.com/x.git"}))
			return err
		},
		"DeletePushMirror": func() error {
			_, err := repos.DeletePushMirror(ctx, connect.NewRequest(&boxrepov1.DeletePushMirrorRequest{Repo: "rill"}))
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
