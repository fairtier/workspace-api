package server

import (
	"context"
	"errors"
	"testing"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	dashboardv1 "github.com/fairtier/workspace-api/proto/dashboard/v1"
	"github.com/fairtier/workspace-api/workspace"
)

const testBlob = "0123456789abcdef0123456789abcdef01234567"

func dashboardServer(rill bool) *DashboardServer {
	return &DashboardServer{Service: &workspace.DashboardService{
		Workspaces: &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme", OnVM: true, RillEnabled: rill}},
	}}
}

func statusRequest(target dashboardv1.Target) *connect.Request[dashboardv1.GetChangeStatusRequest] {
	return connect.NewRequest(&dashboardv1.GetChangeStatusRequest{
		Files:  []*dashboardv1.ChangedFile{{Path: "metrics/m.yaml", Sha: testBlob}},
		Target: target,
	})
}

func TestDashboardServer_GetChangeStatus(t *testing.T) {
	ctx := core.ContextWithUserID(context.Background(), "u1")

	t.Run("no Rill address answers UNAVAILABLE", func(t *testing.T) {
		resp, err := dashboardServer(true).GetChangeStatus(ctx, statusRequest(dashboardv1.Target_TARGET_UNSPECIFIED))
		if err != nil {
			t.Fatal(err)
		}
		if resp.Msg.State != dashboardv1.ChangeState_CHANGE_STATE_UNAVAILABLE || resp.Msg.Files[0].Path != "metrics/m.yaml" || resp.Msg.Files[0].Detail == "" ||
			resp.Msg.Files[0].UnavailableReason != dashboardv1.UnavailableReason_UNAVAILABLE_REASON_NOT_CONFIGURED {
			t.Fatalf("got %+v", resp.Msg)
		}
	})

	for name, tc := range map[string]struct {
		ctx  context.Context
		srv  *DashboardServer
		req  *connect.Request[dashboardv1.GetChangeStatusRequest]
		code connect.Code
	}{
		"unauthenticated": {context.Background(), dashboardServer(true), statusRequest(dashboardv1.Target_TARGET_EDITOR), connect.CodeUnauthenticated},
		"viewer reserved": {ctx, dashboardServer(true), statusRequest(dashboardv1.Target_TARGET_VIEWER), connect.CodeUnimplemented},
		"rill disabled":   {ctx, dashboardServer(false), statusRequest(dashboardv1.Target_TARGET_EDITOR), connect.CodeFailedPrecondition},
		"no files":        {ctx, dashboardServer(true), connect.NewRequest(&dashboardv1.GetChangeStatusRequest{}), connect.CodeInvalidArgument},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := tc.srv.GetChangeStatus(tc.ctx, tc.req)
			var ce *connect.Error
			if !errors.As(err, &ce) || ce.Code() != tc.code {
				t.Fatalf("got %v, want %v", err, tc.code)
			}
		})
	}
}

func TestChangeStateToProto_CoversEveryState(t *testing.T) {
	for s := workspace.ChangeLoaded; s <= workspace.ChangeUnavailable; s++ {
		if changeStateToProto(s) == dashboardv1.ChangeState_CHANGE_STATE_UNSPECIFIED {
			t.Errorf("%v has no proto state", s)
		}
		if changeStateToProto(s).String() != "CHANGE_STATE_"+s.String() {
			t.Errorf("%v maps to %v", s, changeStateToProto(s))
		}
	}
}

func TestUnavailableReasonToProto_CoversEveryReason(t *testing.T) {
	for r := workspace.UnavailableNotConfigured; r <= workspace.UnavailableBusy; r++ {
		if unavailableReasonToProto(r) == dashboardv1.UnavailableReason_UNAVAILABLE_REASON_UNSPECIFIED {
			t.Errorf("reason %d has no proto value", r)
		}
	}
}
