package server

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	dashboardv1 "github.com/fairtier/workspace-api/proto/dashboard/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// DashboardServer implements dashboard.v1.DashboardService: whether the
// workspace's Rill loaded a change to the rill repo.
type DashboardServer struct {
	Service *workspace.DashboardService
}

// GetChangeStatus reports what Rill did with each file of a change set.
func (s *DashboardServer) GetChangeStatus(ctx context.Context, req *connect.Request[dashboardv1.GetChangeStatusRequest]) (*connect.Response[dashboardv1.GetChangeStatusResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	in := workspace.ChangeRequest{
		CommitSHA: req.Msg.CommitSha,
		Wait:      time.Duration(min(req.Msg.WaitSeconds, uint32(workspace.MaxChangeWait/time.Second))) * time.Second,
	}
	if req.Msg.Target == dashboardv1.Target_TARGET_VIEWER {
		in.Target = workspace.DashboardTargetViewer
	}
	for _, f := range req.Msg.Files {
		in.Files = append(in.Files, workspace.ChangedFile{Path: f.Path, SHA: f.Sha})
	}
	st, err := s.Service.GetChangeStatus(ctx, callerID, in)
	if err != nil {
		if errors.Is(err, workspace.ErrDashboardTargetUnsupported) {
			return nil, connect.NewError(connect.CodeUnimplemented, err)
		}
		return nil, boxRepoError(err)
	}
	return connect.NewResponse(changeStatusToProto(st)), nil
}

func changeStatusToProto(st *workspace.ChangeStatus) *dashboardv1.GetChangeStatusResponse {
	out := &dashboardv1.GetChangeStatusResponse{State: changeStateToProto(st.State)}
	for _, f := range st.Files {
		pf := &dashboardv1.FileStatus{Path: f.Path, Sha: f.SHA, State: changeStateToProto(f.State), Detail: f.Detail, UnavailableReason: unavailableReasonToProto(f.UnavailableReason)}
		for _, p := range f.Problems {
			pf.Problems = append(pf.Problems, &dashboardv1.Problem{
				Path: p.Path, Line: uint32(max(p.Line, 0)), Message: p.Message, //nolint:gosec // clamped
				ResourceKind: p.ResourceKind, ResourceName: p.ResourceName, Warning: p.Warning, PreExisting: p.PreExisting,
			})
		}
		for _, a := range f.Affected {
			pf.Affected = append(pf.Affected, &dashboardv1.AffectedResource{
				Kind: a.Name.Kind, Name: a.Name.Name, Path: a.Path, State: changeStateToProto(a.State), Own: a.Own, PreExisting: a.PreExisting,
			})
		}
		out.Files = append(out.Files, pf)
	}
	return out
}

func changeStateToProto(s workspace.ChangeState) dashboardv1.ChangeState {
	switch s {
	case workspace.ChangeLoaded:
		return dashboardv1.ChangeState_CHANGE_STATE_LOADED
	case workspace.ChangeRejected:
		return dashboardv1.ChangeState_CHANGE_STATE_REJECTED
	case workspace.ChangePendingSync:
		return dashboardv1.ChangeState_CHANGE_STATE_PENDING_SYNC
	case workspace.ChangeBlocked:
		return dashboardv1.ChangeState_CHANGE_STATE_BLOCKED
	case workspace.ChangeReconciling:
		return dashboardv1.ChangeState_CHANGE_STATE_RECONCILING
	case workspace.ChangeSuperseded:
		return dashboardv1.ChangeState_CHANGE_STATE_SUPERSEDED
	case workspace.ChangeNotLoaded:
		return dashboardv1.ChangeState_CHANGE_STATE_NOT_LOADED
	case workspace.ChangeUnavailable:
		return dashboardv1.ChangeState_CHANGE_STATE_UNAVAILABLE
	default:
		return dashboardv1.ChangeState_CHANGE_STATE_UNSPECIFIED
	}
}

var unavailableReasons = map[workspace.UnavailableReason]dashboardv1.UnavailableReason{
	workspace.UnavailableNotConfigured: dashboardv1.UnavailableReason_UNAVAILABLE_REASON_NOT_CONFIGURED,
	workspace.UnavailableUnreachable:   dashboardv1.UnavailableReason_UNAVAILABLE_REASON_UNREACHABLE,
	workspace.UnavailableStarting:      dashboardv1.UnavailableReason_UNAVAILABLE_REASON_STARTING,
	workspace.UnavailableBusy:          dashboardv1.UnavailableReason_UNAVAILABLE_REASON_BUSY,
}

func unavailableReasonToProto(r workspace.UnavailableReason) dashboardv1.UnavailableReason {
	return unavailableReasons[r] // UNSPECIFIED for anything unmapped
}
