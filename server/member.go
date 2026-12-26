package server

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	memberv1 "github.com/fairtier/workspace-api/proto/member/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// MemberServer implements member.v1.MemberService: who the signed-in person
// is and what role the workspace gives them, from the same lookup the
// administrator-only RPCs make (workspace.LookupRole). A person's sign-in
// only: an access token is refused here and by the auth interceptor
// (accessTokenRefused), since no administrator-only RPC accepts one.
type MemberServer struct {
	Service *workspace.MemberService
}

func (s *MemberServer) WhoAmI(ctx context.Context, req *connect.Request[memberv1.WhoAmIRequest]) (*connect.Response[memberv1.WhoAmIResponse], error) {
	if err := refuseAccessToken(ctx, req.Header()); err != nil {
		return nil, err
	}
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	profile, _ := core.TokenProfileFromContext(ctx)
	id, err := s.Service.WhoAmI(ctx, callerID, profile)
	if err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&memberv1.WhoAmIResponse{
		Subject:       string(id.Subject),
		DisplayName:   id.DisplayName,
		Email:         id.Email,
		Role:          roleToPB(id.Role),
		UnknownReason: id.UnknownReason,
	}), nil
}

func roleToPB(r workspace.Role) memberv1.Role {
	switch r {
	case workspace.RoleAdmin:
		return memberv1.Role_ROLE_ADMIN
	case workspace.RoleMember:
		return memberv1.Role_ROLE_MEMBER
	case workspace.RoleNone:
		return memberv1.Role_ROLE_NONE
	default:
		return memberv1.Role_ROLE_UNKNOWN
	}
}
