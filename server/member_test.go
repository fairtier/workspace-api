package server

import (
	"context"
	"errors"
	"strings"
	"testing"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	memberv1 "github.com/fairtier/workspace-api/proto/member/v1"
	"github.com/fairtier/workspace-api/workspace"
)

func TestMemberServer_WhoAmI(t *testing.T) {
	dir := &workspace.StaticMemberDirectory{Members: []workspace.Member{
		{Subject: "customer-acme/admin", Admin: true, DisplayName: "Ada", Email: "ada@example.com"},
		{Subject: "customer-acme/alice", Email: "alice@example.com"},
	}}
	s := &MemberServer{Service: &workspace.MemberService{
		Workspaces: &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme", CasdoorOrg: "customer-acme"}},
		Members:    dir,
	}}
	ask := func(who core.UserID) (*memberv1.WhoAmIResponse, error) {
		ctx := core.ContextWithTokenProfile(core.ContextWithUserID(context.Background(), who), core.TokenProfile{Subject: string(who), DisplayName: "From the claims"})
		resp, err := s.WhoAmI(ctx, connect.NewRequest(&memberv1.WhoAmIRequest{}))
		if err != nil {
			return nil, err
		}
		return resp.Msg, nil
	}

	for _, tc := range []struct {
		who  core.UserID
		role memberv1.Role
		name string
	}{
		{"customer-acme/admin", memberv1.Role_ROLE_ADMIN, "Ada"},
		{"customer-acme/alice", memberv1.Role_ROLE_MEMBER, "alice@example.com"},
		{"customer-acme/gone", memberv1.Role_ROLE_NONE, "From the claims"},
	} {
		got, err := ask(tc.who)
		if err != nil || got.Role != tc.role || got.DisplayName != tc.name || got.Subject != string(tc.who) || got.UnknownReason != "" {
			t.Errorf("%s: %v, %v", tc.who, got, err)
		}
	}

	// An outage is an answer, not an error: the role is unknown and says why.
	dir.Fail(errors.New("down"))
	got, err := ask("customer-acme/admin")
	if err != nil || got.Role != memberv1.Role_ROLE_UNKNOWN || got.UnknownReason != "unavailable" || got.DisplayName != "From the claims" {
		t.Errorf("outage: %v, %v", got, err)
	}

	_, err = s.WhoAmI(context.Background(), connect.NewRequest(&memberv1.WhoAmIRequest{}))
	wantCode(t, "no caller", err, connect.CodeUnauthenticated)

	// A token is refused by the handler itself, whatever the interceptor let
	// through: in the context, or only as the bearer.
	tok := ContextWithAccessToken(context.Background(), &workspace.AccessToken{
		ID: "t", UserSub: "customer-acme/admin", Scopes: []string{workspace.ScopeWorkspaceManage},
	})
	_, err = s.WhoAmI(tok, connect.NewRequest(&memberv1.WhoAmIRequest{}))
	wantCode(t, "token in context", err, connect.CodePermissionDenied)
	req := withBearer(&memberv1.WhoAmIRequest{}, "ftw_"+strings.Repeat("ab", 32))
	_, err = s.WhoAmI(core.ContextWithUserID(context.Background(), "customer-acme/admin"), req)
	wantCode(t, "token bearer", err, connect.CodePermissionDenied)

	if AccessTokenMayCall("/member.v1.MemberService/WhoAmI") {
		t.Error("a workspace:manage token may call WhoAmI")
	}
}
