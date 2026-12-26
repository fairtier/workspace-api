package workspace_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

func TestLookupRole(t *testing.T) {
	ctx := context.Background()
	dir := &workspace.StaticMemberDirectory{Members: []workspace.Member{
		{Subject: "admin-1", Admin: true, DisplayName: "Ada"},
		{Subject: "user-1", Email: "u@example.com"},
	}}
	for _, tc := range []struct {
		who  core.UserID
		want workspace.Role
	}{{"admin-1", workspace.RoleAdmin}, {"user-1", workspace.RoleMember}, {"stranger", workspace.RoleNone}} {
		role, m, err := workspace.LookupRole(ctx, dir, nil, tc.who)
		if err != nil || role != tc.want {
			t.Errorf("%s: role %v, err %v; want %v", tc.who, role, err, tc.want)
		}
		if (m != nil) != (tc.want != workspace.RoleNone) {
			t.Errorf("%s: member %+v", tc.who, m)
		}
	}

	role, _, err := workspace.LookupRole(ctx, nil, nil, "admin-1")
	if role != workspace.RoleUnknown || !errors.Is(err, workspace.ErrMembersUnavailable) || !errors.Is(err, workspace.ErrNoMemberDirectory) {
		t.Errorf("no directory: %v, %v", role, err)
	}
	dir.Fail(errors.New("dial casdoor: connection refused"))
	role, _, err = workspace.LookupRole(ctx, dir, slog.Default(), "admin-1")
	if role != workspace.RoleUnknown || !errors.Is(err, workspace.ErrMembersUnavailable) || errors.Is(err, workspace.ErrNoMemberDirectory) {
		t.Errorf("outage: %v, %v", role, err)
	}
	if err != nil && err.Error() != workspace.ErrMembersUnavailable.Error() {
		t.Errorf("the directory's own error reaches the caller: %v", err)
	}
}

func TestMemberService_WhoAmI(t *testing.T) {
	ctx := context.Background()
	dir := &workspace.StaticMemberDirectory{Members: []workspace.Member{
		{Subject: "admin-1", Admin: true, Name: "ada", DisplayName: "Ada", Email: "ada@example.com"},
		{Subject: "user-1", Name: "bob", Email: "bob@example.com"},
	}}
	svc := &workspace.MemberService{Workspaces: &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme"}}, Members: dir}
	claims := core.TokenProfile{Name: "claimed", Email: "claimed@example.com"}

	for _, tc := range []struct {
		who                core.UserID
		role               workspace.Role
		name, email, cause string
	}{
		{"admin-1", workspace.RoleAdmin, "Ada", "ada@example.com", ""},
		{"user-1", workspace.RoleMember, "bob@example.com", "bob@example.com", ""},
		// Not listed: the sign-in's own claims.
		{"stranger", workspace.RoleNone, "claimed@example.com", "claimed@example.com", ""},
	} {
		id, err := svc.WhoAmI(ctx, tc.who, claims)
		if err != nil {
			t.Fatalf("%s: %v", tc.who, err)
		}
		want := workspace.Identity{Subject: tc.who, DisplayName: tc.name, Email: tc.email, Role: tc.role, UnknownReason: tc.cause}
		if *id != want {
			t.Errorf("%s: %+v, want %+v", tc.who, *id, want)
		}
	}

	dir.Fail(errors.New("down"))
	id, err := svc.WhoAmI(ctx, "admin-1", core.TokenProfile{DisplayName: "Ada (claim)"})
	if err != nil || id.Role != workspace.RoleUnknown || id.UnknownReason != "unavailable" || id.DisplayName != "Ada (claim)" {
		t.Errorf("outage: %+v, %v", id, err)
	}
	svc.Members = nil
	id, err = svc.WhoAmI(ctx, "admin-1", core.TokenProfile{})
	if err != nil || id.Role != workspace.RoleUnknown || id.UnknownReason != "not configured" {
		t.Errorf("no directory: %+v, %v", id, err)
	}
}

// WhoAmI, PurgePipeline and the workspace-wide token RPCs ask the same lookup: in every state of the
// directory, WhoAmI says admin exactly when they are allowed, unknown
// exactly when they are refused as unavailable, and member or none exactly
// when they are refused as not an administrator.
func TestMemberService_AgreesWithPurge(t *testing.T) {
	ctx := context.Background()
	acme := &mockCustomerReader{
		getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
			return &workspace.Workspace{Slug: "acme"}, nil
		},
	}
	outage := adminDirectory()
	outage.Fail(errors.New("down"))
	for name, dir := range map[string]workspace.MemberDirectory{
		"directory": adminDirectory(),
		"outage":    outage,
		"none":      nil,
	} {
		for _, who := range []core.UserID{"admin-1", "user-1", "stranger"} {
			store := newArchiveStore(nil, archivedOrders())
			pipelines := &workspace.PipelineService{Workspaces: acme, Pipelines: store, Members: dir, Logger: slog.Default()}
			members := &workspace.MemberService{Workspaces: acme, Members: dir}
			id, err := members.WhoAmI(ctx, who, core.TokenProfile{})
			if err != nil {
				t.Fatalf("%s/%s: %v", name, who, err)
			}
			tokens := &workspace.AccessTokenService{Workspaces: acme, Tokens: &workspace.MemoryAccessTokenStore{}, Members: dir}
			purge := pipelines.PurgePipeline(ctx, who, importPipelineID, workspace.Precondition{})
			_, list := tokens.ListWorkspaceAccessTokens(ctx, who)
			for rpc, got := range map[string]error{"purge": purge, "workspace tokens": list} {
				var agree bool
				switch id.Role {
				case workspace.RoleAdmin:
					agree = got == nil
				case workspace.RoleUnknown:
					agree = errors.Is(got, workspace.ErrMembersUnavailable)
				default:
					agree = errors.Is(got, workspace.ErrPurgeNotAdmin) || errors.Is(got, workspace.ErrNotWorkspaceAdmin)
				}
				if !agree {
					t.Errorf("%s/%s: WhoAmI says %v, %s answers %v", name, who, id.Role, rpc, got)
				}
			}
		}
	}
}
