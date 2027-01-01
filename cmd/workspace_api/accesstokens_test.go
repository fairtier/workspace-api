package main

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/mcpserver"
	accesstokenv1 "github.com/fairtier/workspace-api/proto/access_token/v1"
	"github.com/fairtier/workspace-api/proto/access_token/v1/accesstokenv1connect"
	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	"github.com/fairtier/workspace-api/proto/pipeline/v1/pipelinev1connect"
	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/workspace"
)

func TestLoadAccessTokensConfig(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	on, off := mcpConfig{Enabled: true}, mcpConfig{}
	cases := []struct {
		env  map[string]string
		mcp  mcpConfig
		want bool
	}{
		{nil, off, false},
		{map[string]string{"ACCESS_TOKENS_ENABLED": "true"}, off, true},
		{map[string]string{"ACCESS_TOKENS_ENABLED": " true "}, off, true},
		{map[string]string{"ACCESS_TOKENS_ENABLED": "1"}, off, false},
		{map[string]string{"ACCESS_TOKENS_ENABLED": "false"}, off, false},
		// MCP authenticates with tokens: on, it serves them whatever this says.
		{nil, on, true},
		{map[string]string{"ACCESS_TOKENS_ENABLED": "false"}, on, true},
	}
	for _, tc := range cases {
		if got := loadAccessTokensConfig(env(tc.env)).served(tc.mcp); got != tc.want {
			t.Errorf("env %v, MCP %v: served = %v, want %v", tc.env, tc.mcp.Enabled, got, tc.want)
		}
	}
	if !loadAccessTokensConfig(env(map[string]string{"ACCESS_TOKENS_ENABLED": "false"})).RefusedExplicitly {
		t.Error("ACCESS_TOKENS_ENABLED=false not recorded as an explicit refusal (MCP overriding it is logged)")
	}
}

// The token service, the bootstrap capability and the API's acceptance of
// manage tokens follow the token switch, with MCP off as with it on; every
// token rule holds either way.
func TestAccessTokensWithAndWithoutMCP(t *testing.T) {
	const admin, admin2, member core.UserID = "admin-1", "admin-2", "member-1"
	ws := &workspace.Workspace{Slug: "acme", CasdoorIssuer: "https://auth.example.com", CasdoorOrg: "acme"}
	cases := []struct {
		name   string
		tokens accessTokensConfig
		mcp    mcpConfig
		served bool
	}{
		{"neither", accessTokensConfig{}, mcpConfig{}, false},
		{"tokens without MCP", accessTokensConfig{Requested: true}, mcpConfig{}, true},
		{"MCP", accessTokensConfig{}, mcpConfig{Enabled: true, APIURL: "https://api.example.com"}, true},
		{"MCP and tokens", accessTokensConfig{Requested: true}, mcpConfig{Enabled: true, APIURL: "https://api.example.com"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			members := &workspace.StaticMemberDirectory{Members: []workspace.Member{
				{Subject: admin, Name: "admin", Admin: true},
				{Subject: admin2, Name: "admin2", Admin: true},
				{Subject: member, Name: "member"},
			}}
			store := &workspace.MemoryAccessTokenStore{}
			srv := buildAccessTokens(tc.tokens, tc.mcp, slog.New(slog.DiscardHandler), ws,
				&workspace.StaticResolver{Workspace: *ws}, store, members)
			if (srv != nil) != tc.served {
				t.Fatalf("token service built = %v, want %v", srv != nil, tc.served)
			}

			doc := server.BootstrapFromWorkspace(ws, "console", false, false)
			advertiseAccessTokens(doc, srv)
			tc.mcp.advertise(doc, ws)
			if doc.Capabilities.AccessTokens != tc.served || doc.Capabilities.MCP != tc.mcp.Enabled {
				t.Errorf("bootstrap access_tokens = %v, mcp = %v; want %v, %v",
					doc.Capabilities.AccessTokens, doc.Capabilities.MCP, tc.served, tc.mcp.Enabled)
			}

			// The public mux as main wires it: the real interceptor, the
			// token service mounted only when built, and a pipeline service
			// that answers Unimplemented once a call is admitted.
			opts := connectHandlerOptions(server.NewWorkspaceAuthInterceptor(core.UserAuth{}, apiTokens(srv), nil))
			mux := http.NewServeMux()
			mux.Handle(pipelinev1connect.NewPipelineServiceHandler(pipelinev1connect.UnimplementedPipelineServiceHandler{}, opts))
			if srv != nil {
				mux.Handle(accesstokenv1connect.NewAccessTokenServiceHandler(srv, opts))
			}
			buildMCP(tc.mcp, slog.New(slog.DiscardHandler), ws, srv, core.UserAuth{}, mcpserver.Backends{}, nil)(mux)
			web := httptest.NewServer(mux)
			t.Cleanup(web.Close)
			mcpCode := func() int {
				resp, err := web.Client().Post(web.URL+"/mcp", "application/json", strings.NewReader("{}"))
				if err != nil {
					t.Fatal(err)
				}
				_ = resp.Body.Close()
				return resp.StatusCode
			}
			if want, got := map[bool]int{false: http.StatusNotFound, true: http.StatusUnauthorized}[tc.mcp.Enabled], mcpCode(); got != want {
				t.Errorf("/mcp answered %d, want %d (MCP %v)", got, want, tc.mcp.Enabled)
			}
			pipelines := pipelinev1connect.NewPipelineServiceClient(web.Client(), web.URL)
			tokenAPI := accesstokenv1connect.NewAccessTokenServiceClient(web.Client(), web.URL)

			if !tc.served {
				// No service to mint with: any token-shaped bearer is refused.
				err := listPipelines(pipelines, "ftw_"+strings.Repeat("0", 64))
				if connect.CodeOf(err) != connect.CodeUnauthenticated {
					t.Errorf("tokens off: ListPipelines with a token = %v, want Unauthenticated", err)
				}
				if _, err := tokenAPI.ListAccessTokens(context.Background(), connect.NewRequest(&accesstokenv1.ListAccessTokensRequest{})); connect.CodeOf(err) != connect.CodeNotFound && connect.CodeOf(err) != connect.CodeUnimplemented {
					t.Errorf("tokens off: AccessTokenService answered %v, want not served", err)
				}
				return
			}

			ctx := context.Background()
			in := workspace.CreateAccessTokenInput{Name: "ci", Scopes: []string{workspace.ScopeWorkspaceManage}, Lifetime: 24 * time.Hour}
			_, owned, err := srv.Service.CreateWorkspaceAccessToken(ctx, admin, in)
			if err != nil {
				t.Fatalf("admin mints a workspace token: %v", err)
			}
			_, personal, err := srv.Service.CreateAccessToken(ctx, member, in)
			if err != nil {
				t.Fatalf("member mints a personal token: %v", err)
			}
			if _, _, err := srv.Service.CreateWorkspaceAccessToken(ctx, member, in); err == nil {
				t.Error("a non-administrator minted a workspace token")
			}
			_, agent, err := srv.Service.CreateAccessToken(ctx, member, workspace.CreateAccessTokenInput{Name: "agent", Scopes: []string{workspace.ScopeWorkspaceRead}})
			if err != nil {
				t.Fatalf("member mints a read token: %v", err)
			}

			// A manage token is admitted on an allowlisted RPC.
			for name, secret := range map[string]string{"workspace": owned, "personal": personal} {
				if err := listPipelines(pipelines, secret); connect.CodeOf(err) != connect.CodeUnimplemented {
					t.Errorf("%s manage token: ListPipelines = %v, want admitted (Unimplemented)", name, err)
				}
			}
			// A read token is for /mcp, never the API.
			if err := listPipelines(pipelines, agent); connect.CodeOf(err) != connect.CodePermissionDenied {
				t.Errorf("read token on the API = %v, want PermissionDenied", err)
			}
			// An inspect token reads on the API, writes nothing, and is
			// not an agent's.
			_, inspect, err := srv.Service.CreateWorkspaceAccessToken(ctx, admin, workspace.CreateAccessTokenInput{Name: "plan", Scopes: []string{workspace.ScopeWorkspaceInspect}})
			if err != nil {
				t.Fatalf("admin mints an inspect token: %v", err)
			}
			if err := listPipelines(pipelines, inspect); connect.CodeOf(err) != connect.CodeUnimplemented {
				t.Errorf("inspect token: ListPipelines = %v, want admitted (Unimplemented)", err)
			}
			create := connect.NewRequest(&pipelinev1.CreatePipelineRequest{})
			create.Header().Set("Authorization", "Bearer "+inspect)
			if _, err := pipelines.CreatePipeline(ctx, create); connect.CodeOf(err) != connect.CodePermissionDenied {
				t.Errorf("inspect token: CreatePipeline = %v, want PermissionDenied", err)
			}
			// No token manages tokens.
			req := connect.NewRequest(&accesstokenv1.ListAccessTokensRequest{})
			req.Header().Set("Authorization", "Bearer "+owned)
			if _, err := tokenAPI.ListAccessTokens(ctx, req); connect.CodeOf(err) != connect.CodePermissionDenied {
				t.Errorf("token on AccessTokenService = %v, want PermissionDenied", err)
			}
			// The owner must still be a member; the workspace's token has
			// none, so it outlives the administrator who created it.
			members.Remove(member)
			members.Remove(admin)
			if err := listPipelines(pipelines, personal); connect.CodeOf(err) != connect.CodeUnauthenticated {
				t.Errorf("removed owner's token = %v, want Unauthenticated", err)
			}
			if err := listPipelines(pipelines, owned); connect.CodeOf(err) != connect.CodeUnimplemented {
				t.Errorf("workspace token after its creator left = %v, want admitted", err)
			}
			// Another administrator revokes the workspace's token.
			list, err := srv.Service.ListWorkspaceAccessTokens(ctx, admin2)
			if err != nil {
				t.Fatal(err)
			}
			for _, tok := range list {
				if tok.WorkspaceOwned() {
					if err := srv.Service.RevokeWorkspaceAccessToken(ctx, admin2, tok.ID); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := listPipelines(pipelines, owned); connect.CodeOf(err) != connect.CodeUnauthenticated {
				t.Errorf("revoked workspace token = %v, want Unauthenticated", err)
			}
		})
	}
}

func listPipelines(c pipelinev1connect.PipelineServiceClient, secret string) error {
	req := connect.NewRequest(&pipelinev1.ListPipelinesRequest{})
	req.Header().Set("Authorization", "Bearer "+secret)
	_, err := c.ListPipelines(context.Background(), req)
	return err
}
