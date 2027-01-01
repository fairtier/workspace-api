package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/inspectscope"
	accesstokenv1 "github.com/fairtier/workspace-api/proto/access_token/v1"
	"github.com/fairtier/workspace-api/proto/access_token/v1/accesstokenv1connect"
	alertwebhookv1 "github.com/fairtier/workspace-api/proto/alertwebhook/v1"
	assistv1 "github.com/fairtier/workspace-api/proto/assist/v1"
	"github.com/fairtier/workspace-api/proto/assist/v1/assistv1connect"
	boxrepov1 "github.com/fairtier/workspace-api/proto/boxrepo/v1"
	"github.com/fairtier/workspace-api/proto/boxrepo/v1/boxrepov1connect"
	lakekeeperuserv1 "github.com/fairtier/workspace-api/proto/lakekeeper_user/v1"
	"github.com/fairtier/workspace-api/proto/lakekeeper_user/v1/lakekeeperuserv1connect"
	notificationv1 "github.com/fairtier/workspace-api/proto/notification/v1"
	"github.com/fairtier/workspace-api/proto/notification/v1/notificationv1connect"
	oauthclientv1 "github.com/fairtier/workspace-api/proto/oauthclient/v1"
	"github.com/fairtier/workspace-api/proto/oauthclient/v1/oauthclientv1connect"
	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	"github.com/fairtier/workspace-api/proto/pipeline/v1/pipelinev1connect"
	pipelineassistv1 "github.com/fairtier/workspace-api/proto/pipeline_assist/v1"
	queryv1 "github.com/fairtier/workspace-api/proto/query/v1"
	"github.com/fairtier/workspace-api/proto/query/v1/queryv1connect"
	"github.com/fairtier/workspace-api/workspace"
)

// seen records who the handler behind the interceptor was called as.
type seen struct {
	user  core.UserID
	token *workspace.AccessToken
	calls int
}

func (s *seen) record(ctx context.Context) {
	s.calls++
	s.user = core.UserIDFromContext(ctx)
	s.token = AccessTokenFromContext(ctx)
}

type recordingPipelines struct {
	pipelinev1connect.UnimplementedPipelineServiceHandler
	seen *seen
}

func (h recordingPipelines) ListPipelines(ctx context.Context, _ *connect.Request[pipelinev1.ListPipelinesRequest]) (*connect.Response[pipelinev1.ListPipelinesResponse], error) {
	h.seen.record(ctx)
	return connect.NewResponse(&pipelinev1.ListPipelinesResponse{}), nil
}

type recordingBoxRepo struct {
	boxrepov1connect.UnimplementedBoxRepoServiceHandler
	seen *seen
}

func (h recordingBoxRepo) GetPushMirror(ctx context.Context, _ *connect.Request[boxrepov1.GetPushMirrorRequest]) (*connect.Response[boxrepov1.GetPushMirrorResponse], error) {
	h.seen.record(ctx)
	return connect.NewResponse(&boxrepov1.GetPushMirrorResponse{}), nil
}

func (h recordingBoxRepo) SetPushMirror(ctx context.Context, _ *connect.Request[boxrepov1.SetPushMirrorRequest]) (*connect.Response[boxrepov1.SetPushMirrorResponse], error) {
	h.seen.record(ctx)
	return connect.NewResponse(&boxrepov1.SetPushMirrorResponse{}), nil
}

type recordingNotifications struct {
	notificationv1connect.UnimplementedNotificationServiceHandler
	seen *seen
}

func (h recordingNotifications) StreamNotifications(ctx context.Context, _ *connect.Request[notificationv1.StreamNotificationsRequest], _ *connect.ServerStream[notificationv1.Notification]) error {
	h.seen.record(ctx)
	return nil
}

type tokenAuthEnv struct {
	url    string
	svc    *workspace.AccessTokenService
	dir    *workspace.StaticMemberDirectory
	seen   *seen
	signIn func(sub string) string
	client *http.Client
}

// newTokenAuthEnv mounts a few services behind NewWorkspaceAuthInterceptor:
// recording handlers where the interceptor's decision is what is under test,
// and the real refusing handlers with nil services (they must refuse before
// touching one).
func newTokenAuthEnv(t *testing.T, withTokens bool) *tokenAuthEnv {
	t.Helper()
	return newLimitedTokenAuthEnv(t, withTokens, nil)
}

// newLimitedTokenAuthEnv is newTokenAuthEnv with token rate limits.
func newLimitedTokenAuthEnv(t *testing.T, withTokens bool, limits *workspace.TokenRateLimiter) *tokenAuthEnv {
	t.Helper()
	jwks, sign := testJWKS(t)
	dir := &workspace.StaticMemberDirectory{Members: []workspace.Member{
		{Subject: "customer-acme/alice", Name: "alice"},
		{Subject: "customer-acme/bob", Name: "bob"},
	}}
	svc := &workspace.AccessTokenService{
		Workspaces: &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme", CasdoorOrg: "customer-acme"}},
		Tokens:     &workspace.MemoryAccessTokenStore{},
		Members:    dir,
	}
	var tokens AccessTokenAuthenticator
	if withTokens {
		tokens = svc
	}
	opts := connect.WithInterceptors(NewWorkspaceAuthInterceptor(
		core.UserAuth{JWKS: jwks, Issuer: patTestIssuer, Audiences: []string{"console-client"}}, tokens, limits))
	s := &seen{}
	mux := http.NewServeMux()
	mux.Handle(pipelinev1connect.NewPipelineServiceHandler(recordingPipelines{seen: s}, opts))
	mux.Handle(boxrepov1connect.NewBoxRepoServiceHandler(recordingBoxRepo{seen: s}, opts))
	mux.Handle(notificationv1connect.NewNotificationServiceHandler(recordingNotifications{seen: s}, opts))
	mux.Handle(accesstokenv1connect.NewAccessTokenServiceHandler(&AccessTokenServer{Service: svc}, opts))
	mux.Handle(lakekeeperuserv1connect.NewLakekeeperUserServiceHandler(&LakekeeperUserServer{}, opts))
	mux.Handle(oauthclientv1connect.NewOAuthClientServiceHandler(&OAuthClientServer{}, opts))
	mux.Handle(assistv1connect.NewAssistServiceHandler(assistv1connect.UnimplementedAssistServiceHandler{}, opts))
	// Unimplemented: a call the interceptor admits answers UNIMPLEMENTED.
	mux.Handle(queryv1connect.NewQueryServiceHandler(queryv1connect.UnimplementedQueryServiceHandler{}, opts))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &tokenAuthEnv{
		url: srv.URL, svc: svc, dir: dir, seen: s, client: srv.Client(),
		signIn: func(sub string) string {
			return sign(jwt.MapClaims{
				"sub": sub, "iss": patTestIssuer, "aud": "console-client", "tokenType": "access-token",
				"exp": time.Now().Add(time.Hour).Unix(),
			})
		},
	}
}

func (e *tokenAuthEnv) mint(t *testing.T, owner core.UserID, scopes ...string) (*workspace.AccessToken, string) {
	t.Helper()
	tok, secret, err := e.svc.CreateAccessToken(context.Background(), owner, workspace.CreateAccessTokenInput{Name: "ci", Scopes: scopes})
	if err != nil {
		t.Fatal(err)
	}
	return tok, secret
}

func wantCode(t *testing.T, what string, err error, want connect.Code) {
	t.Helper()
	if want == 0 {
		if err != nil {
			t.Errorf("%s: %v, want success", what, err)
		}
		return
	}
	if got := connect.CodeOf(err); err == nil || got != want {
		t.Errorf("%s: err = %v (%v), want %v", what, err, got, want)
	}
}

func TestWorkspaceAuth_ManageTokenActsAsItsOwner(t *testing.T) {
	env := newTokenAuthEnv(t, true)
	tok, secret := env.mint(t, "customer-acme/alice", workspace.ScopeWorkspaceManage)
	pipelines := pipelinev1connect.NewPipelineServiceClient(env.client, env.url)

	_, err := pipelines.ListPipelines(context.Background(), withBearer(&pipelinev1.ListPipelinesRequest{}, secret))
	wantCode(t, "ListPipelines with a manage token", err, 0)
	if env.seen.user != "customer-acme/alice" || env.seen.token == nil || env.seen.token.ID != tok.ID {
		t.Errorf("handler ran as %q with token %+v, want alice's token %s", env.seen.user, env.seen.token, tok.ID)
	}

	// A sign-in still works the way it did, and carries no token.
	_, err = pipelines.ListPipelines(context.Background(), withBearer(&pipelinev1.ListPipelinesRequest{}, env.signIn("customer-acme/bob")))
	wantCode(t, "ListPipelines with a sign-in", err, 0)
	if env.seen.user != "customer-acme/bob" || env.seen.token != nil {
		t.Errorf("sign-in: handler ran as %q with token %+v", env.seen.user, env.seen.token)
	}

	// Streams are authenticated the same way.
	stream, err := notificationv1connect.NewNotificationServiceClient(env.client, env.url).
		StreamNotifications(context.Background(), withBearer(&notificationv1.StreamNotificationsRequest{}, secret))
	if err != nil {
		t.Fatal(err)
	}
	for stream.Receive() {
	}
	wantCode(t, "StreamNotifications with a manage token", stream.Err(), 0)
	if env.seen.token == nil || env.seen.token.ID != tok.ID {
		t.Errorf("stream: handler saw token %+v", env.seen.token)
	}
}

func TestWorkspaceAuth_AgentTokensStayOnMCP(t *testing.T) {
	env := newTokenAuthEnv(t, true)
	pipelines := pipelinev1connect.NewPipelineServiceClient(env.client, env.url)
	for _, scope := range []string{workspace.ScopeWorkspaceRead, workspace.ScopeWorkspaceWrite} {
		_, secret := env.mint(t, "customer-acme/alice", scope)
		_, err := pipelines.ListPipelines(context.Background(), withBearer(&pipelinev1.ListPipelinesRequest{}, secret))
		wantCode(t, scope+" token on the API", err, connect.CodePermissionDenied)
	}
	if env.seen.calls != 0 {
		t.Errorf("an agent token reached a handler %d times", env.seen.calls)
	}
}

func TestWorkspaceAuth_RefusesBadTokens(t *testing.T) {
	env := newTokenAuthEnv(t, true)
	ctx := context.Background()
	pipelines := pipelinev1connect.NewPipelineServiceClient(env.client, env.url)

	revoked, revokedSecret := env.mint(t, "customer-acme/alice", workspace.ScopeWorkspaceManage)
	if err := env.svc.RevokeAccessToken(ctx, "customer-acme/alice", revoked.ID); err != nil {
		t.Fatal(err)
	}
	_, bobSecret := env.mint(t, "customer-acme/bob", workspace.ScopeWorkspaceManage)
	env.dir.Members = env.dir.Members[:1] // bob leaves the workspace

	for name, bearer := range map[string]string{
		"unknown":       "ftw_" + strings.Repeat("ab", 32),
		"revoked":       revokedSecret,
		"owner removed": bobSecret,
		"malformed":     "ftw_nothex",
	} {
		_, err := pipelines.ListPipelines(ctx, withBearer(&pipelinev1.ListPipelinesRequest{}, bearer))
		wantCode(t, name, err, connect.CodeUnauthenticated)
	}

	// The member list being unreachable is not a removal: retryable.
	_, aliceSecret := env.mint(t, "customer-acme/alice", workspace.ScopeWorkspaceManage)
	env.svc.Members = failingDirectory{}
	_, err := pipelines.ListPipelines(ctx, withBearer(&pipelinev1.ListPipelinesRequest{}, aliceSecret))
	wantCode(t, "member list down", err, connect.CodeUnavailable)

	if env.seen.calls != 0 {
		t.Errorf("a refused token reached a handler %d times", env.seen.calls)
	}
}

type failingDirectory struct{}

func (failingDirectory) GetMember(context.Context, core.UserID) (*workspace.Member, error) {
	return nil, errors.New("casdoor down")
}

func TestWorkspaceAuth_NoTokenServiceRefusesTokens(t *testing.T) {
	env := newTokenAuthEnv(t, false)
	_, secret := env.mint(t, "customer-acme/alice", workspace.ScopeWorkspaceManage)
	_, err := pipelinev1connect.NewPipelineServiceClient(env.client, env.url).
		ListPipelines(context.Background(), withBearer(&pipelinev1.ListPipelinesRequest{}, secret))
	wantCode(t, "manage token without a token service", err, connect.CodeUnauthenticated)
}

// The RPCs no token may call: minting, revoking or granting, sending the
// repository elsewhere, replacing the OAuth app, and spending inference.
func TestWorkspaceAuth_ManageTokenRefusals(t *testing.T) {
	env := newTokenAuthEnv(t, true)
	ctx := context.Background()
	_, secret := env.mint(t, "customer-acme/alice", workspace.ScopeWorkspaceManage)

	tokens := accesstokenv1connect.NewAccessTokenServiceClient(env.client, env.url)
	_, err := tokens.CreateAccessToken(ctx, withBearer(&accesstokenv1.CreateAccessTokenRequest{Name: "next", Scopes: []string{workspace.ScopeWorkspaceManage}}, secret))
	wantCode(t, "CreateAccessToken", err, connect.CodePermissionDenied)
	_, err = tokens.ListAccessTokens(ctx, withBearer(&accesstokenv1.ListAccessTokensRequest{}, secret))
	wantCode(t, "ListAccessTokens", err, connect.CodePermissionDenied)
	_, err = tokens.RevokeWorkspaceAccessToken(ctx, withBearer(&accesstokenv1.RevokeWorkspaceAccessTokenRequest{Id: "x"}, secret))
	wantCode(t, "RevokeWorkspaceAccessToken", err, connect.CodePermissionDenied)

	users := lakekeeperuserv1connect.NewLakekeeperUserServiceClient(env.client, env.url)
	_, err = users.AddUser(ctx, withBearer(&lakekeeperuserv1.AddUserRequest{Name: "x", Role: "admin", WarehouseName: "w"}, secret))
	wantCode(t, "AddUser", err, connect.CodePermissionDenied)
	_, err = users.ListUsers(ctx, withBearer(&lakekeeperuserv1.ListUsersRequest{}, secret))
	wantCode(t, "ListUsers", err, connect.CodePermissionDenied)

	repos := boxrepov1connect.NewBoxRepoServiceClient(env.client, env.url)
	_, err = repos.SetPushMirror(ctx, withBearer(&boxrepov1.SetPushMirrorRequest{Repo: "rill", RemoteUrl: "https://example.test/x.git"}, secret))
	wantCode(t, "SetPushMirror", err, connect.CodePermissionDenied)
	_, err = repos.GetPushMirror(ctx, withBearer(&boxrepov1.GetPushMirrorRequest{Repo: "rill"}, secret))
	wantCode(t, "GetPushMirror", err, 0)

	oauth := oauthclientv1connect.NewOAuthClientServiceClient(env.client, env.url)
	_, err = oauth.SetOAuthClient(ctx, withBearer(&oauthclientv1.SetOAuthClientRequest{ClientId: "id", ClientSecret: "s"}, secret))
	wantCode(t, "SetOAuthClient", err, connect.CodePermissionDenied)

	assist := assistv1connect.NewAssistServiceClient(env.client, env.url)
	_, err = assist.DraftSql(ctx, withBearer(&assistv1.DraftSqlRequest{}, secret))
	wantCode(t, "DraftSql", err, connect.CodePermissionDenied)

	if env.seen.calls != 1 { // GetPushMirror only
		t.Errorf("handlers ran %d times, want 1 (GetPushMirror)", env.seen.calls)
	}
}

// The refusing handlers refuse a token themselves, whatever the interceptor
// let through: a wiring mistake must not reopen them.
func TestRefusingHandlersRefuseTokensThemselves(t *testing.T) {
	ctx := ContextWithAccessToken(context.Background(), &workspace.AccessToken{
		ID: "t", UserSub: "customer-acme/alice", Scopes: []string{workspace.ScopeWorkspaceManage},
	})
	_, err := (&AccessTokenServer{}).CreateAccessToken(ctx, connect.NewRequest(&accesstokenv1.CreateAccessTokenRequest{}))
	wantCode(t, "AccessTokenServer.CreateAccessToken", err, connect.CodePermissionDenied)
	_, err = (&LakekeeperUserServer{}).AddUser(ctx, connect.NewRequest(&lakekeeperuserv1.AddUserRequest{Name: "x", Role: "admin", WarehouseName: "w"}))
	wantCode(t, "LakekeeperUserServer.AddUser", err, connect.CodePermissionDenied)
	_, err = (&LakekeeperUserServer{}).RemoveUser(ctx, connect.NewRequest(&lakekeeperuserv1.RemoveUserRequest{UserId: "x"}))
	wantCode(t, "LakekeeperUserServer.RemoveUser", err, connect.CodePermissionDenied)
	_, err = (&LakekeeperUserServer{}).RotateUserSecret(ctx, connect.NewRequest(&lakekeeperuserv1.RotateUserSecretRequest{UserId: "x"}))
	wantCode(t, "LakekeeperUserServer.RotateUserSecret", err, connect.CodePermissionDenied)
	_, err = (&LakekeeperUserServer{}).ListUsers(ctx, connect.NewRequest(&lakekeeperuserv1.ListUsersRequest{}))
	wantCode(t, "LakekeeperUserServer.ListUsers", err, connect.CodePermissionDenied)
	_, err = (&BoxRepoServer{}).SetPushMirror(ctx, connect.NewRequest(&boxrepov1.SetPushMirrorRequest{}))
	wantCode(t, "BoxRepoServer.SetPushMirror", err, connect.CodePermissionDenied)
	_, err = (&OAuthClientServer{}).SetOAuthClient(ctx, connect.NewRequest(&oauthclientv1.SetOAuthClientRequest{}))
	wantCode(t, "OAuthClientServer.SetOAuthClient", err, connect.CodePermissionDenied)
	_, err = (&AssistServer{}).DraftSql(ctx, connect.NewRequest(&assistv1.DraftSqlRequest{}))
	wantCode(t, "AssistServer.DraftSql", err, connect.CodePermissionDenied)
	hooks := &AlertWebhookServer{}
	_, err = hooks.GetAlertWebhook(ctx, connect.NewRequest(&alertwebhookv1.GetAlertWebhookRequest{}))
	wantCode(t, "AlertWebhookServer.GetAlertWebhook", err, connect.CodePermissionDenied)
	_, err = hooks.SetAlertWebhook(ctx, connect.NewRequest(&alertwebhookv1.SetAlertWebhookRequest{Url: "https://hooks.example.com/x", ExpectedVersion: "0"}))
	wantCode(t, "AlertWebhookServer.SetAlertWebhook", err, connect.CodePermissionDenied)
	_, err = hooks.DeleteAlertWebhook(ctx, connect.NewRequest(&alertwebhookv1.DeleteAlertWebhookRequest{ExpectedVersion: "0"}))
	wantCode(t, "AlertWebhookServer.DeleteAlertWebhook", err, connect.CodePermissionDenied)
	_, err = hooks.TestAlertWebhook(ctx, connect.NewRequest(&alertwebhookv1.TestAlertWebhookRequest{}))
	wantCode(t, "AlertWebhookServer.TestAlertWebhook", err, connect.CodePermissionDenied)
	_, err = (&PipelineAssistServer{}).DraftPipeline(ctx, connect.NewRequest(&pipelineassistv1.DraftPipelineRequest{}))
	wantCode(t, "PipelineAssistServer.DraftPipeline", err, connect.CodePermissionDenied)

	// A token-shaped bearer is refused even with no token in the context.
	req := connect.NewRequest(&boxrepov1.SetPushMirrorRequest{})
	req.Header().Set("Authorization", "Bearer ftw_"+strings.Repeat("ab", 32))
	_, err = (&BoxRepoServer{}).SetPushMirror(core.ContextWithUserID(context.Background(), "customer-acme/alice"), req)
	wantCode(t, "SetPushMirror with a token bearer", err, connect.CodePermissionDenied)
}

// Every RPC of the public workspace services is classified: allowed for a
// manage token, or refused on purpose. A new RPC — also one added to a
// service whose other RPCs are allowed — fails this test until someone
// decides which, so the allowlist cannot silently grow.
func TestAccessTokenRPCs_EveryRPCClassified(t *testing.T) {
	// Not on the public mux behind the interceptor: the health check takes
	// no credential, and BoxCredentialService is served on the internal mux.
	skip := []string{"workspace_health.v1.", "boxcredential.v1."}
	var procedures []string
	protoregistry.GlobalFiles.RangeFiles(func(fd protoreflect.FileDescriptor) bool {
		opts, _ := fd.Options().(*descriptorpb.FileOptions)
		if !strings.HasPrefix(opts.GetGoPackage(), "github.com/fairtier/workspace-api/proto/") {
			return true
		}
		for i := range fd.Services().Len() {
			sd := fd.Services().Get(i)
			name := string(sd.FullName())
			if slices.ContainsFunc(skip, func(p string) bool { return strings.HasPrefix(name, p) }) {
				continue
			}
			for j := range sd.Methods().Len() {
				procedures = append(procedures, "/"+name+"/"+string(sd.Methods().Get(j).Name()))
			}
		}
		return true
	})
	if len(procedures) < 70 {
		t.Fatalf("found only %d workspace RPCs; the registry walk is broken", len(procedures))
	}
	for _, p := range procedures {
		allowed, refused := AccessTokenMayCall(p), procedureMatches(accessTokenRefused, p)
		switch {
		case allowed && refused:
			t.Errorf("%s is both allowed and refused", p)
		case !allowed && !refused:
			t.Errorf("%s is neither allowed nor refused for a workspace:manage token: add it to accessTokenRPCs or accessTokenRefused", p)
		}
	}
	// A typo on the allowlist would refuse the RPC it meant (fail-safe),
	// but it would also leave the real one looking deliberately classified.
	for p := range accessTokenRPCs {
		if !slices.Contains(procedures, p) {
			t.Errorf("accessTokenRPCs names %s, which no workspace service has", p)
		}
	}
	for _, p := range []string{
		pipelinev1connect.PipelineServiceGetPipelineConfigsProcedure,
		pipelinev1connect.PipelineServiceReportPipelineRunProcedure,
		accesstokenv1connect.AccessTokenServiceCreateAccessTokenProcedure,
		lakekeeperuserv1connect.LakekeeperUserServiceAddUserProcedure,
		lakekeeperuserv1connect.LakekeeperUserServiceRotateUserSecretProcedure,
		boxrepov1connect.BoxRepoServiceSetPushMirrorProcedure,
		oauthclientv1connect.OAuthClientServiceSetOAuthClientProcedure,
	} {
		if AccessTokenMayCall(p) {
			t.Errorf("%s is allowed for a token", p)
		}
	}
}

// An inspect token reads through the API as its owner, and is refused, before
// any handler runs, on everything that writes, triggers, runs SQL or is off
// the manage allowlist altogether.
func TestWorkspaceAuth_InspectTokenOnlyReads(t *testing.T) {
	env := newTokenAuthEnv(t, true)
	ctx := context.Background()
	tok, secret := env.mint(t, "customer-acme/alice", workspace.ScopeWorkspaceInspect)

	pipelines := pipelinev1connect.NewPipelineServiceClient(env.client, env.url)
	_, err := pipelines.ListPipelines(ctx, withBearer(&pipelinev1.ListPipelinesRequest{}, secret))
	wantCode(t, "ListPipelines with an inspect token", err, 0)
	if env.seen.user != "customer-acme/alice" || env.seen.token == nil || env.seen.token.ID != tok.ID {
		t.Errorf("handler ran as %q with token %+v, want alice's token %s", env.seen.user, env.seen.token, tok.ID)
	}
	reached := env.seen.calls

	// Reads a plan has no use for: on the manage allowlist, not inspect's.
	// Their handlers here record a call, so reaching one would show.
	repos := boxrepov1connect.NewBoxRepoServiceClient(env.client, env.url)
	_, err = repos.GetPushMirror(ctx, withBearer(&boxrepov1.GetPushMirrorRequest{Repo: "rill"}, secret))
	wantCode(t, "GetPushMirror", err, connect.CodePermissionDenied)
	stream, err := notificationv1connect.NewNotificationServiceClient(env.client, env.url).
		StreamNotifications(ctx, withBearer(&notificationv1.StreamNotificationsRequest{}, secret))
	if err == nil {
		for stream.Receive() {
		}
		err = stream.Err()
	}
	wantCode(t, "StreamNotifications", err, connect.CodePermissionDenied)

	// Writes, triggers and deletes: on the manage allowlist, not inspect's.
	// The handlers behind them are Unimplemented, so reaching one would
	// answer UNIMPLEMENTED, not PERMISSION_DENIED.
	_, err = pipelines.CreatePipeline(ctx, withBearer(&pipelinev1.CreatePipelineRequest{}, secret))
	wantCode(t, "CreatePipeline", err, connect.CodePermissionDenied)
	_, err = pipelines.DeletePipeline(ctx, withBearer(&pipelinev1.DeletePipelineRequest{}, secret))
	wantCode(t, "DeletePipeline", err, connect.CodePermissionDenied)
	_, err = pipelines.TriggerPipeline(ctx, withBearer(&pipelinev1.TriggerPipelineRequest{}, secret))
	wantCode(t, "TriggerPipeline", err, connect.CodePermissionDenied)
	_, err = repos.PutFile(ctx, withBearer(&boxrepov1.PutFileRequest{}, secret))
	wantCode(t, "PutFile", err, connect.CodePermissionDenied)
	// Off every token's list.
	_, err = repos.SetPushMirror(ctx, withBearer(&boxrepov1.SetPushMirrorRequest{Repo: "rill", RemoteUrl: "https://example.test/x.git"}, secret))
	wantCode(t, "SetPushMirror", err, connect.CodePermissionDenied)
	_, err = accesstokenv1connect.NewAccessTokenServiceClient(env.client, env.url).
		CreateAccessToken(ctx, withBearer(&accesstokenv1.CreateAccessTokenRequest{Name: "next", Scopes: []string{workspace.ScopeWorkspaceManage}}, secret))
	wantCode(t, "CreateAccessToken", err, connect.CodePermissionDenied)

	if env.seen.calls != reached {
		t.Errorf("a refused inspect call reached a handler (%d calls, want %d)", env.seen.calls, reached)
	}

	// The catalog reads are admitted; SQL is not.
	queries := queryv1connect.NewQueryServiceClient(env.client, env.url)
	_, err = queries.ListTables(ctx, withBearer(&queryv1.ListTablesRequest{}, secret))
	wantCode(t, "ListTables", err, connect.CodeUnimplemented)
	_, err = queries.DescribeTable(ctx, withBearer(&queryv1.DescribeTableRequest{}, secret))
	wantCode(t, "DescribeTable", err, connect.CodeUnimplemented)
	_, err = queries.ExecuteQuery(ctx, withBearer(&queryv1.ExecuteQueryRequest{Sql: "SELECT 1"}, secret))
	wantCode(t, "ExecuteQuery", err, connect.CodePermissionDenied)
}

// An inspect token's admitted query-class call spends the query budget, and
// a call refused for its scope spends nothing.
func TestWorkspaceAuth_InspectTokenRateBudget(t *testing.T) {
	limits := workspace.NewTokenRateLimiter(workspace.TokenRateLimits{
		Budgets: map[workspace.RateClass]workspace.RateBudget{workspace.RateQuery: {PerMinute: 1, Burst: 1}},
	}, nil)
	env := newLimitedTokenAuthEnv(t, true, limits)
	ctx := context.Background()
	_, secret := env.mint(t, "customer-acme/alice", workspace.ScopeWorkspaceInspect)
	queries := queryv1connect.NewQueryServiceClient(env.client, env.url)

	// Refused calls first: if they spent the budget, the admitted one after
	// them would be limited.
	for range 3 {
		_, err := queries.ExecuteQuery(ctx, withBearer(&queryv1.ExecuteQueryRequest{Sql: "SELECT 1"}, secret))
		wantCode(t, "ExecuteQuery", err, connect.CodePermissionDenied)
	}
	_, err := queries.ListTables(ctx, withBearer(&queryv1.ListTablesRequest{}, secret))
	wantCode(t, "first ListTables", err, connect.CodeUnimplemented)
	_, err = queries.DescribeTable(ctx, withBearer(&queryv1.DescribeTableRequest{}, secret))
	wantCode(t, "DescribeTable over the query budget", err, connect.CodeResourceExhausted)
}

// Every read and query on the manage allowlist is decided for an inspect
// token: on its allowlist or refused on purpose, never both, so a read added
// for manage later fails here until someone decides whether a pull request's
// plan may have it. Writes and triggers are never on it, and everything on
// it is named as a read and is on the manage allowlist (which spends its
// rate class).
func TestAccessTokenInspectRPCs_EveryReadDecided(t *testing.T) {
	reads := regexp.MustCompile(`/(Get|List|Describe)[A-Z][A-Za-z]*$`)
	for p, class := range accessTokenRPCs {
		allowed, refused := InspectTokenMayCall(p), slices.Contains(accessTokenInspectRefused, p)
		switch {
		case class != workspace.RateRead && class != workspace.RateQuery:
			if allowed || refused {
				t.Errorf("%s (class %s) is on an inspect list; writes and triggers never are", p, class)
			}
		case allowed && refused:
			t.Errorf("%s is both allowed and refused for an inspect token", p)
		case !allowed && !refused:
			t.Errorf("%s (class %s) is undecided for an inspect token: add it to inspectscope or accessTokenInspectRefused", p, class)
		}
	}
	for _, p := range inspectscope.Procedures() {
		if !AccessTokenMayCall(p) {
			t.Errorf("%s is on the inspect list but not the manage allowlist", p)
		}
		if !reads.MatchString(p) {
			t.Errorf("%s is on the inspect list but is not named as a read", p)
		}
	}
	for _, p := range accessTokenInspectRefused {
		if !AccessTokenMayCall(p) {
			t.Errorf("accessTokenInspectRefused names %s, which is not on the manage allowlist", p)
		}
	}
	// What terraform-provider-fairtier reads, and the catalog.
	for _, p := range []string{
		pipelinev1connect.PipelineServiceGetPipelineProcedure,
		pipelinev1connect.PipelineServiceListPipelinesProcedure,
		"/transformation.v1.TransformationService/GetTransformation",
		"/workflow.v1.WorkflowService/ListWorkflows",
		"/connection.v1.ConnectionService/GetConnection",
		"/warehouse.v1.WarehouseService/ListWarehouses",
		queryv1connect.QueryServiceListTablesProcedure,
		queryv1connect.QueryServiceDescribeTableProcedure,
	} {
		if !InspectTokenMayCall(p) {
			t.Errorf("%s is refused for an inspect token", p)
		}
	}
	// What a plan has no use for, and never a write or SQL.
	for _, p := range []string{
		queryv1connect.QueryServiceExecuteQueryProcedure,
		boxrepov1connect.BoxRepoServiceGetFileProcedure,
		boxrepov1connect.BoxRepoServiceGetPushMirrorProcedure,
		"/audit.v1.AuditService/ListAuditEvents",
		"/notification.v1.NotificationService/StreamNotifications",
		"/machine.v1.MachineService/GetMachineStatus",
		"/workflow.v1.WorkflowService/ListWorkflowRuns",
		pipelinev1connect.PipelineServiceTestSourceConnectionProcedure,
		pipelinev1connect.PipelineServiceUpdatePipelineProcedure,
		boxrepov1connect.BoxRepoServiceSetPushMirrorProcedure,
		accesstokenv1connect.AccessTokenServiceListAccessTokensProcedure,
		"/member.v1.MemberService/WhoAmI",
	} {
		if InspectTokenMayCall(p) {
			t.Errorf("%s is allowed for an inspect token", p)
		}
	}
}

// access_token.proto tells clients what no token may call: its comment on
// AccessTokenService names, as whole words, every service and RPC on
// accessTokenRefused, so the published comment cannot fall behind the code.
// The worker's RPCs, refused to every caller of the public port, are named
// as a group, and listed here by name so a new refused RPC is not exempt by
// accident.
func TestAccessTokenRefused_NamedInTheProto(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "proto", "access_token.proto"))
	if err != nil {
		t.Fatal(err)
	}
	src := string(raw)
	end := strings.Index(src, "\nservice AccessTokenService")
	if end < 0 {
		t.Fatal("no AccessTokenService in access_token.proto")
	}
	var comment []string
	for _, line := range strings.Split(src[:end], "\n") {
		if c, ok := strings.CutPrefix(strings.TrimSpace(line), "//"); ok {
			comment = append(comment, c)
		}
	}
	text := strings.Join(strings.Fields(strings.Join(comment, " ")), " ")
	if !strings.Contains(text, "the worker's RPCs") {
		t.Error(`the AccessTokenService comment does not mention "the worker's RPCs"`)
	}
	worker := []string{
		"/pipeline.v1.PipelineService/GetPendingSourceTests",
		"/pipeline.v1.PipelineService/GetPipelineConfigs",
		"/pipeline.v1.PipelineService/ReportPipelineRun",
		"/pipeline.v1.PipelineService/ReportSourceTest",
		"/transformation.v1.TransformationService/GetTransformationConfigs",
		"/transformation.v1.TransformationService/ReportTransformationRun",
		"/workflow.v1.WorkflowService/GetWorkflowConfigs",
		"/workflow.v1.WorkflowService/ReportWorkflowRun",
	}
	for _, p := range accessTokenRefused {
		if slices.Contains(worker, p) {
			continue
		}
		parts := strings.Split(strings.Trim(p, "/"), "/")
		name := parts[0][strings.LastIndex(parts[0], ".")+1:]
		if len(parts) == 2 && parts[1] != "" {
			name += "." + parts[1]
		}
		if !regexp.MustCompile(`(^|[^\w.])` + regexp.QuoteMeta(name) + `([^\w.]|$)`).MatchString(text) {
			t.Errorf("the AccessTokenService comment does not name %s, which no token may call (%s)", name, p)
		}
	}
}

// A workspace-owned manage token acts as its own principal and outlives its
// creator; a sign-in cannot claim that principal.
func TestWorkspaceAuth_WorkspaceOwnedToken(t *testing.T) {
	env := newTokenAuthEnv(t, true)
	ctx := context.Background()
	env.dir.Add(workspace.Member{Subject: "customer-acme/admin", Name: "admin", Admin: true})
	tok, secret, err := env.svc.CreateWorkspaceAccessToken(ctx, "customer-acme/admin", workspace.CreateAccessTokenInput{Name: "terraform", Scopes: []string{workspace.ScopeWorkspaceManage}})
	if err != nil {
		t.Fatal(err)
	}
	env.dir.Remove("customer-acme/admin")

	pipelines := pipelinev1connect.NewPipelineServiceClient(env.client, env.url)
	_, err = pipelines.ListPipelines(ctx, withBearer(&pipelinev1.ListPipelinesRequest{}, secret))
	wantCode(t, "workspace token after its creator left", err, 0)
	if env.seen.user != tok.Principal() || env.seen.user == "customer-acme/admin" {
		t.Errorf("handler ran as %q, want the token's principal %q", env.seen.user, tok.Principal())
	}

	calls := env.seen.calls
	forged := env.signIn(string(tok.Principal()))
	_, err = pipelines.ListPipelines(ctx, withBearer(&pipelinev1.ListPipelinesRequest{}, forged))
	wantCode(t, "sign-in claiming a token principal", err, connect.CodeUnauthenticated)
	stream, err := notificationv1connect.NewNotificationServiceClient(env.client, env.url).
		StreamNotifications(ctx, withBearer(&notificationv1.StreamNotificationsRequest{}, forged))
	if err == nil {
		for stream.Receive() {
		}
		err = stream.Err()
	}
	wantCode(t, "stream sign-in claiming a token principal", err, connect.CodeUnauthenticated)
	if env.seen.calls != calls {
		t.Error("a sign-in claiming a token principal reached a handler")
	}
}

func TestWorkspaceAuth_TokenRateLimits(t *testing.T) {
	limits := workspace.NewTokenRateLimiter(workspace.TokenRateLimits{
		Budgets: map[workspace.RateClass]workspace.RateBudget{
			workspace.RateRead:    {PerMinute: 1, Burst: 2},
			workspace.RateTrigger: {PerMinute: 1, Burst: 1},
		},
		OwnerFactor: 1.5,
	}, nil)
	env := newLimitedTokenAuthEnv(t, true, limits)
	ctx := context.Background()
	pipelines := pipelinev1connect.NewPipelineServiceClient(env.client, env.url)
	_, secret := env.mint(t, "customer-acme/alice", workspace.ScopeWorkspaceManage)
	list := func(bearer string) error {
		_, err := pipelines.ListPipelines(ctx, withBearer(&pipelinev1.ListPipelinesRequest{}, bearer))
		return err
	}

	wantCode(t, "first read", list(secret), 0)
	wantCode(t, "second read", list(secret), 0)
	err := list(secret)
	wantCode(t, "third read", err, connect.CodeResourceExhausted)
	var cerr *connect.Error
	if !errors.As(err, &cerr) || cerr.Meta().Get("Retry-After") == "" {
		t.Fatalf("refusal carries no Retry-After: %v", err)
	}
	if s, _ := strconv.Atoi(cerr.Meta().Get("Retry-After")); s < 1 || s > 60 {
		t.Errorf("Retry-After = %q, want 1..60 seconds", cerr.Meta().Get("Retry-After"))
	}

	// Another class has its own budget.
	_, err = pipelines.TriggerPipeline(ctx, withBearer(&pipelinev1.TriggerPipelineRequest{}, secret))
	if connect.CodeOf(err) == connect.CodeResourceExhausted {
		t.Errorf("a trigger was refused for the reads' budget: %v", err)
	}

	// A second token of the same owner has its own bucket, but the owner's
	// cap (3 reads) is shared: one more read, then refused for the owner.
	_, second := env.mint(t, "customer-acme/alice", workspace.ScopeWorkspaceManage)
	wantCode(t, "second token's first read", list(second), 0)
	err = list(second)
	wantCode(t, "second token past the owner's cap", err, connect.CodeResourceExhausted)
	if !strings.Contains(err.Error(), "this person's credentials") {
		t.Errorf("owner refusal = %v, want it to name the person's cap", err)
	}

	// A sign-in is never limited.
	for i := range 5 {
		wantCode(t, fmt.Sprintf("sign-in read %d", i), list(env.signIn("customer-acme/alice")), 0)
	}
}
