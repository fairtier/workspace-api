package server

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/proto/access_token/v1/accesstokenv1connect"
	"github.com/fairtier/workspace-api/proto/assist/v1/assistv1connect"
	"github.com/fairtier/workspace-api/proto/boxrepo/v1/boxrepov1connect"
	"github.com/fairtier/workspace-api/proto/connection/v1/connectionv1connect"
	"github.com/fairtier/workspace-api/proto/dashboard/v1/dashboardv1connect"
	"github.com/fairtier/workspace-api/proto/demo/v1/demov1connect"
	"github.com/fairtier/workspace-api/proto/lakekeeper_user/v1/lakekeeperuserv1connect"
	"github.com/fairtier/workspace-api/proto/notification/v1/notificationv1connect"
	"github.com/fairtier/workspace-api/proto/oauthclient/v1/oauthclientv1connect"
	"github.com/fairtier/workspace-api/proto/pipeline/v1/pipelinev1connect"
	"github.com/fairtier/workspace-api/proto/pipeline_assist/v1/pipelineassistv1connect"
	"github.com/fairtier/workspace-api/proto/query/v1/queryv1connect"
	"github.com/fairtier/workspace-api/proto/snapshot/v1/snapshotv1connect"
	"github.com/fairtier/workspace-api/proto/transformation/v1/transformationv1connect"
	"github.com/fairtier/workspace-api/proto/warehouse/v1/warehousev1connect"
	"github.com/fairtier/workspace-api/proto/workflow/v1/workflowv1connect"
	"github.com/fairtier/workspace-api/workspace"
)

// Machine access to the ConnectRPC API: a workspace access token (ftw_…) with
// the workspace:manage scope, for a script, a CI job or an IaC run. The rule it
// keeps is the one that kept every access token off this API before: a leaked
// token must not be able to mint its successors, revoke anything, or grant
// anyone access. So:
//
//   - Only workspace:manage is accepted here. An agent's token (read, write)
//     is refused; it belongs to /mcp, which in turn refuses manage.
//   - What a manage token may call is an allowlist (accessTokenRPCs), so a
//     service added later is refused until someone decides otherwise.
//   - Never on the list: AccessTokenService (mint, list, revoke tokens),
//     LakekeeperUserService (creates catalog users and hands out their client
//     secrets), SetPushMirror (sends a whole repository to an address of the
//     caller's choosing) and SetOAuthClient (replaces the OAuth application
//     every Google pipeline signs in through). The assist services are off it
//     too: they spend inference the workspace's host may be paying for, and
//     a machine has no use for a draft.
//
// The handlers behind the refused RPCs also refuse a token themselves
// (refuseAccessToken), so a wiring mistake does not reopen them.

// AccessTokenAuthenticator verifies a workspace access token.
// workspace.AccessTokenService implements it.
type AccessTokenAuthenticator interface {
	AuthenticateAccessToken(ctx context.Context, secret string) (*workspace.AccessToken, error)
}

// accessTokenRPCs is what a workspace:manage token may call: whole services
// (a key ending in "/") or single procedures. Anything not matched is refused.
var accessTokenRPCs = []string{
	"/" + pipelinev1connect.PipelineServiceName + "/",
	"/" + transformationv1connect.TransformationServiceName + "/",
	"/" + workflowv1connect.WorkflowServiceName + "/",
	"/" + warehousev1connect.WarehouseServiceName + "/",
	"/" + connectionv1connect.ConnectionServiceName + "/",
	"/" + snapshotv1connect.SnapshotServiceName + "/",
	"/" + notificationv1connect.NotificationServiceName + "/",
	"/" + queryv1connect.QueryServiceName + "/",
	"/" + dashboardv1connect.DashboardServiceName + "/",
	"/" + demov1connect.DemoServiceName + "/",
	boxrepov1connect.BoxRepoServiceListFilesProcedure,
	boxrepov1connect.BoxRepoServiceGetFileProcedure,
	boxrepov1connect.BoxRepoServicePutFileProcedure,
	boxrepov1connect.BoxRepoServiceListFileHistoryProcedure,
	boxrepov1connect.BoxRepoServiceGetFileAtRefProcedure,
	boxrepov1connect.BoxRepoServiceGetPushMirrorProcedure,
	boxrepov1connect.BoxRepoServiceDeletePushMirrorProcedure,
	boxrepov1connect.BoxRepoServiceSyncPushMirrorProcedure,
	oauthclientv1connect.OAuthClientServiceGetOAuthClientProcedure,
	oauthclientv1connect.OAuthClientServiceDeleteOAuthClientProcedure,
}

// accessTokenRefused names what a manage token is refused on purpose, for the
// test that every mounted RPC is classified. It is not consulted at runtime:
// anything off accessTokenRPCs is refused whether or not it is listed here.
var accessTokenRefused = []string{
	"/" + accesstokenv1connect.AccessTokenServiceName + "/",
	"/" + lakekeeperuserv1connect.LakekeeperUserServiceName + "/",
	"/" + assistv1connect.AssistServiceName + "/",
	"/" + pipelineassistv1connect.PipelineAssistServiceName + "/",
	boxrepov1connect.BoxRepoServiceSetPushMirrorProcedure,
	oauthclientv1connect.OAuthClientServiceSetOAuthClientProcedure,
}

func procedureMatches(list []string, procedure string) bool {
	for _, p := range list {
		if (strings.HasSuffix(p, "/") && strings.HasPrefix(procedure, p)) || p == procedure {
			return true
		}
	}
	return false
}

// AccessTokenMayCall reports whether a workspace:manage token may call the
// procedure ("/<service>/<method>").
func AccessTokenMayCall(procedure string) bool {
	return procedureMatches(accessTokenRPCs, procedure)
}

type accessTokenKey struct{}

// AccessTokenFromContext returns the access token that authenticated this
// request, or nil when a person's sign-in did (or nothing did).
func AccessTokenFromContext(ctx context.Context) *workspace.AccessToken {
	t, _ := ctx.Value(accessTokenKey{}).(*workspace.AccessToken)
	return t
}

// ContextWithAccessToken returns a context as the auth interceptor leaves it
// after an access token authenticated the request. For handler tests.
func ContextWithAccessToken(ctx context.Context, t *workspace.AccessToken) context.Context {
	ctx = context.WithValue(ctx, accessTokenKey{}, t)
	ctx = core.ContextWithUserID(ctx, t.UserSub)
	return core.ContextWithTokenProfile(ctx, core.TokenProfile{Subject: string(t.UserSub)})
}

// errAccessTokenRefused is what a handler that never serves access tokens
// answers one with.
var errAccessTokenRefused = errors.New("access tokens cannot call this; sign in interactively")

// refuseAccessToken is the handler-side half of the rule: it refuses a request
// an access token authenticated, or one that carries a token-shaped bearer
// whatever authenticated it, with PERMISSION_DENIED.
func refuseAccessToken(ctx context.Context, h http.Header) error {
	bearer, _ := strings.CutPrefix(h.Get("Authorization"), "Bearer ")
	if AccessTokenFromContext(ctx) != nil || workspace.LooksLikeAccessToken(bearer) {
		return connect.NewError(connect.CodePermissionDenied, errAccessTokenRefused)
	}
	return nil
}

// NewWorkspaceAuthInterceptor authenticates the workspace plane's public
// ConnectRPC services: a person's sign-in token exactly as
// core.NewAuthInterceptor does, or, when tokens is non-nil, a workspace access
// token with the workspace:manage scope on an RPC accessTokenRPCs allows. A
// nil tokens refuses every access token, as before access tokens were
// accepted here.
func NewWorkspaceAuthInterceptor(user core.UserAuth, tokens AccessTokenAuthenticator) connect.Interceptor {
	return workspaceAuthInterceptor{user: core.NewAuthInterceptor(user), tokens: tokens}
}

type workspaceAuthInterceptor struct {
	user   connect.Interceptor
	tokens AccessTokenAuthenticator
}

func (i workspaceAuthInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	viaUser := i.user.WrapUnary(next)
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		secret, ok := accessTokenBearer(req.Header())
		if !ok {
			return viaUser(ctx, req)
		}
		authed, err := i.authenticate(ctx, secret, req.Spec().Procedure)
		if err != nil {
			return nil, err
		}
		return next(authed, req)
	}
}

// WrapStreamingClient is a passthrough: this server never calls a stream.
func (i workspaceAuthInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return next
}

func (i workspaceAuthInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	viaUser := i.user.WrapStreamingHandler(next)
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		secret, ok := accessTokenBearer(conn.RequestHeader())
		if !ok {
			return viaUser(ctx, conn)
		}
		authed, err := i.authenticate(ctx, secret, conn.Spec().Procedure)
		if err != nil {
			return err
		}
		return next(authed, conn)
	}
}

// accessTokenBearer returns the bearer value when it has the access token
// shape. Anything else goes to the sign-in verifier, which refuses what it
// cannot parse.
func accessTokenBearer(h http.Header) (string, bool) {
	bearer, ok := strings.CutPrefix(h.Get("Authorization"), "Bearer ")
	if !ok || !workspace.LooksLikeAccessToken(bearer) {
		return "", false
	}
	return bearer, true
}

func (i workspaceAuthInterceptor) authenticate(ctx context.Context, secret, procedure string) (context.Context, error) {
	if i.tokens == nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("access tokens are not accepted by this deployment"))
	}
	// Routing first: a refused RPC is refused without a database read, and
	// says so the same way for every token, valid or not.
	if !AccessTokenMayCall(procedure) {
		return nil, connect.NewError(connect.CodePermissionDenied, errAccessTokenRefused)
	}
	t, err := i.tokens.AuthenticateAccessToken(ctx, secret)
	if errors.Is(err, workspace.ErrInvalidAccessToken) {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("unknown, revoked or expired access token"))
	}
	if err != nil {
		// A store or member-list outage: retryable, and never a reason to
		// discard a token that may be good.
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("access token verification is unavailable"))
	}
	if !t.HasScope(workspace.ScopeWorkspaceManage) {
		return nil, connect.NewError(connect.CodePermissionDenied,
			errors.New("this access token is for /mcp; the API accepts only tokens with the workspace:manage scope"))
	}
	return ContextWithAccessToken(ctx, t), nil
}
