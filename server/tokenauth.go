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
	"github.com/fairtier/workspace-api/proto/lakekeeper_user/v1/lakekeeperuserv1connect"
	"github.com/fairtier/workspace-api/proto/machine/v1/machinev1connect"
	"github.com/fairtier/workspace-api/proto/member/v1/memberv1connect"
	"github.com/fairtier/workspace-api/proto/oauthclient/v1/oauthclientv1connect"
	"github.com/fairtier/workspace-api/proto/pipeline/v1/pipelinev1connect"
	"github.com/fairtier/workspace-api/proto/pipeline_assist/v1/pipelineassistv1connect"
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
//   - What a manage token may call is an allowlist of single procedures
//     (accessTokenRPCs), so an RPC added later is refused until someone
//     decides otherwise.
//   - Never on the list: AccessTokenService (mint, list, revoke tokens),
//     MemberService (a person's role, which no token acts with),
//     LakekeeperUserService (creates catalog users and hands out their client
//     secrets), SetPushMirror (forwards a whole repository, and everything
//     later committed to it, to an address of the caller's choosing, with no
//     further write) and SetOAuthClient (replaces the OAuth application
//     every Google pipeline signs in through), and PurgePipeline (destroys the
//     run history a delete keeps, and is a person's administrator act). The
//     assist services are off it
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

// accessTokenRPCs is what a workspace:manage token may call, one procedure
// at a time, so that a new RPC — even on a service listed here — is refused
// until someone adds it. TestAccessTokenRPCs_EveryRPCClassified fails on an
// RPC that is on neither this list nor accessTokenRefused.
var accessTokenRPCs = map[string]bool{
	"/connection.v1.ConnectionService/CreateConnection":                     true,
	"/connection.v1.ConnectionService/DeleteConnection":                     true,
	"/connection.v1.ConnectionService/GetConnection":                        true,
	"/connection.v1.ConnectionService/ListConnections":                      true,
	"/connection.v1.ConnectionService/UpdateConnection":                     true,
	"/dashboard.v1.DashboardService/GetChangeStatus":                        true,
	"/demo.v1.DemoService/GetDemoStatus":                                    true,
	"/demo.v1.DemoService/LoadDemoProject":                                  true,
	"/demo.v1.DemoService/RemoveDemoProject":                                true,
	"/notification.v1.NotificationService/GetUnreadCount":                   true,
	"/notification.v1.NotificationService/ListNotifications":                true,
	"/notification.v1.NotificationService/MarkAllRead":                      true,
	"/notification.v1.NotificationService/MarkRead":                         true,
	"/notification.v1.NotificationService/StreamNotifications":              true,
	"/pipeline.v1.PipelineService/CreatePipeline":                           true,
	"/pipeline.v1.PipelineService/DeletePipeline":                           true,
	"/pipeline.v1.PipelineService/DeleteUploadedFile":                       true,
	"/pipeline.v1.PipelineService/GetPipeline":                              true,
	"/pipeline.v1.PipelineService/GetSourceTest":                            true,
	"/pipeline.v1.PipelineService/ListPipelines":                            true,
	"/pipeline.v1.PipelineService/ListPipelineDependants":                   true,
	"/pipeline.v1.PipelineService/ListPipelineVersions":                     true,
	"/pipeline.v1.PipelineService/ListUploadedFiles":                        true,
	"/pipeline.v1.PipelineService/RestorePipelineVersion":                   true,
	"/pipeline.v1.PipelineService/TestSourceConnection":                     true,
	"/pipeline.v1.PipelineService/TriggerPipeline":                          true,
	"/pipeline.v1.PipelineService/UpdatePipeline":                           true,
	"/query.v1.QueryService/DescribeTable":                                  true,
	"/query.v1.QueryService/ExecuteQuery":                                   true,
	"/query.v1.QueryService/ListTables":                                     true,
	"/snapshot.v1.SnapshotService/ListSnapshots":                            true,
	"/snapshot.v1.SnapshotService/TriggerSnapshot":                          true,
	"/transformation.v1.TransformationService/CreateTransformation":         true,
	"/transformation.v1.TransformationService/DeleteTransformation":         true,
	"/transformation.v1.TransformationService/GetTransformation":            true,
	"/transformation.v1.TransformationService/ListTransformationDependants": true,
	"/transformation.v1.TransformationService/ListTransformations":          true,
	"/transformation.v1.TransformationService/TriggerTransformation":        true,
	"/transformation.v1.TransformationService/UpdateTransformation":         true,
	// A warehouse's storage credential is the storage's, not a user's,
	// role's or the workspace's own: a token may create a warehouse on
	// storage of its choosing (as its owner can in the Console), so
	// rotating that credential (UpdateWarehouse) and deleting an empty
	// warehouse give it nothing more. The storage itself never changes.
	"/warehouse.v1.WarehouseService/CreateWarehouse":       true,
	"/warehouse.v1.WarehouseService/GetWarehouse":          true,
	"/warehouse.v1.WarehouseService/ListWarehouses":        true,
	"/warehouse.v1.WarehouseService/UpdateWarehouse":       true,
	"/warehouse.v1.WarehouseService/DeleteWarehouse":       true,
	"/workflow.v1.WorkflowService/CreateWorkflow":          true,
	"/workflow.v1.WorkflowService/DeleteWorkflow":          true,
	"/workflow.v1.WorkflowService/GetWorkflow":             true,
	"/workflow.v1.WorkflowService/ListWorkflowRuns":        true,
	"/workflow.v1.WorkflowService/ListWorkflows":           true,
	"/workflow.v1.WorkflowService/SetWorkflowEnabled":      true,
	"/workflow.v1.WorkflowService/TriggerWorkflow":         true,
	"/workflow.v1.WorkflowService/UpdateWorkflow":          true,
	"/boxrepo.v1.BoxRepoService/ListFiles":                 true,
	"/boxrepo.v1.BoxRepoService/GetFile":                   true,
	"/boxrepo.v1.BoxRepoService/PutFile":                   true,
	"/boxrepo.v1.BoxRepoService/ListFileHistory":           true,
	"/boxrepo.v1.BoxRepoService/GetFileAtRef":              true,
	"/boxrepo.v1.BoxRepoService/GetPushMirror":             true,
	"/boxrepo.v1.BoxRepoService/DeletePushMirror":          true,
	"/boxrepo.v1.BoxRepoService/SyncPushMirror":            true,
	"/oauthclient.v1.OAuthClientService/GetOAuthClient":    true,
	"/oauthclient.v1.OAuthClientService/DeleteOAuthClient": true,
	// Change and system events, plus the token's own (AuditServer).
	"/audit.v1.AuditService/ListAuditEvents": true,
	"/audit.v1.AuditService/GetAuditEvent":   true,
	// The machine's status: backups, nightly jobs, Argo CD, memory and
	// disk. Read only, and nothing in it is a credential.
	"/machine.v1.MachineService/GetMachineStatus": true,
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
	pipelinev1connect.PipelineServicePurgePipelineProcedure,
	// The worker's RPCs: they hand out source and git credentials, and the
	// public mux refuses every caller of them anyway (workerAuth).
	"/pipeline.v1.PipelineService/GetPendingSourceTests",
	"/pipeline.v1.PipelineService/GetPipelineConfigs",
	"/pipeline.v1.PipelineService/ReportPipelineRun",
	"/pipeline.v1.PipelineService/ReportSourceTest",
	"/transformation.v1.TransformationService/GetTransformationConfigs",
	"/transformation.v1.TransformationService/ReportTransformationRun",
	"/workflow.v1.WorkflowService/GetWorkflowConfigs",
	"/workflow.v1.WorkflowService/ReportWorkflowRun",
	// The maintenance job's: mounted on the internal mux only.
	"/" + machinev1connect.MaintenanceReportServiceName + "/",
	// Who a sign-in is and whether they administer the workspace: no
	// administrator-only RPC accepts a token, so a token has no role to ask
	// about, and the service may grow to list or manage members.
	"/" + memberv1connect.MemberServiceName + "/",
}

// procedureMatches reports whether a refusal entry covers the procedure: a
// whole service (an entry ending in "/") or that one procedure.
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
	return accessTokenRPCs[procedure]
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
	ctx = core.ContextWithUserID(ctx, t.Principal())
	return core.ContextWithTokenProfile(ctx, core.TokenProfile{Subject: string(t.Principal())})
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

// refuseTokenPrincipal runs after the sign-in verifier: a sign-in whose
// subject has a workspace-owned token's principal shape
// (workspace.IsTokenPrincipal) is refused, so that principal only ever comes
// from a token row.
func refuseTokenPrincipal(ctx context.Context) error {
	if workspace.IsTokenPrincipal(core.UserIDFromContext(ctx)) {
		return connect.NewError(connect.CodeUnauthenticated, errors.New("invalid token"))
	}
	return nil
}

func (i workspaceAuthInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	viaUser := i.user.WrapUnary(func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		if err := refuseTokenPrincipal(ctx); err != nil {
			return nil, err
		}
		return next(ctx, req)
	})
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
	viaUser := i.user.WrapStreamingHandler(func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		if err := refuseTokenPrincipal(ctx); err != nil {
			return err
		}
		return next(ctx, conn)
	})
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
