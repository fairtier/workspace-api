package server

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/proto/access_token/v1/accesstokenv1connect"
	"github.com/fairtier/workspace-api/proto/alertwebhook/v1/alertwebhookv1connect"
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
// the workspace:manage scope, for a script, a CI job or an IaC run, or with
// workspace:inspect, its read-only half (a plan on a pull request, a refresh,
// an import). The rule it keeps is the one that kept every access token off
// this API before: a leaked token must not be able to mint its successors,
// revoke anything, or grant anyone access. So:
//
//   - Only workspace:manage and workspace:inspect are accepted here. An
//     agent's token (read, write) is refused; it belongs to /mcp, which in
//     turn refuses both.
//   - An inspect token may call only what an IaC plan, refresh or import
//     reads (accessTokenInspectRPCs, its own allowlist): the definitions of
//     the resources managed as code and the catalog's table names and
//     columns. It changes nothing, starts nothing and runs no SQL, and it
//     does not call the RPCs that read the repositories, the audit trail,
//     notifications, runs or the machine's status. (A resource's Get still
//     answers with its recent runs, as part of the resource.)
//   - What a manage token may call is an allowlist of single procedures
//     (accessTokenRPCs), so an RPC added later is refused until someone
//     decides otherwise.
//   - Never on the list: AccessTokenService (mint, list, revoke tokens),
//     MemberService (a person's role, which no token acts with),
//     LakekeeperUserService (creates catalog users and hands out their client
//     secrets), SetPushMirror (forwards a whole repository, and everything
//     later committed to it, to an address of the caller's choosing, with no
//     further write) and SetOAuthClient (replaces the OAuth application
//     every Google pipeline signs in through), AlertWebhookService (sends
//     every failed run's error to an address of the caller's choosing, and
//     is an administrator's act), and PurgePipeline (destroys the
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
// until someone adds it, and the rate budget each call spends
// (workspace.RateClass: a cheap read, SQL, a trigger that starts work, a
// write). TestAccessTokenRPCs_EveryRPCClassified fails on an
// RPC that is on neither this list nor accessTokenRefused.
var accessTokenRPCs = map[string]workspace.RateClass{
	"/connection.v1.ConnectionService/CreateConnection":                     workspace.RateWrite,
	"/connection.v1.ConnectionService/DeleteConnection":                     workspace.RateWrite,
	"/connection.v1.ConnectionService/GetConnection":                        workspace.RateRead,
	"/connection.v1.ConnectionService/ListConnections":                      workspace.RateRead,
	"/connection.v1.ConnectionService/UpdateConnection":                     workspace.RateWrite,
	"/dashboard.v1.DashboardService/GetChangeStatus":                        workspace.RateRead,
	"/demo.v1.DemoService/GetDemoStatus":                                    workspace.RateRead,
	"/demo.v1.DemoService/LoadDemoProject":                                  workspace.RateTrigger,
	"/demo.v1.DemoService/RemoveDemoProject":                                workspace.RateWrite,
	"/notification.v1.NotificationService/GetUnreadCount":                   workspace.RateRead,
	"/notification.v1.NotificationService/ListNotifications":                workspace.RateRead,
	"/notification.v1.NotificationService/MarkAllRead":                      workspace.RateWrite,
	"/notification.v1.NotificationService/MarkRead":                         workspace.RateWrite,
	"/notification.v1.NotificationService/StreamNotifications":              workspace.RateRead,
	"/pipeline.v1.PipelineService/CreatePipeline":                           workspace.RateWrite,
	"/pipeline.v1.PipelineService/DeletePipeline":                           workspace.RateWrite,
	"/pipeline.v1.PipelineService/DeleteUploadedFile":                       workspace.RateWrite,
	"/pipeline.v1.PipelineService/GetPipeline":                              workspace.RateRead,
	"/pipeline.v1.PipelineService/GetPipelineRun":                           workspace.RateRead,
	"/pipeline.v1.PipelineService/GetSourceTest":                            workspace.RateRead,
	"/pipeline.v1.PipelineService/ListPipelines":                            workspace.RateRead,
	"/pipeline.v1.PipelineService/ListPipelineDependants":                   workspace.RateRead,
	"/pipeline.v1.PipelineService/ListPipelineVersions":                     workspace.RateRead,
	"/pipeline.v1.PipelineService/ListUploadedFiles":                        workspace.RateRead,
	"/pipeline.v1.PipelineService/RestorePipelineVersion":                   workspace.RateWrite,
	"/pipeline.v1.PipelineService/TestSourceConnection":                     workspace.RateTrigger,
	"/pipeline.v1.PipelineService/TriggerPipeline":                          workspace.RateTrigger,
	"/pipeline.v1.PipelineService/UpdatePipeline":                           workspace.RateWrite,
	"/pipeline.v1.PipelineService/SetPipelineEnabled":                       workspace.RateWrite,
	"/query.v1.QueryService/DescribeTable":                                  workspace.RateQuery,
	"/query.v1.QueryService/ExecuteQuery":                                   workspace.RateQuery,
	"/query.v1.QueryService/ListTables":                                     workspace.RateQuery,
	"/snapshot.v1.SnapshotService/ListSnapshots":                            workspace.RateRead,
	"/snapshot.v1.SnapshotService/TriggerSnapshot":                          workspace.RateTrigger,
	"/transformation.v1.TransformationService/CreateTransformation":         workspace.RateWrite,
	"/transformation.v1.TransformationService/DeleteTransformation":         workspace.RateWrite,
	"/transformation.v1.TransformationService/GetTransformation":            workspace.RateRead,
	"/transformation.v1.TransformationService/GetTransformationRun":         workspace.RateRead,
	"/transformation.v1.TransformationService/ListTransformationDependants": workspace.RateRead,
	"/transformation.v1.TransformationService/ListTransformations":          workspace.RateRead,
	"/transformation.v1.TransformationService/TriggerTransformation":        workspace.RateTrigger,
	"/transformation.v1.TransformationService/UpdateTransformation":         workspace.RateWrite,
	"/transformation.v1.TransformationService/SetTransformationEnabled":     workspace.RateWrite,
	// A warehouse's storage credential is the storage's, not a user's,
	// role's or the workspace's own: a token may create a warehouse on
	// storage of its choosing (as its owner can in the Console), so
	// rotating that credential (UpdateWarehouse) and deleting an empty
	// warehouse give it nothing more. The storage itself never changes.
	"/warehouse.v1.WarehouseService/CreateWarehouse":       workspace.RateWrite,
	"/warehouse.v1.WarehouseService/GetWarehouse":          workspace.RateRead,
	"/warehouse.v1.WarehouseService/ListWarehouses":        workspace.RateRead,
	"/warehouse.v1.WarehouseService/UpdateWarehouse":       workspace.RateWrite,
	"/warehouse.v1.WarehouseService/DeleteWarehouse":       workspace.RateWrite,
	"/workflow.v1.WorkflowService/CreateWorkflow":          workspace.RateWrite,
	"/workflow.v1.WorkflowService/DeleteWorkflow":          workspace.RateWrite,
	"/workflow.v1.WorkflowService/GetWorkflow":             workspace.RateRead,
	"/workflow.v1.WorkflowService/ListWorkflowRuns":        workspace.RateRead,
	"/workflow.v1.WorkflowService/ListWorkflows":           workspace.RateRead,
	"/workflow.v1.WorkflowService/SetWorkflowEnabled":      workspace.RateWrite,
	"/workflow.v1.WorkflowService/TriggerWorkflow":         workspace.RateTrigger,
	"/workflow.v1.WorkflowService/CancelWorkflowRun":       workspace.RateWrite,
	"/workflow.v1.WorkflowService/UpdateWorkflow":          workspace.RateWrite,
	"/boxrepo.v1.BoxRepoService/ListFiles":                 workspace.RateRead,
	"/boxrepo.v1.BoxRepoService/GetFile":                   workspace.RateRead,
	"/boxrepo.v1.BoxRepoService/PutFile":                   workspace.RateWrite,
	"/boxrepo.v1.BoxRepoService/ListFileHistory":           workspace.RateRead,
	"/boxrepo.v1.BoxRepoService/GetFileAtRef":              workspace.RateRead,
	"/boxrepo.v1.BoxRepoService/GetPushMirror":             workspace.RateRead,
	"/boxrepo.v1.BoxRepoService/DeletePushMirror":          workspace.RateWrite,
	"/boxrepo.v1.BoxRepoService/SyncPushMirror":            workspace.RateTrigger,
	"/oauthclient.v1.OAuthClientService/GetOAuthClient":    workspace.RateRead,
	"/oauthclient.v1.OAuthClientService/DeleteOAuthClient": workspace.RateWrite,
	// Change and system events, plus the token's own (AuditServer).
	"/audit.v1.AuditService/ListAuditEvents": workspace.RateRead,
	"/audit.v1.AuditService/GetAuditEvent":   workspace.RateRead,
	// The machine's status: backups, nightly jobs, Argo CD, memory and
	// disk. Read only, and nothing in it is a credential.
	"/machine.v1.MachineService/GetMachineStatus": workspace.RateRead,
}

// accessTokenInspectRPCs is what a workspace:inspect token may call: what
// terraform plan, refresh and import (terraform-provider-fairtier and its
// zero-diff check) read, and no more, since its holder is typically a pull
// request's CI, code from anyone who may open one. A list of its own, not
// derived from the manage list's classes: every read on that list is a
// decision (TestAccessTokenInspectRPCs_EveryReadDecided fails on one that is
// neither here nor on accessTokenInspectRefused). Every entry must be on
// accessTokenRPCs too, which spends its rate class.
var accessTokenInspectRPCs = map[string]bool{
	// The resources managed as code, by name and by list.
	"/pipeline.v1.PipelineService/GetPipeline":                     true,
	"/pipeline.v1.PipelineService/ListPipelines":                   true,
	"/transformation.v1.TransformationService/GetTransformation":   true,
	"/transformation.v1.TransformationService/ListTransformations": true,
	"/workflow.v1.WorkflowService/GetWorkflow":                     true,
	"/workflow.v1.WorkflowService/ListWorkflows":                   true,
	"/connection.v1.ConnectionService/GetConnection":               true,
	"/connection.v1.ConnectionService/ListConnections":             true,
	"/warehouse.v1.WarehouseService/GetWarehouse":                  true,
	"/warehouse.v1.WarehouseService/ListWarehouses":                true,
	// The catalog's table names and a table's columns (the query budget):
	// a data source a configuration may read. Never rows; DescribeTable
	// describes only what the catalog lists. Not ExecuteQuery: its SQL is
	// read-write.
	"/query.v1.QueryService/ListTables":    true,
	"/query.v1.QueryService/DescribeTable": true,
}

// accessTokenInspectRefused names the reads on accessTokenRPCs an inspect
// token is refused on purpose, for TestAccessTokenInspectRPCs_EveryReadDecided.
// Not consulted at runtime: anything off accessTokenInspectRPCs is refused.
var accessTokenInspectRefused = []string{
	// Repository contents and history, and where a repository is mirrored
	// (its URL and user): a plan reads definitions through their RPCs, not
	// the files, which also hold code and history the plan has no use for.
	"/boxrepo.v1.BoxRepoService/ListFiles",
	"/boxrepo.v1.BoxRepoService/GetFile",
	"/boxrepo.v1.BoxRepoService/ListFileHistory",
	"/boxrepo.v1.BoxRepoService/GetFileAtRef",
	"/boxrepo.v1.BoxRepoService/GetPushMirror",
	// Who did what, from where: people's names, user agents and addresses.
	"/audit.v1.AuditService/ListAuditEvents",
	"/audit.v1.AuditService/GetAuditEvent",
	// Failures and their errors as they happen.
	"/notification.v1.NotificationService/GetUnreadCount",
	"/notification.v1.NotificationService/ListNotifications",
	"/notification.v1.NotificationService/StreamNotifications",
	// Operations, not configuration: run history, source tests, versions,
	// dependants, uploads, snapshots, the machine.
	"/pipeline.v1.PipelineService/GetPipelineRun",
	"/pipeline.v1.PipelineService/GetSourceTest",
	"/pipeline.v1.PipelineService/ListPipelineDependants",
	"/pipeline.v1.PipelineService/ListPipelineVersions",
	"/pipeline.v1.PipelineService/ListUploadedFiles",
	"/transformation.v1.TransformationService/GetTransformationRun",
	"/transformation.v1.TransformationService/ListTransformationDependants",
	"/workflow.v1.WorkflowService/ListWorkflowRuns",
	"/snapshot.v1.SnapshotService/ListSnapshots",
	"/machine.v1.MachineService/GetMachineStatus",
	"/dashboard.v1.DashboardService/GetChangeStatus",
	"/demo.v1.DemoService/GetDemoStatus",
	// The OAuth application Google pipelines sign in through: not a
	// resource managed as code.
	"/oauthclient.v1.OAuthClientService/GetOAuthClient",
	// SQL, read-write.
	"/query.v1.QueryService/ExecuteQuery",
}

// accessTokenRefused names what a manage token is refused on purpose, for the
// test that every mounted RPC is classified. It is not consulted at runtime:
// anything off accessTokenRPCs is refused whether or not it is listed here.
var accessTokenRefused = []string{
	"/" + accesstokenv1connect.AccessTokenServiceName + "/",
	// The failure webhook sends what fails, and why, to an address of the
	// setter's choosing: an administrator's act, like SetPushMirror.
	"/" + alertwebhookv1connect.AlertWebhookServiceName + "/",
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
// procedure ("/<service>/<method>"). Nothing off it accepts any access token.
func AccessTokenMayCall(procedure string) bool {
	return accessTokenRPCs[procedure] != ""
}

// InspectTokenMayCall reports whether a workspace:inspect token may call the
// procedure: a subset of AccessTokenMayCall.
func InspectTokenMayCall(procedure string) bool {
	return accessTokenInspectRPCs[procedure]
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
// token with the workspace:manage scope on an RPC accessTokenRPCs allows, or
// with workspace:inspect on one accessTokenInspectRPCs allows. A
// nil tokens refuses every access token, as before access tokens were
// accepted here. A token's calls spend its rate budget in limits (by the
// class accessTokenRPCs gives the procedure); a sign-in's never do. A nil
// limits limits nothing.
func NewWorkspaceAuthInterceptor(user core.UserAuth, tokens AccessTokenAuthenticator, limits *workspace.TokenRateLimiter) connect.Interceptor {
	return workspaceAuthInterceptor{user: core.NewAuthInterceptor(user), tokens: tokens, limits: limits}
}

type workspaceAuthInterceptor struct {
	user   connect.Interceptor
	tokens AccessTokenAuthenticator
	limits *workspace.TokenRateLimiter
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
	switch {
	case t.HasScope(workspace.ScopeWorkspaceManage):
	case t.HasScope(workspace.ScopeWorkspaceInspect):
		if !InspectTokenMayCall(procedure) {
			return nil, connect.NewError(connect.CodePermissionDenied,
				errors.New("a workspace:inspect token may not call this: it reads only what a plan reads (the managed resources and the catalog's tables)"))
		}
	default:
		return nil, connect.NewError(connect.CodePermissionDenied,
			errors.New("this access token is for /mcp; the API accepts only tokens with the workspace:manage or workspace:inspect scope"))
	}
	if err := i.limits.Allow(ctx, workspace.AccessTokenRateCaller(t, workspace.RateSurfaceAPI), accessTokenRPCs[procedure]); err != nil {
		return nil, RateLimitedConnectError(err)
	}
	return ContextWithAccessToken(ctx, t), nil
}

// RateLimitedConnectError is a rate limiter's refusal as the API answers
// it: RESOURCE_EXHAUSTED (HTTP 429) with a Retry-After header in whole
// seconds. Any other error passes through.
func RateLimitedConnectError(err error) error {
	var rl *workspace.RateLimitedError
	if !errors.As(err, &rl) {
		return err
	}
	cerr := connect.NewError(connect.CodeResourceExhausted, rl)
	cerr.Meta().Set("Retry-After", strconv.Itoa(rl.RetryAfterSeconds()))
	return cerr
}
