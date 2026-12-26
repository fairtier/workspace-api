package server

import (
	"database/sql"
	"log/slog"
	"net/http"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/oauthgoogle"
	"github.com/fairtier/workspace-api/proto/access_token/v1/accesstokenv1connect"
	"github.com/fairtier/workspace-api/proto/alertwebhook/v1/alertwebhookv1connect"
	"github.com/fairtier/workspace-api/proto/assist/v1/assistv1connect"
	"github.com/fairtier/workspace-api/proto/audit/v1/auditv1connect"
	"github.com/fairtier/workspace-api/proto/boxcredential/v1/boxcredentialv1connect"
	"github.com/fairtier/workspace-api/proto/boxrepo/v1/boxrepov1connect"
	"github.com/fairtier/workspace-api/proto/connection/v1/connectionv1connect"
	"github.com/fairtier/workspace-api/proto/dashboard/v1/dashboardv1connect"
	"github.com/fairtier/workspace-api/proto/demo/v1/demov1connect"
	"github.com/fairtier/workspace-api/proto/lakekeeper_user/v1/lakekeeperuserv1connect"
	"github.com/fairtier/workspace-api/proto/machine/v1/machinev1connect"
	"github.com/fairtier/workspace-api/proto/member/v1/memberv1connect"
	"github.com/fairtier/workspace-api/proto/notification/v1/notificationv1connect"
	"github.com/fairtier/workspace-api/proto/oauthclient/v1/oauthclientv1connect"
	"github.com/fairtier/workspace-api/proto/pipeline/v1/pipelinev1connect"
	"github.com/fairtier/workspace-api/proto/pipeline_assist/v1/pipelineassistv1connect"
	"github.com/fairtier/workspace-api/proto/query/v1/queryv1connect"
	"github.com/fairtier/workspace-api/proto/snapshot/v1/snapshotv1connect"
	"github.com/fairtier/workspace-api/proto/transformation/v1/transformationv1connect"
	"github.com/fairtier/workspace-api/proto/warehouse/v1/warehousev1connect"
	"github.com/fairtier/workspace-api/proto/workflow/v1/workflowv1connect"
	"github.com/fairtier/workspace-api/proto/workspace_health/v1/workspacehealthv1connect"
	"github.com/fairtier/workspace-api/workspace"
)

// Router is where the plane's routes are mounted: an *http.ServeMux, or a
// recorder in the test that classifies every route for the audit trail
// (auditRPCs, auditHTTPRoutes).
type Router interface {
	Handle(pattern string, handler http.Handler)
	HandleFunc(pattern string, handler func(http.ResponseWriter, *http.Request))
}

// ConnectReadMaxBytes caps one ConnectRPC request message on every handler
// this binary mounts. Connect reads a whole message into memory before any
// interceptor (authentication included) runs, so without a cap one
// unauthenticated request can exhaust the process. The largest legitimate
// messages are box repository file writes from the Console editor (dbt
// models, Rill dashboards: text, typically a few KiB; the MCP write tool caps
// content at 1 MiB) and pipeline definitions; file uploads stream over plain
// HTTP with their own FILEDROP_MAX_BYTES and do not pass through here. 8 MiB
// leaves a wide margin over all of them.
const ConnectReadMaxBytes = 8 << 20

// The workspace plane: the product services destined to run on the customer
// box. Registration lives in this package — not in any one binary's main — so
// the box-local cmd/workspace_api binary and the FairTier control plane mount
// the exact same service group; keep control-plane services (billing,
// identity, provisioning) out of here.

// WorkspacePlaneServers bundles the workspace plane's public-mux handlers.
type WorkspacePlaneServers struct {
	// Health answers workspace_health.v1.HealthService. Every deployment of
	// this plane has one — it is mounted without the auth interceptor, so a
	// probe never needs a token.
	Health          *HealthServer
	LakekeeperUsers *LakekeeperUserServer
	Warehouses      *WarehouseServer
	Snapshots       *SnapshotServer
	Pipelines       *PipelineServer // Console variant, with FileDrop
	Transformations *TransformationServer
	PipelineAssist  *PipelineAssistServer
	Assist          *AssistServer
	BoxRepos        *BoxRepoServer
	Demo            *DemoServer
	Notifications   *NotificationServer
	Query           *QueryServer
	// OAuthClients lets a workspace connect its OWN vendor OAuth application
	// (Google, for Sheets). Optional: nil simply does not mount the service,
	// and the Console then hides the Integrations card.
	OAuthClients *OAuthClientServer
	// Connections manages workspace-level Connections (connect Google once;
	// pipelines and the query engine both consume it). Optional: nil does not
	// mount the service, and the Console hides the surface.
	Connections *ConnectionServer
	// Workflows manages linear pipeline/transformation workflows. Optional:
	// nil does not mount the service. Like Pipelines and Transformations it
	// carries worker RPCs, so it must be a public-mux instance.
	Workflows *WorkflowServer
	// AccessTokens lets a person mint, list and revoke workspace access
	// tokens for the MCP endpoint. Optional: nil does not mount the service
	// (a deployment that does not serve /mcp has no use for the tokens).
	AccessTokens *AccessTokenServer
	// Dashboards answers whether the workspace's Rill loaded a change to the
	// rill repo. Optional: nil does not mount the service, and a Console
	// then reports a save without checking it.
	Dashboards *DashboardServer
	// Audit reads the workspace's audit trail. Optional: nil does not mount
	// the service.
	Audit *AuditServer
	// Machine reports the state of the machine the workspace runs on
	// (backups, nightly jobs, Argo CD, memory and disk). Optional: nil does
	// not mount the service (the central plane, which serves many
	// workspaces, leaves it out; the box binary always mounts it).
	Machine *MachineServer
	// AlertWebhooks manages the workspace's failure webhook. Optional: nil
	// does not mount the service, and the Console hides the card.
	AlertWebhooks *AlertWebhookServer
	// Members says who the signed-in person is and whether they administer
	// the workspace. Optional: nil does not mount the service (the central
	// plane leaves it out; the box binary always mounts it, MCP or not).
	Members *MemberServer
}

// RegisterWorkspacePlane mounts the workspace plane's Connect services on the
// public mux.
//
// PipelineService and TransformationService carry worker-facing RPCs in the
// same proto service as the user-facing ones, so they are mounted here too;
// those RPCs deny every caller unless the handler was built by
// NewInternal*Server (workerAuth), which only RegisterWorkspaceInternal does.
// Handing one of those instances to the public mux would re-open the leak,
// so — as with the internal mux — that is a startup panic, not a subtle bug.
func RegisterWorkspacePlane(mux Router, s WorkspacePlaneServers, opts connect.HandlerOption) {
	mustBePublicHandlers(s)
	// Deliberately without opts: a health check that needs a JWT is useless to
	// the operator asking whether auth itself is up.
	// Unauthenticated by design, so capped like every other handler: the
	// message is read before anything else runs.
	mux.Handle(workspacehealthv1connect.NewHealthServiceHandler(s.Health, connect.WithReadMaxBytes(ConnectReadMaxBytes)))
	mux.Handle(lakekeeperuserv1connect.NewLakekeeperUserServiceHandler(s.LakekeeperUsers, opts))
	mux.Handle(warehousev1connect.NewWarehouseServiceHandler(s.Warehouses, opts))
	mux.Handle(snapshotv1connect.NewSnapshotServiceHandler(s.Snapshots, opts))
	mux.Handle(pipelinev1connect.NewPipelineServiceHandler(s.Pipelines, opts))
	mux.Handle(transformationv1connect.NewTransformationServiceHandler(s.Transformations, opts))
	mux.Handle(pipelineassistv1connect.NewPipelineAssistServiceHandler(s.PipelineAssist, opts))
	mux.Handle(assistv1connect.NewAssistServiceHandler(s.Assist, opts))
	mux.Handle(boxrepov1connect.NewBoxRepoServiceHandler(s.BoxRepos, opts))
	mux.Handle(demov1connect.NewDemoServiceHandler(s.Demo, opts))
	mux.Handle(notificationv1connect.NewNotificationServiceHandler(s.Notifications, opts))
	mux.Handle(queryv1connect.NewQueryServiceHandler(s.Query, opts))
	if s.AlertWebhooks != nil {
		mux.Handle(alertwebhookv1connect.NewAlertWebhookServiceHandler(s.AlertWebhooks, opts))
	}
	if s.OAuthClients != nil {
		mux.Handle(oauthclientv1connect.NewOAuthClientServiceHandler(s.OAuthClients, opts))
	}
	if s.Connections != nil {
		mux.Handle(connectionv1connect.NewConnectionServiceHandler(s.Connections, opts))
	}
	if s.Workflows != nil {
		mux.Handle(workflowv1connect.NewWorkflowServiceHandler(s.Workflows, opts))
	}
	if s.AccessTokens != nil {
		mux.Handle(accesstokenv1connect.NewAccessTokenServiceHandler(s.AccessTokens, opts))
	}
	if s.Dashboards != nil {
		mux.Handle(dashboardv1connect.NewDashboardServiceHandler(s.Dashboards, opts))
	}
	if s.Audit != nil {
		mux.Handle(auditv1connect.NewAuditServiceHandler(s.Audit, opts))
	}
	if s.Machine != nil {
		mux.Handle(machinev1connect.NewMachineServiceHandler(s.Machine, opts))
	}
	if s.Members != nil {
		mux.Handle(memberv1connect.NewMemberServiceHandler(s.Members, opts))
	}
}

// mustBePublicHandlers panics on a wiring that would mount a worker-enabled
// handler on the public mux, or leave out a required server.
func mustBePublicHandlers(s WorkspacePlaneServers) {
	if s.Pipelines == nil || s.Pipelines.worker.internal {
		panic("RegisterWorkspacePlane: Pipelines must be a public-mux PipelineServer")
	}
	if s.Transformations == nil || s.Transformations.worker.internal {
		panic("RegisterWorkspacePlane: Transformations must be a public-mux TransformationServer")
	}
	if s.Workflows != nil && s.Workflows.worker.internal {
		panic("RegisterWorkspacePlane: Workflows must be a public-mux WorkflowServer")
	}
	if s.Health == nil {
		panic("RegisterWorkspacePlane: Health must be set")
	}
}

// WorkspaceInternalServers bundles the worker-facing handlers (:8081).
// Pipelines and Transformations must come from NewInternalPipelineServer /
// NewInternalTransformationServer — the public-mux instances cannot be reused
// here, and RegisterWorkspaceInternal rejects them.
type WorkspaceInternalServers struct {
	Pipelines       *PipelineServer // worker variant: polls configs + reports runs, no FileDrop
	Transformations *TransformationServer
	// BoxCredentials receives box-deposited git/snapshot/age credentials.
	// The deposit tables live in central Postgres, but the service exists
	// purely for the box — it retires with the Phase 3 physical split, when
	// the editor runs on the box and needs no deposited credentials. Nil
	// skips registration (the box-local workspace_api reads its own
	// credentials from static config and never receives deposits).
	BoxCredentials *BoxCredentialServer
	// Workflows serves the worker's workflow poll and run reports. Optional
	// (nil skips registration); when set it must come from
	// NewInternalWorkflowServer.
	Workflows *WorkflowServer
	// MaintenanceReports takes the nightly maintenance job's run reports.
	// Optional (nil skips registration; the central plane serves no
	// machine); when set it must come from NewMaintenanceReportServer.
	MaintenanceReports *MaintenanceReportServer
}

// RegisterWorkspaceInternal mounts the worker-facing RPCs on the internal mux.
// Handlers that were not built for this mux are a wiring bug that would
// silently answer every worker poll with PermissionDenied, so it panics at
// startup rather than serving a dead internal API.
func RegisterWorkspaceInternal(mux Router, s WorkspaceInternalServers, opts connect.HandlerOption) {
	mustBeInternalHandlers(s)
	mux.Handle(pipelinev1connect.NewPipelineServiceHandler(s.Pipelines, opts))
	mux.Handle(transformationv1connect.NewTransformationServiceHandler(s.Transformations, opts))
	if s.Workflows != nil {
		mux.Handle(workflowv1connect.NewWorkflowServiceHandler(s.Workflows, opts))
	}
	if s.BoxCredentials != nil {
		mux.Handle(boxcredentialv1connect.NewBoxCredentialServiceHandler(s.BoxCredentials, opts))
	}
	if s.MaintenanceReports != nil {
		mux.Handle(machinev1connect.NewMaintenanceReportServiceHandler(s.MaintenanceReports, opts))
	}
}

// mustBeInternalHandlers panics on a wiring that would mount a public-mux
// handler on the internal mux, or leave out a required server.
func mustBeInternalHandlers(s WorkspaceInternalServers) {
	if s.Pipelines == nil || !s.Pipelines.worker.internal {
		panic("RegisterWorkspaceInternal: Pipelines must come from NewInternalPipelineServer")
	}
	if s.Transformations == nil || !s.Transformations.worker.internal {
		panic("RegisterWorkspaceInternal: Transformations must come from NewInternalTransformationServer")
	}
	if s.Workflows != nil && !s.Workflows.worker.internal {
		panic("RegisterWorkspaceInternal: Workflows must come from NewInternalWorkflowServer")
	}
	if s.MaintenanceReports != nil && !s.MaintenanceReports.worker.internal {
		panic("RegisterWorkspaceInternal: MaintenanceReports must come from NewMaintenanceReportServer")
	}
}

// RegisterWorkspacePlainHTTP mounts the workspace plane's non-Connect
// endpoints: file-drop upload streaming (browsers cannot client-stream over
// connect-web), the Google OAuth broker redirect pair, and health probes.
//
// workspaces/grants/oauthClients back the Google OAuth flow; all three may be
// nil when googleOAuth is nil (the handlers then answer 501 before touching any
// of them, which is the clean Console fallback to the service-account path).
// audit (nil: none) records the two that change something; auditHTTPRoutes
// must classify every route mounted here.
// The OAuth app is the CUSTOMER's on every tier — they register their own Google
// client and it is looked up per tenant — so this deployment supplies only the
// redirect URL and the state-signing key.
func RegisterWorkspacePlainHTTP(mux Router, logger *slog.Logger, auth core.UserAuth, db *sql.DB,
	workspaces workspace.Resolver, grants workspace.GoogleOAuthGrantStore,
	oauthClients workspace.OAuthClientStore,
	fileDropSvc *workspace.FileDropService, googleOAuth *oauthgoogle.Client, consoleOrigin string,
	audit *AuditRecorder,
) {
	mux.HandleFunc(fileDropRoute, FileDropUploadHandler(logger, auth, fileDropSvc, audit))

	// "Sign in with Google" for Google Sheets sources (outside ConnectRPC:
	// /start returns the consent URL as JSON, /callback is Google's redirect
	// target and postMessages the grant back to the Console popup).
	mux.HandleFunc("GET /oauth/google/start", GoogleOAuthStartHandler(logger, auth, googleOAuth, workspaces, oauthClients))
	mux.HandleFunc(googleCallbackRoute, GoogleOAuthCallbackHandler(logger, googleOAuth, grants, oauthClients, consoleOrigin, audit))
	mux.HandleFunc("/healthz", LivenessHandler())
	mux.HandleFunc("/readyz", ReadinessHandler(logger, db))
	mux.HandleFunc(definitionSchemaRoute, DefinitionSchemaHandler(logger))
}

// RegisterWorkspaceBootstrap mounts the pre-authentication discovery document.
//
// Separate from RegisterWorkspacePlainHTTP, and additive on purpose: only a
// deployment that serves exactly ONE workspace can answer this. Central serves
// many, so answering there would mean choosing a tenant before the caller has
// authenticated — the very question this document exists to let the caller
// resolve. Central therefore does not call this, and keeping it a separate
// function says so without a nil argument at a call site that would otherwise
// have to be edited in lockstep with every module bump.
//
// Unauthenticated by design (see WorkspaceBootstrap), and mounted beside the
// probes for the same reason they are: a caller must be able to ask before it
// holds a token.
func RegisterWorkspaceBootstrap(mux Router, logger *slog.Logger, doc *WorkspaceBootstrap) {
	if doc == nil {
		return
	}
	mux.HandleFunc("GET /.well-known/fairtier-workspace", WorkspaceBootstrapHandler(logger, doc))
}

// WorkspaceServiceNames lists the workspace plane's Connect service names for
// gRPC health/reflection. BoxCredentialServiceName is part of the central
// deployment only — callers that skip its registration (the box binary)
// filter it out.
var WorkspaceServiceNames = []string{
	workspacehealthv1connect.HealthServiceName,
	lakekeeperuserv1connect.LakekeeperUserServiceName,
	warehousev1connect.WarehouseServiceName,
	snapshotv1connect.SnapshotServiceName,
	pipelinev1connect.PipelineServiceName,
	pipelineassistv1connect.PipelineAssistServiceName,
	assistv1connect.AssistServiceName,
	boxrepov1connect.BoxRepoServiceName,
	boxcredentialv1connect.BoxCredentialServiceName,
	demov1connect.DemoServiceName,
	notificationv1connect.NotificationServiceName,
	queryv1connect.QueryServiceName,
	transformationv1connect.TransformationServiceName,
	workflowv1connect.WorkflowServiceName,
	auditv1connect.AuditServiceName,
	machinev1connect.MachineServiceName,
	memberv1connect.MemberServiceName,
}
