// Command workspace_api is the box-local workspace plane: the same product
// services the FairTier control plane mounts via server.RegisterWorkspacePlane,
// wired for a dedicated-VM box that serves exactly one workspace. Tenancy comes
// from static config (workspace.StaticResolver) instead of the customers
// table, auth from the box's own Casdoor JWKS, repo credentials from local
// Secrets (workspace.StaticBoxCredentials) instead of the central deposit
// tables, and the box Gitea repos are the definitions' source of truth
// (unconditionally, since the Phase 2.5 cleanup). The control plane — billing, identity
// sync, provisioning — does not exist on this binary; when central
// disappears, this keeps the workspace working.
package main

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"connectrpc.com/connect"
	connectcors "connectrpc.com/cors"
	"connectrpc.com/grpchealth"
	"connectrpc.com/grpcreflect"
	"connectrpc.com/otelconnect"
	"github.com/MicahParks/keyfunc/v3"
	_ "github.com/jackc/pgx/v5/stdlib"
	rscors "github.com/rs/cors"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/fairtier/workspace-api/casdoor"
	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/crypto"
	"github.com/fairtier/workspace-api/duckflight"
	"github.com/fairtier/workspace-api/gitea"
	"github.com/fairtier/workspace-api/hoststat"
	"github.com/fairtier/workspace-api/kube"
	"github.com/fairtier/workspace-api/lakekeeper"
	"github.com/fairtier/workspace-api/llm"
	"github.com/fairtier/workspace-api/mcpserver"
	"github.com/fairtier/workspace-api/oauthgoogle"
	"github.com/fairtier/workspace-api/objstore"
	"github.com/fairtier/workspace-api/postgres"
	"github.com/fairtier/workspace-api/proto/boxcredential/v1/boxcredentialv1connect"
	"github.com/fairtier/workspace-api/proto/machine/v1/machinev1connect"
	"github.com/fairtier/workspace-api/relay"
	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/telemetry"
	"github.com/fairtier/workspace-api/version"
	"github.com/fairtier/workspace-api/webhook"
	"github.com/fairtier/workspace-api/workspace"
)

func main() {
	if err := run(); err != nil {
		slog.Error("failed to run", "err", err)
		os.Exit(1)
	}
}

func run() error {
	logger := slog.Default()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	// Traces and metrics together: both are opt-in on OTEL_EXPORTER_OTLP_*,
	// and installing the meter provider is also what switches on the RPC and
	// HTTP metrics the interceptors below already know how to report.
	shutdownTelemetry, err := telemetry.Setup(ctx, "workspace-api", version.Binary())
	if err != nil {
		return fmt.Errorf("setup telemetry: %w", err)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), telemetryShutdownTimeout)
		defer cancel()
		if err := shutdownTelemetry(shutdownCtx); err != nil {
			logger.Warn("telemetry shutdown error", "err", err)
		}
	}()

	ws, err := loadStaticWorkspace()
	if err != nil {
		return err
	}
	logger.Info("workspace loaded", "slug", ws.Slug, "domain", ws.CustomerDomain)
	warnMissingOptionalConfig(logger, ws)

	db, enc, err := openDatabase(logger)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()

	// Box Casdoor JWKS: the only issuer this deployment trusts for Console
	// (public-mux) callers. The issuer is pinned to the canonical Casdoor
	// origin even when AUTH_JWKS_URL points at an in-cluster alias, and a
	// token must also be an access token of a member of the workspace's own
	// organization, issued to the Console's Casdoor app — see userAudiences.
	jwksURL := cmp.Or(os.Getenv("AUTH_JWKS_URL"), ws.CasdoorIssuer+"/.well-known/jwks")
	jwks, err := keyfunc.NewDefaultCtx(ctx, []string{jwksURL})
	if err != nil {
		return fmt.Errorf("create JWKS keyfunc for %s: %w", jwksURL, err)
	}
	clientID := consoleClientID(logger)
	userAuth := consoleUserAuth(logger, jwks, ws, clientID)

	otelInterceptor, err := otelconnect.NewInterceptor(otelconnect.WithTrustRemote())
	if err != nil {
		return fmt.Errorf("create otelconnect interceptor: %w", err)
	}

	repo := &postgres.Repository{DB: db, Encryptor: enc}
	resolver := &workspace.StaticResolver{Workspace: *ws}
	// TrimSpace on every value: these come from Kubernetes Secrets, and a
	// Secret created --from-file (dlt-age holds age-keygen's output verbatim)
	// carries a trailing newline that the central deposit path always trimmed
	// server-side. Untrimmed, the age key fails .age rendering with "malformed
	// recipient" and a token fails auth looking exactly like a wrong token.
	boxCreds := &workspace.StaticBoxCredentials{
		Slug:          ws.Slug,
		GitUsername:   cmp.Or(strings.TrimSpace(os.Getenv("BOX_GIT_USERNAME")), "fairtier-admin"),
		GitToken:      strings.TrimSpace(os.Getenv("BOX_GIT_TOKEN")),
		SnapshotToken: strings.TrimSpace(os.Getenv("BOX_SNAPSHOT_TOKEN")),
		AgePublicKey:  strings.TrimSpace(os.Getenv("BOX_AGE_PUBLIC_KEY")),
	}
	if boxCreds.GitToken == "" {
		logger.Warn("BOX_GIT_TOKEN not set; repo-backed features (pipelines mirror, transformations, box repo editor) will report the credential as missing")
	}

	// In-app notifications: single-tenant, but the LISTEN/NOTIFY bridge is
	// kept so a future multi-replica box deployment behaves like central.
	notificationBroker := workspace.NewNotificationBroker()
	notificationSvc := &workspace.NotificationService{
		Workspaces:    resolver,
		Notifications: repo,
		Broker:        notificationBroker,
		Publisher:     repo,
	}
	go (&postgres.NotificationListener{
		DSN:    os.Getenv("PG_DSN"),
		Broker: notificationBroker,
		Logger: logger,
	}).Run(ctx)

	pipelineMirror := &workspace.PipelineMirror{
		Workspaces:          resolver,
		Credentials:         boxCreds,
		Pipelines:           repo,
		AgeKeys:             boxCreds,
		Renders:             repo,
		Fingerprint:         buildFingerprinter(),
		PipelineCredentials: repo,
		DefinitionRenders:   repo,
		Notifications:       notificationSvc,
		Ownership:           repo,
		Connections:         repo,
		RenderPending:       repo,
		// The .age render injects the customer's own OAuth client pair into
		// google_sheets credentials; without this store the file carries the
		// refresh token but no client_secret and every run fails at the
		// worker (central wires it too — the two renders must agree).
		OAuthClients: repo,
		NewClient:    gitea.NewClient,
		Logger:       logger,
	}

	// Workflows are files too: workflows/<slug>.yaml in the transformations
	// repo, with steps keyed by the targets' file slugs.
	workflowMirror := &workspace.WorkflowMirror{
		Workspaces:        resolver,
		Credentials:       boxCreds,
		Workflows:         repo,
		Pipelines:         repo,
		Transformations:   repo,
		DefinitionRenders: repo,
		Notifications:     notificationSvc,
		NewClient:         gitea.NewClient,
		Logger:            logger,
	}

	// The box repo IS the source of truth, unconditionally: the
	// PIPELINES_GIT_PRIMARY / TRANSFORMATIONS_GIT_PRIMARY levers were retired
	// with the pipelines-as-files Phase 2.5 cleanup, together with the legacy
	// row-is-truth save path they selected. Both env vars are now ignored;
	// the box charts no longer set them.

	// Commit attribution: central reads its users table, the box reads the
	// claims of the token the caller just presented — its database holds no
	// user rows, and the identity lives in the box's own Casdoor, which minted
	// that token. A caller whose token carries no email keeps the platform
	// identity, exactly as a failed central lookup does.
	commitUsers := server.TokenUserReader{}

	pipelineSvc := &workspace.PipelineService{
		Workspaces:    resolver,
		Pipelines:     repo,
		Notifications: notificationSvc,
		Mirror:        &workspace.ThenSyncWorkflows{Primary: pipelineMirror, Workflows: workflowMirror, Logger: logger},
		Ownership:     repo,
		Users:         commitUsers,
		Versions:      pipelineMirror,
		FileStates:    pipelineMirror,
		// The local dlt-worker decrypts credentials from the checkout, and
		// saves commit synchronously.
		StripPollCredentials: os.Getenv("POLL_SOURCE_CREDENTIALS") != "on",
		Connections:          repo,
		// The box mints its own grants since the consent flow moved here
		// (0.16.0), so a save carrying {"oauth":{"grant_id":…}} — the
		// Console's fallback when the connection promotion is unavailable —
		// must redeem locally too. Left unwired in 0.16.0, which failed such
		// saves with "Sign in with Google is not enabled on this server".
		GoogleOAuth: repo,
		// Serve-time parity with the mirror's .age render (see pipelineMirror).
		OAuthClients: repo,
		// A dataset may not be a transformation's schema.
		Transformations: repo,
		RepoFiles:       repo,
		Logger:          logger,
	}

	// "Test connection": the Console queues a probe, this box's own worker
	// runs it. Same credential resolution as the worker poll, so a test of a
	// pipeline that references a Google connection exercises that connection.
	sourceTestSvc := &workspace.SourceTestService{
		Workspaces:   resolver,
		Tests:        repo,
		Pipelines:    repo,
		OAuthClients: repo,
		Connections:  repo,
		Logger:       logger,
	}

	fileDropSvc := &workspace.FileDropService{
		Workspaces: resolver,
		Pipelines:  repo,
		Store:      objstore.New(),
		MaxBytes:   loadFileDropMaxBytes(),
		Logger:     logger,
	}

	transformationMirror := &workspace.TransformationMirror{
		Workspaces:        resolver,
		Credentials:       boxCreds,
		Transformations:   repo,
		Pipelines:         repo,
		DefinitionRenders: repo,
		Notifications:     notificationSvc,
		NewClient:         gitea.NewClient,
		Logger:            logger,
	}
	wireRepoImport(pipelineMirror, transformationMirror, workflowMirror, repo, logger)
	pipelineMirror.Transformations = repo

	transformationSchemas := startTransformationSchemas(ctx, logger, ws, resolver, repo, transformationMirror)
	pipelineSvc.Schemas = transformationSchemas
	pipelineMirror.Schemas = transformationSchemas
	// One lock for every definition write: the API's saves of all three
	// kinds and the adopt passes (HoldSaves).
	workflowMirror.Schemas = transformationSchemas
	// The mass-deletion guard counts the transformations repo's missing
	// files of both kinds together.
	workflowMirror.TransformationRenders = repo
	transformationMirror.WorkflowRenders = repo

	// Secret fingerprints for the reads (none without the credential key).
	readFingerprints := buildReadFingerprints()
	transformationSvc := &workspace.TransformationService{
		Workspaces:      resolver,
		Transformations: repo,
		Pipelines:       repo,
		Notifications:   notificationSvc,
		// A target rename or delete changes workflow files (step keys,
		// cascaded steps), so every converge re-renders them after.
		Mirror:     &workspace.ThenSyncWorkflows{Primary: transformationMirror, Workflows: workflowMirror, Logger: logger},
		Users:      commitUsers,
		Schemas:    transformationSchemas,
		FileStates: transformationMirror,
		RepoFiles:  repo,
		Logger:     logger,
	}
	transformationServer := &server.TransformationServer{Service: transformationSvc, Fingerprints: readFingerprints}

	workflowSvc := &workspace.WorkflowService{
		Workspaces:      resolver,
		Workflows:       repo,
		Pipelines:       repo,
		Transformations: repo,
		Notifications:   notificationSvc,
		Mirror:          workflowMirror,
		Users:           commitUsers,
		Schemas:         transformationSchemas,
		FileStates:      workflowMirror,
		// A step's target's file, for an agent's trigger.
		PipelineFileStates:       pipelineMirror,
		TransformationFileStates: transformationMirror,
		RepoFiles:                repo,
		Logger:                   logger,
	}

	boxRepoSvc := &workspace.BoxRepoService{
		Workspaces:      resolver,
		Credentials:     boxCreds,
		Users:           commitUsers,
		NewClient:       gitea.NewClient,
		NewMirrorClient: gitea.NewMirrorClient,
		Mirrors:         repo,
		Fingerprints:    readFingerprints,
		// The pipelines repo opens to the file methods (MCP's repo tools):
		// definition files only, each one checked and taken in as the adopt
		// pass takes a git push.
		PipelineFiles: pipelineMirror,
		// An agent's write of a workflow or transformation file starts no
		// data flow; its change to the dbt or Rill project is a proposal.
		WorkflowFiles:       workflowMirror,
		TransformationFiles: transformationMirror,
		Logger:              logger,
	}

	demoServer := &server.DemoServer{Service: &workspace.DemoService{
		Workspaces:      resolver,
		Seeds:           repo,
		Pipelines:       pipelineSvc,
		Transformations: transformationSvc,
		BoxRepo:         boxRepoSvc,
		Bucket:          loadDemoBucket(),
		Logger:          logger,
	}}

	// Lakekeeper user management drives the box's own Casdoor: service
	// accounts are created there via the workspace's OIDC app credential —
	// the same admin-API mechanism the central API uses for VM boxes. The
	// audience Secret converges via the on-box CronJob (OnVM skip).
	lkClient := &lakekeeper.Client{}
	tokenProvider := &casdoor.TokenProvider{Endpoint: ws.CasdoorIssuer}
	lakekeeperUserSvc := &workspace.LakekeeperUserService{
		Workspaces: resolver,
		CasdoorAppsFor: func(ws *workspace.Workspace) workspace.CasdoorAppManager {
			return &casdoor.AppManager{
				Endpoint:     ws.CasdoorIssuer,
				ClientID:     ws.OIDCClientID,
				ClientSecret: ws.OIDCClientSecret,
			}
		},
		Lakekeeper: lkClient,
		Tokens:     tokenProvider,
		Logger:     logger,
	}
	warehouseSvc := &workspace.WarehouseService{
		Workspaces:   resolver,
		Lakekeeper:   lkClient,
		Tokens:       tokenProvider,
		Labels:       repo,
		Fingerprints: readFingerprints,
		Logger:       logger,
	}

	// Box-local "Sign in with Google": for a cut-over tenant the central
	// consent flow is unusable by design (central's write freeze refuses the
	// grant redemption), so the box serves its own — the customer registers
	// https://api.customer-<slug>.<baseDomain>/oauth/google/callback in their
	// own Google app. Nil (envs unset) keeps the old behavior: /oauth/google/*
	// answers 501, GetOAuthClient reports flow_available=false.
	googleOAuth := buildGoogleOAuth(logger)

	duckflightClient := duckflight.NewClient()
	queryServer := &server.QueryServer{Workspaces: resolver, Executor: duckflightClient}
	pipelineAssistServer, assistServer := buildAssistServers(resolver, logger)
	// The SQL and error-diagnosis surfaces need more than a caller: the
	// tenant's schema (through the same QueryServer the editor uses) and the
	// run rows the Explain* targets resolve against. Wired here rather than
	// in buildAssistServers because these dependencies exist regardless of
	// which — if any — LLM backend is configured.
	assistServer.Service.Schema = &server.QuerySchemaSource{Query: queryServer}
	assistServer.Service.PipelineRuns = pipelineSvc
	assistServer.Service.TransformationRuns = transformationSvc

	pipelineServer := &server.PipelineServer{Service: pipelineSvc, FileDrop: fileDropSvc, SourceTests: sourceTestSvc, Fingerprints: readFingerprints}
	boxRepoServer := &server.BoxRepoServer{Service: boxRepoSvc}
	dashboardServer := buildDashboards(logger, resolver, boxRepoSvc, boxCreds)
	notificationServer := &server.NotificationServer{Service: notificationSvc}
	workflowServer := &server.WorkflowServer{Service: workflowSvc}

	// The MCP endpoint (off unless MCP_ENABLED=true): a person's own agent
	// calls the same handlers as the Console, authenticated by an access
	// token or an OAuth token issued for /mcp.
	// Its SQL tools get their own QueryServer, which runs every statement in
	// a DuckFlight read-only session; the Console's stays read-write.
	mcpCfg := loadMCPConfig(os.Getenv, ws)
	// Only a workspace administrator may purge an archived pipeline; the
	// workspace's own Casdoor says who is one, as it does for access tokens.
	pipelineSvc.Members = &casdoor.MemberDirectory{
		Endpoint:     mcpCfg.CasdoorDialURL,
		ClientID:     ws.OIDCClientID,
		ClientSecret: ws.OIDCClientSecret,
		Org:          ws.CasdoorOrg,
	}
	// Only an administrator adds, changes, removes or rotates a catalog
	// service account: its credentials go to whoever does.
	lakekeeperUserSvc.Members = pipelineSvc.Members
	// Who sees the administrators' notifications (workspace.AudienceAdmins):
	// the same one lookup as every administrator-only action.
	notificationSvc.Members = pipelineSvc.Members
	notificationSvc.Logger = logger
	// Out-of-band failure alerts, beside the in-app notification: the
	// workspace's own failure webhook (set in the Console by an
	// administrator; nothing is sent while none is set) and, on a hosted
	// workspace, the FairTier API's alert relay, which emails pipeline
	// failures. Both at once; neither depends on the other.
	alertWebhookSvc := &workspace.AlertWebhookService{
		Workspaces: resolver,
		Store:      repo,
		Poster:     webhook.New(),
		Members:    pipelineSvc.Members,
		ConsoleURL: firstCORSOrigin(),
		Logger:     logger,
	}
	// Sent off the request path (workspace.AlertQueue): a worker's report
	// or config poll records the failure and returns; a receiver that hangs
	// delays only its own alerts. Drained on shutdown.
	alertQueue := workspace.NewAlertQueue(
		workspace.FanOutAlerts(buildAlertRelay(os.Getenv, logger), alertWebhookSvc),
		workspace.AlertQueueOptions{Logger: logger})
	defer drainAlerts(logger, alertQueue)
	alerts := alertQueue.Alerter()
	pipelineSvc.Alerts = alerts
	transformationSvc.Alerts = alerts
	workflowSvc.Alerts = alerts
	// The audit trail: every change made through this API, by any client,
	// and every MCP tool call, in this database (README § "The audit trail").
	auditor := buildAuditor(logger, repo, resolver, pipelineSvc.Members)
	// The periodic schemas pass adopts namespaces and commits: a system
	// event of its own, like a sweep's.
	go transformationSchemas.Run(
		workspace.ContextWithAuditSlug(auditor.SystemScope(ctx, "transformation-schemas", "converge.schemas"), ws.Slug),
		ws.Slug, loadDurationEnv("TRANSFORMATION_SCHEMAS_INTERVAL", time.Hour))
	auditRecorder := &server.AuditRecorder{
		Auditor:         auditor,
		Names:           repo,
		ConsoleClientID: clientID,
		ClientIPHeader:  strings.TrimSpace(os.Getenv("AUDIT_CLIENT_IP_HEADER")),
		IsReadOnlySQL:   func(sql string) bool { return mcpserver.CheckReadOnlySQL(sql) == nil },
	}
	auditServer := &server.AuditServer{Workspaces: resolver, Log: repo, Members: pipelineSvc.Members, Tokens: repo, Pushers: repo}
	mcpQuery := buildMCPQuery(mcpCfg, logger, resolver, duckflightClient)
	// One set of buckets for /mcp and the API: a credential and its person
	// spend the same budget wherever they call (docs/mcp.md § Rate limits).
	tokenLimits := loadTokenRateLimits(os.Getenv, logger)
	machineServer := &server.MachineServer{Service: buildMachineStatus(logger, resolver, repo)}
	warehouseServer := &server.WarehouseServer{Service: warehouseSvc}
	// Connections are fully box-local: the consent popup below mints the
	// grant into THIS database, so CreateConnection redeems it here too.
	connectionServer := &server.ConnectionServer{
		Workspaces:   resolver,
		Fingerprints: readFingerprints,
		Service: &workspace.ConnectionService{
			Connections: repo,
			GoogleOAuth: repo,
		},
		Mirror: pipelineMirror,
		Logger: logger,
	}
	// Access tokens are a workspace capability of their own
	// (ACCESS_TOKENS_ENABLED), and MCP needs them: served when either is on.
	accessTokenServer := buildAccessTokens(loadAccessTokensConfig(os.Getenv), mcpCfg, logger, ws, resolver, repo, pipelineSvc.Members)
	mountMCP := buildMCP(mcpCfg, logger, ws, accessTokenServer, userAuth,
		mcpserver.Backends{
			Query:           mcpQuery,
			Pipelines:       pipelineServer,
			Transformations: transformationServer,
			Workflows:       workflowServer,
			Connections:     connectionServer,
			Warehouses:      warehouseServer,
			Repos:           boxRepoServer,
			Notifications:   notificationServer,
			Dashboards:      dashboardServer,
			SQLSafety:       sqlSafety(mcpQuery),
			Audit:           auditRecorder,
			Changes:         auditServer,
			Machine:         machineServer,
			Limits:          tokenLimits,
		}, corsAllowedOrigins())
	go logAgentSQLMode(ctx, mcpCfg, logger, mcpQuery, ws)
	// The public ConnectRPC services take a person's sign-in, or an access
	// token with the workspace:manage scope on the RPCs such a token may
	// call (server.NewWorkspaceAuthInterceptor). Without the token service
	// (neither ACCESS_TOKENS_ENABLED nor MCP_ENABLED) every access token is
	// refused.
	// The audit interceptor runs after authentication: it records who.
	authOpts := connectHandlerOptions(otelInterceptor, server.NewWorkspaceAuthInterceptor(userAuth, apiTokens(accessTokenServer), tokenLimits),
		server.NewAuditInterceptor(auditRecorder))

	mux := http.NewServeMux()
	server.RegisterWorkspacePlane(mux, server.WorkspacePlaneServers{
		Health: &server.HealthServer{
			DB: db, Logger: logger,
			Schema: func(ctx context.Context) (int64, error) { return postgres.SchemaVersion(ctx, db) },
		},
		LakekeeperUsers: &server.LakekeeperUserServer{Service: lakekeeperUserSvc},
		Warehouses:      warehouseServer,
		Snapshots:       &server.SnapshotServer{Workspaces: resolver, Snapshots: boxCreds, HTTPClient: http.DefaultClient},
		Pipelines:       pipelineServer,
		Transformations: transformationServer,
		Workflows:       workflowServer,
		PipelineAssist:  pipelineAssistServer,
		Assist:          assistServer,
		BoxRepos:        boxRepoServer,
		Demo:            demoServer,
		Notifications:   notificationServer,
		Query:           queryServer,
		// OAuth carries the deployment-wide half (redirect URL + state key);
		// nil when the envs are unset, and GetOAuthClient then reports
		// flow_available=false exactly as before.
		OAuthClients: &server.OAuthClientServer{Workspaces: resolver, Clients: repo, OAuth: googleOAuth, Mirror: pipelineMirror, Fingerprints: readFingerprints, Logger: logger},
		// The failure webhook: an administrator sets the address; failed
		// runs are POSTed to it from here (alertWebhookSvc above).
		AlertWebhooks: &server.AlertWebhookServer{Service: alertWebhookSvc, Fingerprints: readFingerprints},
		Connections:   connectionServer,
		AccessTokens:  accessTokenServer,
		Dashboards:    dashboardServer,
		Audit:         auditServer,
		Machine:       machineServer,
		// The same directory PurgePipeline asks, so the Console offers an
		// administrator action exactly to the people allowed it.
		Members: &server.MemberServer{Service: &workspace.MemberService{Workspaces: resolver, Members: pipelineSvc.Members, Logger: logger}},
	}, authOpts)
	mountMCP(mux)
	// With googleOAuth nil the OAuth pair below answers 501 before touching
	// resolver/grants, so passing them unconditionally is safe either way.
	server.RegisterWorkspacePlainHTTP(mux, logger, userAuth, db, resolver, repo, repo, fileDropSvc, googleOAuth, firstCORSOrigin(), auditRecorder)
	// The pre-authentication discovery document.
	bootstrap := server.BootstrapFromWorkspace(ws, clientID, fileDropSvc != nil, googleOAuth != nil)
	advertiseAccessTokens(bootstrap, accessTokenServer)
	// The owner every repository of the box lives under, the adapter's own
	// constant: the Console builds <gitea_web_url>/<owner>/<repo>/commit/<sha>.
	bootstrap.AdvertiseGiteaOwner(gitea.Owner)
	mcpCfg.advertise(bootstrap, ws)
	server.RegisterWorkspaceBootstrap(mux, logger, bootstrap)
	// Who pushed: the box's Gitea delivers each push here, signed by a
	// webhook this process makes on each repository (README § "The audit
	// trail", "Git edits").
	server.RegisterGitPushWebhook(mux, logger, startGitPushWebhooks(ctx, logger, ws, resolver, boxCreds, repo, auditor))

	// Internal mux (:8081): the local dlt-worker's poll + run reporting, and
	// the maintenance job's run report.
	// The worker authenticates with a token from the box's own Casdoor;
	// BoxIssuerTrust binds the tenant from the issuer host exactly as
	// central does, with the static checker pinning the one known slug.
	// No BoxCredentialService: deposits are a central-transition mechanism —
	// this binary reads the same credentials from local config.
	internalOpts, err := buildInternalOpts(ctx, logger, ws, jwks, otelInterceptor)
	if err != nil {
		return err
	}
	internalMux := http.NewServeMux()
	internalServers, serviceNames := buildInternalServers(pipelineSvc, sourceTestSvc, transformationSvc, workflowSvc, repo)
	server.RegisterWorkspaceInternal(internalMux, internalServers, internalOpts)
	capped := connect.WithReadMaxBytes(server.ConnectReadMaxBytes)
	internalMux.Handle(grpchealth.NewHandler(grpchealth.NewStaticChecker(serviceNames...), capped))
	internalMux.Handle(grpcreflect.NewHandlerV1(grpcreflect.NewStaticReflector(serviceNames...), capped))

	// Waited for before the alert queue drains (defers run last first):
	// a sweep finishing its pass at shutdown still gets its alerts out.
	sweeps := startBackgroundSweeps(ctx, logger, backgroundSweeps{
		Slug:                 ws.Slug,
		Repo:                 repo,
		Resolver:             resolver,
		PipelineMirror:       pipelineMirror,
		TransformationMirror: transformationMirror,
		WorkflowMirror:       workflowMirror,
		Pipelines:            pipelineSvc,
		Workflows:            workflowSvc,
		Transformations:      transformationSvc,
		Audit:                auditor,
	})
	defer waitSweeps(logger, sweeps)
	defer cancel() // runs first: the sweeps stop on ctx, even on an early return
	// A source test carries a credential and belongs to nobody once it is
	// answered, so it is swept like an abandoned OAuth grant rather than left
	// to accumulate.
	// Service accounts made before 0.100 carry no workspace tag, and those
	// made before 0.98 issue week-long tokens: tag them and shorten them
	// once, retrying while Casdoor is not up yet.
	go lakekeeperUserSvc.ConvergeServiceAccountsOnce(ctx, ws, time.Minute)
	go workspace.SweepExpiredSourceTests(ctx, repo, loadDurationEnv("SOURCE_TEST_SWEEP_INTERVAL", 15*time.Minute), logger)
	if googleOAuth != nil {
		// This binary now mints grants, so it inherits the abandoned-grant
		// sweep (a row left by a closed popup holds a live refresh token).
		go workspace.SweepExpiredGrants(ctx, repo, loadDurationEnv("OAUTH_GRANT_SWEEP_INTERVAL", time.Hour), logger)
	}
	startTokenExpiryReminder(ctx, sweeps, accessTokenServer, ws.Slug, repo, notificationSvc, alertWebhookSvc, logger)

	corsHandler := wrapPublicHandler(mux, corsAllowedOrigins(), logger)

	h2cProtocols := new(http.Protocols)
	h2cProtocols.SetHTTP1(true)
	h2cProtocols.SetUnencryptedHTTP2(true)

	httpServer := newHTTPServer(":8080", corsHandler, h2cProtocols)

	internalPort := cmp.Or(os.Getenv("INTERNAL_PORT"), "8081")
	tracedInternalMux := telemetry.InstrumentHandler(internalMux, "workspace-api-internal")
	internalServer := newHTTPServer(":"+internalPort, tracedInternalMux, h2cProtocols)

	return serveAndShutdown(ctx, cancel, logger, httpServer, internalServer, internalPort)
}

// A shutdown's budget, one step after the other: serverShutdownTimeout for
// both servers' in-flight requests, sweepStopTimeout for the stuck-run
// sweeps to finish their pass, alertDrainTimeout for the queued failure
// alerts, then telemetryShutdownTimeout to flush traces and metrics.
// shutdownBudget is their sum, and the pod's grace before Kubernetes kills
// the process must leave room above it (podTerminationGrace).
const (
	serverShutdownTimeout    = 10 * time.Second
	sweepStopTimeout         = 4 * time.Second
	alertDrainTimeout        = 15 * time.Second
	telemetryShutdownTimeout = 5 * time.Second

	shutdownBudget = serverShutdownTimeout + sweepStopTimeout + alertDrainTimeout + telemetryShutdownTimeout

	// podTerminationGrace is the terminationGracePeriodSeconds the
	// workspace-gitops chart (charts/workspace-api) gives this pod: 45s, not
	// Kubernetes' default 30s, which shutdownBudget exceeds. A deployment of
	// its own needs at least as much, or a SIGKILL cuts the alert drain
	// short. TestShutdownBudgetFitsThePodGrace keeps the two apart.
	podTerminationGrace = 45 * time.Second
)

// waitSweeps waits, at most sweepStopTimeout, for the stuck-run sweeps to
// queue the alerts of the pass they are in; a sweep stalled on the database
// is left behind rather than costing the drain its time.
func waitSweeps(logger *slog.Logger, sweeps *sync.WaitGroup) {
	stopped := make(chan struct{})
	go func() {
		sweeps.Wait()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(sweepStopTimeout):
		logger.Warn("background sweeps (stuck runs, token expiry reminder) still running at shutdown; their alerts may be lost")
	}
}

// drainAlerts sends the failure alerts still queued when run returns: the
// servers have stopped taking reports by then, so nothing more is queued.
func drainAlerts(logger *slog.Logger, q *workspace.AlertQueue) {
	if q == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), alertDrainTimeout)
	defer cancel()
	if err := q.Close(ctx); err != nil {
		logger.Warn("failure alerts", "err", err)
	}
}

// apiTokens is what verifies access tokens on the ConnectRPC services: the
// token service when buildAccessTokens built one, else nil, which refuses them
// all.
// An untyped nil, so the interceptor's nil check sees it.
func apiTokens(s *server.AccessTokenServer) server.AccessTokenAuthenticator {
	if s == nil {
		return nil
	}
	return s.Service
}

// connectHandlerOptions is every ConnectRPC handler's options: the
// interceptors in order, and the request size cap (server.ConnectReadMaxBytes).
func connectHandlerOptions(interceptors ...connect.Interceptor) connect.HandlerOption {
	return connect.WithHandlerOptions(
		connect.WithReadMaxBytes(server.ConnectReadMaxBytes),
		connect.WithInterceptors(interceptors...),
	)
}

// readHeaderTimeout bounds how long a client may take to send its request
// headers, so idle half-open connections cannot pile up. It does not limit
// bodies or responses: uploads and the notification stream run long.
const readHeaderTimeout = 10 * time.Second

func newHTTPServer(addr string, h http.Handler, protocols *http.Protocols) *http.Server {
	return &http.Server{Addr: addr, Handler: h, Protocols: protocols, ReadHeaderTimeout: readHeaderTimeout}
}

// startGitPushWebhooks keeps a push webhook on each of the box's repositories
// (WORKSPACE_GITEA_WEBHOOK_URL: the address the box's Gitea delivers to,
// which its [security] ALLOWED_HOST_LIST must admit; unset makes none) and
// returns the receiver of their deliveries. Every
// GIT_PUSH_WEBHOOK_ENSURE_INTERVAL (10 minutes) a deleted or disabled hook
// is put back, and a hook whose deliveries keep failing the signature check
// is replaced as soon as they do (workspace/git_push_watch.go).
func startGitPushWebhooks(ctx context.Context, logger *slog.Logger, ws *workspace.Workspace, resolver workspace.Resolver, creds workspace.BoxGitCredentialStore, repo *postgres.Repository, auditor *workspace.Auditor) *workspace.GitPushReceiver {
	watch := workspace.NewGitPushSignatureWatch(ws.Slug, auditor)
	hooks := &workspace.GitPushWebhooks{
		Workspaces: resolver, Credentials: creds, NewClient: gitea.NewHookClient, Store: repo,
		URL: strings.TrimSpace(os.Getenv("WORKSPACE_GITEA_WEBHOOK_URL")), Slug: ws.Slug, Auditor: auditor, Logger: logger,
		Watch: watch,
	}
	go hooks.Run(workspace.ContextWithAuditSlug(ctx, ws.Slug), loadDurationEnv("GIT_PUSH_WEBHOOK_ENSURE_INTERVAL", 10*time.Minute))
	return &workspace.GitPushReceiver{
		Workspaces: resolver, Credentials: creds, NewClient: gitea.NewPushHistoryClient, Store: repo,
		Owner: gitea.Owner, Slug: ws.Slug, Logger: logger, Watch: watch,
	}
}

// wireRepoImport turns on hydration (control-plane/workspace-split Phase 3B).
// This database starts empty on a new box, and adoption only ever looks at
// files it holds a render row for — so without an import pass the box would
// serve nothing until every pipeline and transformation had been saved through
// it once. Wiring the importer lets the adopt sweep read the repo's untracked
// definition files back into rows with their ids intact; the pass stays
// read-only toward the repo. WORKSPACE_IMPORT_FROM_REPO=off disables it.
// Central never wires this: there the Console is the only create path.
//
// The same switch turns on the adoption of deletions from the repo: a
// rendered file removed in git archives its pipeline or deletes its
// transformation or workflow (workspace/mirror_deletions.go). With it off,
// only edits to already-rendered files are adopted, and a converge writes a
// removed file back.
func wireRepoImport(pipelines *workspace.PipelineMirror, transformations *workspace.TransformationMirror, workflows *workspace.WorkflowMirror, repo *postgres.Repository, logger *slog.Logger) {
	if os.Getenv("WORKSPACE_IMPORT_FROM_REPO") == "off" {
		logger.Info("repo import disabled: definitions already in the workspace repositories will not be loaded into this database")
		return
	}
	pipelines.Importer = repo
	transformations.Importer = repo
	workflows.Importer = repo
}

// backgroundSweeps carries the wiring for the periodic sweeps.
type backgroundSweeps struct {
	Slug                 string
	Repo                 *postgres.Repository
	Resolver             *workspace.StaticResolver
	PipelineMirror       *workspace.PipelineMirror
	TransformationMirror *workspace.TransformationMirror
	WorkflowMirror       *workspace.WorkflowMirror
	Pipelines            *workspace.PipelineService
	Workflows            *workspace.WorkflowService
	Transformations      *workspace.TransformationService
	Audit                *workspace.Auditor
}

// startBackgroundSweeps launches the sweeps that run in the central
// platform-worker today; this binary is single-replica on the box, so it
// hosts them itself. The stuck-run sweeps are scoped to the box's own slug: every other box write
// path is slug-gated in depth, and this keeps a mispointed PG_DSN from
// failing another tenant's in-flight runs. The returned WaitGroup is done
// once the stuck-run sweeps, which raise failure alerts, have stopped.
func startBackgroundSweeps(ctx context.Context, logger *slog.Logger, s backgroundSweeps) *sync.WaitGroup {
	var alerting sync.WaitGroup
	// Both planes are git-primary unconditionally since the Phase 2.5
	// cleanup, so the adopt sweep — the read-only half that pulls
	// out-of-band repo edits back into the cache — always runs.
	sweeper := &workspace.AdoptSweeper{
		Workspaces:      s.Resolver,
		Mirror:          s.PipelineMirror,
		Transformations: s.TransformationMirror,
		Workflows:       s.WorkflowMirror,
		Logger:          logger,
		ConvergeOnStart: true,
		Audit:           s.Audit,
	}
	go sweeper.Run(ctx, loadDurationEnv("PIPELINE_ADOPT_SWEEP_INTERVAL", 10*time.Minute))

	auditSweeper := &workspace.AuditSweeper{Log: s.Repo, Retention: auditRetention(logger), Logger: logger}
	go auditSweeper.Run(ctx, loadDurationEnv("AUDIT_SWEEP_INTERVAL", 5*time.Minute))

	// The workflow sweep judges runs by their step transitions, so it runs
	// even when the pipeline sweep is off; only its running-step rule
	// follows the worker's limits.
	workflowInterval := loadDurationEnv("WORKFLOW_RUN_STUCK_SWEEP_INTERVAL", 5*time.Minute)
	workflowSweeper := &workspace.WorkflowStuckRunSweeper{
		Service: s.Workflows,
		Slug:    s.Slug,
		Policy:  workflowStuckPolicy(logger, workflowInterval),
		Logger:  logger,
	}
	alerting.Go(func() { workflowSweeper.Run(ctx, workflowInterval) })

	if timeout := transformationStuckRunTimeout(logger); timeout > 0 {
		transformationSweeper := &workspace.TransformationStuckRunSweeper{
			Service: s.Transformations,
			Slug:    s.Slug,
			Timeout: timeout,
			Logger:  logger,
		}
		interval := loadDurationEnv("TRANSFORMATION_RUN_STUCK_SWEEP_INTERVAL", 5*time.Minute)
		alerting.Go(func() { transformationSweeper.Run(ctx, interval) })
	}

	timeout := stuckRunTimeout(logger)
	if timeout == 0 {
		return &alerting
	}
	stuckSweeper := &workspace.StuckRunSweeper{
		Store:   s.Repo,
		Service: s.Pipelines,
		Slug:    s.Slug,
		Timeout: timeout,
		Logger:  logger,
	}
	interval := loadDurationEnv("PIPELINE_RUN_STUCK_SWEEP_INTERVAL", 5*time.Minute)
	alerting.Go(func() { stuckSweeper.Run(ctx, interval) })
	return &alerting
}

// transformationStuckRunTimeout resolves the transformation stuck-run sweep's
// timeout; 0 means do not run it. A dbt run is one attempt under the
// worker's TRANSFORMATION_RUN_TIMEOUT_SECONDS (read here under that name and
// with the worker's default), so the sweep waits that plus StuckRunGrace;
// TRANSFORMATION_RUN_STUCK_TIMEOUT can lengthen it, never shorten it. The
// worker always runs dbt in a supervised subprocess, so PIPELINE_SUBPROCESS
// does not apply here.
func transformationStuckRunTimeout(logger *slog.Logger) time.Duration {
	limit := time.Duration(loadIntEnv(logger, "TRANSFORMATION_RUN_TIMEOUT_SECONDS",
		int(workspace.DefaultTransformationRunTimeout/time.Second))) * time.Second
	timeout, warning := workspace.StuckRunTimeoutFor(workspace.TransformationWorkerRunLimits(limit),
		loadDurationEnv("TRANSFORMATION_RUN_STUCK_TIMEOUT", 0))
	if warning != "" {
		logger.Warn("transformation stuck-run sweep: "+warning, "run_timeout", limit)
	}
	return timeout
}

// workflowStuckPolicy resolves the workflow sweep's policy. A step is a
// pipeline or transformation run the worker executes under the same limits
// as on its own, so a running step gets the pipeline sweep's derived timeout;
// WORKFLOW_RUN_STUCK_TIMEOUT can lengthen it, never shorten it (as
// PIPELINE_RUN_STUCK_TIMEOUT does), and a worker without a time limit turns
// the running-step rule off. A run with no running step may sit idle for
// DefaultWorkflowIdleGrace plus one sweep interval.
func workflowStuckPolicy(logger *slog.Logger, interval time.Duration) workspace.WorkflowStuckPolicy {
	limits := workerRunLimits(logger)
	timeout, warning := workspace.StuckRunTimeoutFor(limits, loadDurationEnv("WORKFLOW_RUN_STUCK_TIMEOUT", 0))
	if warning != "" {
		logger.Warn("workflow stuck-run sweep: "+warning, "attempt_timeout", limits.AttemptTimeout,
			"max_retries", limits.MaxRetries, "retry_base_delay", limits.RetryBaseDelay)
	}
	return workspace.WorkflowStuckPolicy{StepTimeout: timeout, IdleGrace: workspace.DefaultWorkflowIdleGrace + interval}
}

// stuckRunTimeout resolves the stuck-run sweep's timeout; 0 means do not run
// the sweep. The sweep fails rows the pipeline worker writes, so its timeout
// is derived from the worker's own run limits, read under the worker's own
// variable names (and defaults) so that one setting configures both sides.
// PIPELINE_RUN_STUCK_TIMEOUT can lengthen it, never shorten it below what the
// worker may legitimately take — see workspace.StuckRunTimeoutFor.
func stuckRunTimeout(logger *slog.Logger) time.Duration {
	limits := workerRunLimits(logger)
	timeout, warning := workspace.StuckRunTimeoutFor(limits, loadDurationEnv("PIPELINE_RUN_STUCK_TIMEOUT", 0))
	if warning != "" {
		logger.Warn("pipeline stuck-run sweep: "+warning, "attempt_timeout", limits.AttemptTimeout,
			"max_retries", limits.MaxRetries, "retry_base_delay", limits.RetryBaseDelay)
	}
	return timeout
}

// workerRunLimits reads the pipeline worker's run limits from the same
// variables the worker reads, falling back to the worker's defaults.
func workerRunLimits(logger *slog.Logger) workspace.WorkerRunLimits {
	l := workspace.DefaultWorkerRunLimits()
	l.AttemptTimeout = time.Duration(loadIntEnv(logger, "PIPELINE_RUN_TIMEOUT_SECONDS", int(l.AttemptTimeout/time.Second))) * time.Second
	l.MaxRetries = loadIntEnv(logger, "PIPELINE_MAX_RETRIES", l.MaxRetries)
	l.RetryBaseDelay = time.Duration(loadIntEnv(logger, "PIPELINE_RETRY_BASE_DELAY", int(l.RetryBaseDelay/time.Second))) * time.Second
	// The worker enforces its wall-clock limit only on a run isolated in a
	// subprocess; an in-process run cannot be interrupted, so it has none.
	switch strings.ToLower(os.Getenv("PIPELINE_SUBPROCESS")) {
	case "0", "false", "no":
		l.AttemptTimeout = 0
	}
	return l
}

// loadIntEnv reads an integer env var, warning and falling back on a bad value.
func loadIntEnv(logger *slog.Logger, name string, fallback int) int {
	v := os.Getenv(name)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		logger.Warn("invalid integer env, using fallback", "name", name, "value", v, "fallback", fallback)
		return fallback
	}
	return n
}

// loadStaticWorkspace builds the single workspace this deployment serves from
// WORKSPACE_* env. Slug, customer domain, Casdoor org and Casdoor issuer are
// required; service endpoints default to the box's standard hostname scheme
// (<service>.<customerDomain>). The Casdoor org and issuer are supplied
// explicitly rather than reconstructed from the slug — that "customer-<slug>"
// / "auth.<domain>" naming is the control plane's, created by provisioning, so
// the box is told it and treats it as opaque.
func loadStaticWorkspace() (*workspace.Workspace, error) {
	slug := os.Getenv("WORKSPACE_SLUG")
	if slug == "" {
		return nil, errors.New("WORKSPACE_SLUG environment variable not set")
	}
	// The slug is the tenant key (customer_slug rows, the worker-token match)
	// and appears in the customer domain — a bad value fails at startup here
	// instead of as opaque errors later.
	if !dnsLabelRE.MatchString(slug) {
		return nil, fmt.Errorf("WORKSPACE_SLUG %q is not a DNS label (lowercase letters, digits, hyphens)", slug)
	}
	customerDomain := os.Getenv("WORKSPACE_CUSTOMER_DOMAIN")
	if customerDomain == "" {
		return nil, errors.New("WORKSPACE_CUSTOMER_DOMAIN environment variable not set (the box's public domain, e.g. customer-acme.fairtier.com)")
	}
	// Central workspace rows may carry the wildcard-certificate form; every
	// derived endpoint needs the bare domain, so normalize once here.
	customerDomain = strings.TrimPrefix(customerDomain, "*.")
	if err := validateCustomerDomain(customerDomain); err != nil {
		return nil, fmt.Errorf("WORKSPACE_CUSTOMER_DOMAIN %q: %w", customerDomain, err)
	}
	casdoorOrg := os.Getenv("WORKSPACE_CASDOOR_ORG")
	if casdoorOrg == "" {
		return nil, errors.New("WORKSPACE_CASDOOR_ORG environment variable not set (the Casdoor org owning this workspace's users)")
	}
	casdoorIssuer := os.Getenv("WORKSPACE_CASDOOR_ISSUER")
	if casdoorIssuer == "" {
		return nil, errors.New("WORKSPACE_CASDOOR_ISSUER environment variable not set (the box Casdoor base URL)")
	}

	return &workspace.Workspace{
		Slug:                slug,
		OnVM:                true,
		CustomerDomain:      customerDomain,
		LakekeeperURL:       cmp.Or(os.Getenv("WORKSPACE_LAKEKEEPER_URL"), "https://lakekeeper."+customerDomain),
		LakekeeperDialURL:   os.Getenv("WORKSPACE_LAKEKEEPER_DIAL_URL"),
		LakekeeperWarehouse: cmp.Or(os.Getenv("WORKSPACE_LAKEKEEPER_WAREHOUSE"), "default"),
		CasdoorIssuer:       casdoorIssuer,
		CasdoorOrg:          casdoorOrg,
		OIDCClientID:        os.Getenv("WORKSPACE_OIDC_CLIENT_ID"),
		OIDCClientSecret:    os.Getenv("WORKSPACE_OIDC_CLIENT_SECRET"),
		DuckFlightURL:       cmp.Or(os.Getenv("WORKSPACE_DUCKFLIGHT_URL"), "https://duckflight."+customerDomain),
		DuckFlightDialURL:   os.Getenv("WORKSPACE_DUCKFLIGHT_DIAL_URL"),
		DuckFlightAuthToken: os.Getenv("WORKSPACE_DUCKFLIGHT_AUTH_TOKEN"),
		EffectiveS3:         loadS3Config(),
		RillEnabled:         os.Getenv("WORKSPACE_RILL_ENABLED") != "false",
		CubeEnabled:         os.Getenv("WORKSPACE_CUBE_ENABLED") == "true",
		RillURL:             cmp.Or(os.Getenv("WORKSPACE_RILL_URL"), "https://rill."+customerDomain),
		CubeURL:             cmp.Or(os.Getenv("WORKSPACE_CUBE_URL"), "https://cube."+customerDomain),
		// Unset = the public hostname, exactly as before. Like the two
		// *_DIAL_URL overrides above — and unlike every other URL here —
		// these are only ever dialed by this process and never advertised, so
		// an in-cluster value is safe and would break the Console anywhere
		// else. Gitea's advertised twin is GiteaWebURL below; the snapshot
		// sidecar needs none, since nothing advertises it at all; see
		// Workspace.BoxGiteaURL.
		GiteaURL:    os.Getenv("WORKSPACE_GITEA_URL"),
		SnapshotURL: os.Getenv("WORKSPACE_RILL_SNAPSHOT_URL"),
		// The address the Console links commits to: the public hostname,
		// like Rill's, never the dial override above.
		GiteaWebURL: cmp.Or(os.Getenv("WORKSPACE_GITEA_WEB_URL"), "https://git."+customerDomain),

		// Optional: agent (MCP) SQL runs with it when set; see docs/mcp.md.
		DuckFlightReadOnlyAuthToken: os.Getenv("WORKSPACE_DUCKFLIGHT_READONLY_AUTH_TOKEN"),
	}, nil
}

// dnsLabelRE is the DNS-label charset the slug must satisfy (it appears in the
// customer domain and is used as the tenant key).
var dnsLabelRE = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)

// validateCustomerDomain rejects values that are not a plain lowercase
// hostname: every WORKSPACE_* endpoint default is built as
// "https://<service>." + domain, so a scheme, path, space, or single label
// would produce valid-looking but unreachable URLs that only fail later.
func validateCustomerDomain(domain string) error {
	switch {
	case strings.Contains(domain, "://"):
		return errors.New("must be a bare hostname, not a URL")
	case strings.ContainsAny(domain, "/ "):
		return errors.New("must not contain a path or whitespace")
	case !strings.Contains(domain, "."):
		return errors.New("must be a fully qualified domain")
	case domain != strings.ToLower(domain):
		return errors.New("must be lowercase")
	}
	return nil
}

// warnMissingOptionalConfig flags env that is not required to boot but backs
// features that will otherwise fail at first use, so an operator sees the gap
// at startup instead of in a user-facing error.
func warnMissingOptionalConfig(logger *slog.Logger, ws *workspace.Workspace) {
	if ws.OIDCClientID == "" || ws.OIDCClientSecret == "" {
		logger.Warn("WORKSPACE_OIDC_CLIENT_ID/_SECRET not set; Lakekeeper user management will fail")
	}
	if !workspace.SlugHoldsServiceAccounts(ws.Slug) {
		logger.Warn(`WORKSPACE_SLUG has "org" as a hyphen-separated word; Casdoor cannot hold this workspace's catalog service accounts, so none can be added`, "slug", ws.Slug)
	}
	if s3 := ws.EffectiveS3; s3.Bucket == "" || s3.AccessKeyID == "" || s3.SecretAccessKey == "" {
		logger.Warn("WORKSPACE_S3_* incomplete; file-upload pipelines are unavailable")
	}
	if ws.DuckFlightAuthToken == "" {
		logger.Warn("WORKSPACE_DUCKFLIGHT_AUTH_TOKEN not set; the query engine is disabled")
	}
}

// loadS3Config reads the workspace bucket (the box's fairtier-storage Secret)
// from WORKSPACE_S3_* env.
func loadS3Config() core.S3Config {
	return core.S3Config{
		Bucket:          os.Getenv("WORKSPACE_S3_BUCKET"),
		KeyPrefix:       os.Getenv("WORKSPACE_S3_KEY_PREFIX"),
		Endpoint:        os.Getenv("WORKSPACE_S3_ENDPOINT"),
		Region:          cmp.Or(os.Getenv("WORKSPACE_S3_REGION"), "auto"),
		AccessKeyID:     os.Getenv("WORKSPACE_S3_ACCESS_KEY_ID"),
		SecretAccessKey: os.Getenv("WORKSPACE_S3_SECRET_ACCESS_KEY"),
	}
}

// openDatabase connects to the box Postgres (PG_DSN), runs the platform
// migration set (control-plane tables stay empty — harmless), and builds the
// at-rest credential encryptor from CREDENTIAL_ENCRYPTION_KEY (optional).
func openDatabase(logger *slog.Logger) (*sql.DB, crypto.Encryptor, error) {
	dsn := os.Getenv("PG_DSN")
	if dsn == "" {
		return nil, nil, errors.New("PG_DSN environment variable not set")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to open database: %w", err)
	}
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, nil, fmt.Errorf("failed to ping database: %w", err)
	}
	if err := postgres.Migrate(db); err != nil {
		_ = db.Close()
		return nil, nil, fmt.Errorf("failed to run migrations: %w", err)
	}
	// The pool is shared by the Console, the worker poll and the background
	// sweeps, so its saturation is a whole-box symptom rather than any one
	// handler's — worth publishing, not worth refusing to serve over.
	if err := postgres.ObserveDBStats(db); err != nil {
		logger.Warn("database pool metrics unavailable", "err", err)
	}
	logger.Info("database ready")

	enc, err := crypto.EncryptorFromEnv()
	if err != nil {
		_ = db.Close()
		return nil, nil, fmt.Errorf("init credential encryptor: %w", err)
	}
	if ring, ok := enc.(*crypto.Keyring); ok {
		logger.Info("credential encryption enabled",
			"key_id", ring.PrimaryKeyID(), "readable_key_ids", ring.KeyIDs())
	}
	if err := postgres.MigrateEncryptCredentials(db, enc); err != nil {
		_ = db.Close()
		return nil, nil, fmt.Errorf("encrypt existing credentials: %w", err)
	}
	if err := rewrapCredentials(db, enc, logger); err != nil {
		_ = db.Close()
		return nil, nil, err
	}
	return db, enc, syncPipelineConnections(db, enc, logger)
}

// syncPipelineConnections fills an empty pipelines.connection_id from the
// copy the stored credentials keep (migration 000021; it never clears or
// replaces one), after the rewrap, which may have changed the key they need.
// On error it closes db, as openDatabase does.
func syncPipelineConnections(db *sql.DB, enc crypto.Encryptor, logger *slog.Logger) error {
	n, err := (&postgres.Repository{DB: db, Encryptor: enc}).SyncPipelineConnections(context.Background(), logger)
	if err != nil {
		_ = db.Close()
		return fmt.Errorf("sync pipeline connections: %w", err)
	}
	if n > 0 {
		logger.Info("pipeline connections filled from their credentials", "pipelines", n)
	}
	return nil
}

// rewrapCredentials re-encrypts anything not under the current primary key,
// when CREDENTIAL_ENCRYPTION_REWRAP is on. The box runs its own key, so a box
// rotates independently of central and of every other box.
func rewrapCredentials(db *sql.DB, enc crypto.Encryptor, logger *slog.Logger) error {
	if !postgres.RewrapEnabled() {
		return nil
	}

	n, err := postgres.RewrapEncrypted(db, enc, postgres.WorkspaceEncryptedColumns())
	if err != nil {
		return fmt.Errorf("rewrap credentials under the current key: %w", err)
	}
	if n > 0 {
		logger.Info("rewrapped credentials under the current key", "rows", n)
	}
	return nil
}

// buildInternalOpts assembles the internal-mux (:8081, local dlt-worker)
// handler options: tracing + tenant-bound service auth. The box serves exactly
// one tenant, so the trust anchor is its single known Casdoor issuer
// (ws.CasdoorIssuer); a token minted there binds this box's slug. This is the
// box counterpart of the control plane's BoxIssuerTrust, which must instead
// discriminate many box issuers by regex — a distinction the box does not
// have.
func buildInternalOpts(_ context.Context, logger *slog.Logger, ws *workspace.Workspace,
	jwks keyfunc.Keyfunc, otelInterceptor connect.Interceptor,
) (connect.HandlerOption, error) {
	// The rollout-era "log" mode is gone: the internal API always enforces
	// service auth. Fail loudly rather than silently tightening a deployment
	// that still sets the variable.
	if mode := os.Getenv("INTERNAL_AUTH_MODE"); mode != "" && mode != "enforce" {
		return nil, fmt.Errorf("INTERNAL_AUTH_MODE %q is not supported: the internal API always enforces service auth; unset the variable", mode)
	}

	worker, others, err := internalApps(os.Getenv)
	if err != nil {
		return nil, err
	}
	boxTrust := core.NewPinnedBoxTrust(ws.CasdoorIssuer, ws.Slug, jwks)
	return connectHandlerOptions(
		otelInterceptor,
		core.NewInternalAuthInterceptor(jwks, boxTrust, logger),
		core.RequireInternalApps(worker, others),
	), nil
}

// defaultInternalMaintenanceApp is the box Casdoor application of the
// nightly iceberg-maintenance job, as the workspace's GitOps tree names it.
const defaultInternalMaintenanceApp = "iceberg-maintenance"

// internalApps is who may call the internal API, and what: the maintenance
// job's application (INTERNAL_MAINTENANCE_APP, default "iceberg-maintenance")
// its run report and nothing else, and the worker's every other procedure.
// The job needs no more, and a token of it that reached the worker RPCs
// would read every pipeline credential. The report is the job's alone
// (core.RequireInternalApps): since 0.89.0 the worker's client may no longer
// send it (README § "Configuration", INTERNAL_MAINTENANCE_APP).
func internalApps(getenv func(string) string) (string, map[string][]string, error) {
	worker := internalWorkerApp(getenv)
	maintenance := cmp.Or(strings.TrimSpace(getenv("INTERNAL_MAINTENANCE_APP")), defaultInternalMaintenanceApp)
	if maintenance == worker {
		return "", nil, fmt.Errorf("INTERNAL_MAINTENANCE_APP %q is also INTERNAL_WORKER_APP: the maintenance job needs a client of its own", maintenance)
	}
	return worker, map[string][]string{
		maintenance: {machinev1connect.MaintenanceReportServiceReportMaintenanceRunProcedure},
	}, nil
}

// defaultInternalWorkerApp is the box Casdoor application of the dlt-worker,
// as the workspace's GitOps tree names it.
const defaultInternalWorkerApp = "dlt-worker"

// internalWorkerApp is the one Casdoor application whose tokens the internal
// API accepts (INTERNAL_WORKER_APP, default "dlt-worker"): any other
// application of the box's Casdoor — a data-platform user's included — signs
// with the same issuer, and would otherwise read every pipeline credential.
func internalWorkerApp(getenv func(string) string) string {
	return cmp.Or(strings.TrimSpace(getenv("INTERNAL_WORKER_APP")), defaultInternalWorkerApp)
}

// buildInternalServers bundles the worker-facing handlers plus the health/
// reflection service-name list that matches what is actually mounted. The box
// binary never mounts BoxCredentialService: deposits are central-side, and the
// minter-only FetchBoxSecrets it once served (DuckFlight reconcile SQL from
// this database's connections) was retired with query-time federation
// (2026-08-27) — the box-secrets sync loop tolerates the endpoint's absence,
// exactly as before 0.16.0.
func buildInternalServers(
	pipelineSvc *workspace.PipelineService,
	sourceTestSvc *workspace.SourceTestService,
	transformationSvc *workspace.TransformationService,
	workflowSvc *workspace.WorkflowService,
	maintenanceRuns workspace.MaintenanceRunStore,
) (server.WorkspaceInternalServers, []string) {
	servers := server.WorkspaceInternalServers{
		Pipelines:       server.NewInternalPipelineServer(pipelineSvc, sourceTestSvc),
		Transformations: server.NewInternalTransformationServer(transformationSvc),
		Workflows:       server.NewInternalWorkflowServer(workflowSvc),
		// The nightly iceberg-maintenance job's run reports, read back by
		// the machine status. Same worker token as the dlt-worker's.
		MaintenanceReports: server.NewMaintenanceReportServer(&workspace.MaintenanceReportService{Runs: maintenanceRuns}),
	}
	names := append(workspaceServiceNamesWithoutBoxCredential(), machinev1connect.MaintenanceReportServiceName)
	return servers, names
}

// buildGoogleOAuth wires the box-local "Sign in with Google" consent flow from
// GOOGLE_OAUTH_REDIRECT_URL + GOOGLE_OAUTH_STATE_SECRET — the deployment-wide
// half only; the client pair is the customer's own, looked up per call. Nil
// (both unset) keeps the flow off: /oauth/google/* answers 501 and the Console
// falls back exactly as before. Half-set configuration is a warning, not a
// fatal: a box must keep serving lake queries whatever the OAuth wiring says.
func buildGoogleOAuth(logger *slog.Logger) *oauthgoogle.Client {
	redirectURL := os.Getenv("GOOGLE_OAUTH_REDIRECT_URL")
	stateSecret := os.Getenv("GOOGLE_OAUTH_STATE_SECRET")
	if redirectURL == "" && stateSecret == "" {
		return nil
	}
	if redirectURL == "" || stateSecret == "" {
		logger.Warn("google oauth disabled: GOOGLE_OAUTH_REDIRECT_URL and GOOGLE_OAUTH_STATE_SECRET must both be set")
		return nil
	}
	client, err := oauthgoogle.New(redirectURL, stateSecret)
	if err != nil {
		logger.Warn("google oauth disabled", "err", err)
		return nil
	}
	return client
}

// buildMachineStatus wires the machine status: the workspace's bucket with
// the key the API already holds, the cluster's API with the pod's service
// account (outside Kubernetes those parts are unknown), and the host's /proc
// and root filesystem.
func buildMachineStatus(logger *slog.Logger, resolver workspace.Resolver, maintenanceRuns workspace.MaintenanceRunStore) *workspace.MachineStatusService {
	svc := &workspace.MachineStatusService{
		Workspaces:      resolver,
		Objects:         objstore.New(),
		Host:            hoststat.Reader{},
		MaintenanceRuns: maintenanceRuns,
		Logger:          logger,
	}
	if c, ok := kube.InCluster(os.Getenv); ok {
		svc.Cluster = c
	}
	return svc
}

// workspaceServiceNamesWithoutBoxCredential filters the central service-name
// list down to what this binary actually mounts.
func workspaceServiceNamesWithoutBoxCredential() []string {
	names := make([]string, 0, len(server.WorkspaceServiceNames))
	for _, n := range server.WorkspaceServiceNames {
		if n == boxcredentialv1connect.BoxCredentialServiceName {
			continue
		}
		names = append(names, n)
	}
	return names
}

// buildAssistServers wires the AI-drafting servers. Nil caller (no provider
// configured) keeps the draft RPCs on UNIMPLEMENTED.
func buildAssistServers(resolver workspace.Resolver, logger *slog.Logger) (*server.PipelineAssistServer, *server.AssistServer) {
	structuredCaller := chooseStructuredCaller(os.Getenv, logger)

	draftLimiter := workspace.NewMemoryRateLimiter(10, time.Minute)
	pipelineAssist := &workspace.PipelineAssistService{
		Workspaces: resolver,
		Limiter:    draftLimiter,
		Logger:     logger,
	}
	assistSvc := &workspace.AssistService{
		Workspaces: resolver,
		Limiter:    draftLimiter,
		Logger:     logger,
	}
	if structuredCaller != nil {
		drafter := llm.NewDrafter(structuredCaller, logger)
		pipelineAssist.Drafter = drafter
		assistSvc.Transformations = drafter
		assistSvc.Rill = drafter
		assistSvc.Sql = drafter
		assistSvc.Explainer = drafter
	}
	return &server.PipelineAssistServer{Service: pipelineAssist}, &server.AssistServer{Service: assistSvc}
}

// relayIdentity returns the client-credentials identity every FairTier API
// relay authenticates with — this workspace's own Casdoor token endpoint and
// OAuth client pair. The generic FAIRTIER_RELAY_* names are read first; the
// assist-named trio is honoured as a fallback for one release so a hosted
// chart that predates the generic names keeps drafting.
func relayIdentity(getenv func(string) string) (tokenURL, clientID, clientSecret string) {
	tokenURL = cmp.Or(getenv("FAIRTIER_RELAY_TOKEN_URL"), getenv("FAIRTIER_ASSIST_TOKEN_URL"))
	clientID = cmp.Or(getenv("FAIRTIER_RELAY_OIDC_CLIENT_ID"), getenv("FAIRTIER_ASSIST_OIDC_CLIENT_ID"))
	clientSecret = cmp.Or(getenv("FAIRTIER_RELAY_OIDC_CLIENT_SECRET"), getenv("FAIRTIER_ASSIST_OIDC_CLIENT_SECRET"))
	return tokenURL, clientID, clientSecret
}

// buildAlertRelay wires pipeline-failure emails through the FairTier API's
// alert relay when FAIRTIER_ALERT_RELAY_URL is set (by the hosted chart, never
// by hand). Nil leaves the relay out: a failed run then raises the in-app
// notification and, when one is set, the workspace's own failure webhook
// (workspace.AlertWebhookService), which runs beside the relay either way. A
// half-set configuration is a warning, not a fatal — a workspace keeps
// serving whatever the alert wiring says.
func buildAlertRelay(getenv func(string) string, logger *slog.Logger) workspace.FailureAlerter {
	baseURL := getenv("FAIRTIER_ALERT_RELAY_URL")
	if baseURL == "" {
		return nil
	}
	tokenURL, clientID, clientSecret := relayIdentity(getenv)
	if tokenURL == "" || clientID == "" || clientSecret == "" {
		logger.Warn("pipeline failure alerts disabled: FAIRTIER_ALERT_RELAY_URL is set but FAIRTIER_RELAY_TOKEN_URL or the OIDC client pair is missing")
		return nil
	}
	logger.Info("pipeline failure alerts enabled", "provider", "fairtier_relay")
	return relay.NewAlertClient(baseURL, &relay.TokenSource{
		TokenURL:     tokenURL,
		ClientID:     clientID,
		ClientSecret: clientSecret,
	}, logger)
}

// chooseStructuredCaller picks the LLM backend for AI drafting; first match
// wins, nil means unconfigured (the draft RPCs answer UNIMPLEMENTED):
//
//  1. DEEPSEEK_API_KEY (+DEEPSEEK_MODEL) — a self-hoster's own DeepSeek key.
//  2. ANTHROPIC_API_KEY (+ANTHROPIC_MODEL) — a self-hoster's own Anthropic key.
//  3. LLM_BASE_URL + LLM_API_KEY + LLM_MODEL — any OpenAI-compatible endpoint
//     (OpenAI, Groq, a local Ollama/vLLM; LLM_API_KEY may be "none" for
//     endpoints without auth, but must be set so a half-configured pair is
//     visible rather than silently unauthenticated).
//  4. FAIRTIER_ASSIST_URL + the relay identity (FAIRTIER_RELAY_TOKEN_URL +
//     FAIRTIER_RELAY_OIDC_CLIENT_ID/_SECRET, see relayIdentity) — the FairTier
//     API assist relay. Set by the hosted chart, never by hand, which is what
//     makes any explicit self-hoster key above win automatically.
//
// Explicit keys sit above the relay on purpose: an operator who configures
// their own provider has opted out of relayed drafting entirely.
func chooseStructuredCaller(getenv func(string) string, logger *slog.Logger) llm.StructuredCaller {
	switch {
	case getenv("DEEPSEEK_API_KEY") != "":
		logger.Info("AI drafting enabled", "provider", "deepseek")
		return llm.NewDeepSeekCaller(getenv("DEEPSEEK_API_KEY"), getenv("DEEPSEEK_MODEL"), logger)
	case getenv("ANTHROPIC_API_KEY") != "":
		logger.Info("AI drafting enabled", "provider", "anthropic")
		return llm.NewAnthropicCaller(getenv("ANTHROPIC_API_KEY"), getenv("ANTHROPIC_MODEL"), logger)
	case getenv("LLM_BASE_URL") != "":
		return openAICompatCallerFromEnv(getenv, logger)
	case getenv("FAIRTIER_ASSIST_URL") != "":
		tokenURL, clientID, clientSecret := relayIdentity(getenv)
		if tokenURL == "" || clientID == "" || clientSecret == "" {
			logger.Warn("AI drafting disabled: FAIRTIER_ASSIST_URL is set but the relay token URL or OIDC client pair is missing")
			return nil
		}
		logger.Info("AI drafting enabled", "provider", "fairtier_relay")
		return llm.NewRemoteCaller(getenv("FAIRTIER_ASSIST_URL"), tokenURL, clientID, clientSecret, logger)
	}
	return nil
}

// openAICompatCallerFromEnv builds the generic-endpoint rung; a half-set
// LLM_* trio disables drafting rather than falling through to the relay.
func openAICompatCallerFromEnv(getenv func(string) string, logger *slog.Logger) llm.StructuredCaller {
	if getenv("LLM_API_KEY") == "" || getenv("LLM_MODEL") == "" {
		logger.Warn("AI drafting disabled: LLM_BASE_URL is set but LLM_API_KEY or LLM_MODEL is missing")
		return nil
	}
	apiKey := getenv("LLM_API_KEY")
	if apiKey == "none" {
		apiKey = ""
	}
	logger.Info("AI drafting enabled", "provider", "openai_compat", "model", getenv("LLM_MODEL"))
	return llm.NewOpenAICompatCaller(getenv("LLM_BASE_URL"), apiKey, getenv("LLM_MODEL"), logger)
}

// buildFingerprinter mirrors the control-plane binary: keyed HMAC fingerprints
// when CREDENTIAL_ENCRYPTION_KEY decodes, plain SHA-256 otherwise.
func buildFingerprinter() workspace.CredentialFingerprinter {
	key, err := base64.StdEncoding.DecodeString(os.Getenv("CREDENTIAL_ENCRYPTION_KEY"))
	if err != nil || len(key) == 0 {
		return crypto.SHA256Fingerprinter{}
	}
	return crypto.NewHMACFingerprinter(key)
}

// buildReadFingerprints is the reads' secret fingerprints
// (workspace.SecretFingerprints): keyed with CREDENTIAL_ENCRYPTION_KEY, and
// none without it.
func buildReadFingerprints() *workspace.SecretFingerprints {
	fp := buildFingerprinter()
	_, keyless := fp.(crypto.SHA256Fingerprinter)
	return &workspace.SecretFingerprints{FP: fp, Keyed: !keyless}
}

// buildAuditor is the audit trail's writer. Secret fields are fingerprinted
// with CREDENTIAL_ENCRYPTION_KEY, as the mirror's credential files are;
// without the key a secret is recorded as sent, with no fingerprint.
func buildAuditor(logger *slog.Logger, repo *postgres.Repository, resolver workspace.Resolver, members workspace.MemberDirectory) *workspace.Auditor {
	fp := buildFingerprinter()
	_, keyless := fp.(crypto.SHA256Fingerprinter)
	return &workspace.Auditor{
		Log:         repo,
		Workspaces:  resolver,
		Fingerprint: fp,
		Keyed:       !keyless,
		Members:     members,
		Pushers:     repo,
		Logger:      logger,
	}
}

// auditRetention reads AUDIT_RETENTION_DAYS (change, credential and system
// events), AUDIT_ACCESS_RETENTION_DAYS (MCP tool calls) and AUDIT_MAX_ROWS.
func auditRetention(logger *slog.Logger) workspace.AuditRetention {
	d := workspace.DefaultAuditRetention
	return workspace.AuditRetention{
		Days:       loadIntEnv(logger, "AUDIT_RETENTION_DAYS", d.Days),
		AccessDays: loadIntEnv(logger, "AUDIT_ACCESS_RETENTION_DAYS", d.AccessDays),
		MaxRows:    int64(loadIntEnv(logger, "AUDIT_MAX_ROWS", int(d.MaxRows))),
	}
}

// loadFileDropMaxBytes reads FILEDROP_MAX_BYTES (default DefaultUploadMaxBytes).
func loadFileDropMaxBytes() int64 {
	maxBytes := int64(workspace.DefaultUploadMaxBytes)
	if v := os.Getenv("FILEDROP_MAX_BYTES"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			maxBytes = n
		}
	}
	return maxBytes
}

// loadDemoBucket says where the demo datasets are read from; a zero value
// disables the demo loader.
//
// DEMO_PUBLIC_BASE_URL is the one that matters here. The datasets are public
// domain, so serving them over an unauthenticated origin means this
// deployment can seed the demo with nothing handed to it — no token to
// deliver, none to rotate, and none to land in its credential mirror. The
// DEMO_R2_* fallback is for a deployment that keeps the bucket private.
func loadDemoBucket() workspace.DemoBucket {
	return workspace.DemoBucket{
		PublicBaseURL:   os.Getenv("DEMO_PUBLIC_BASE_URL"),
		AccessKeyID:     os.Getenv("DEMO_R2_ACCESS_KEY_ID"),
		SecretAccessKey: os.Getenv("DEMO_R2_SECRET_ACCESS_KEY"),
		Endpoint:        os.Getenv("DEMO_R2_ENDPOINT"),
		Bucket:          os.Getenv("DEMO_R2_BUCKET"),
		Region:          cmp.Or(os.Getenv("DEMO_R2_REGION"), "auto"),
	}
}

// loadDurationEnv parses a duration env var, falling back on absence or
// parse failure.
func loadDurationEnv(name string, fallback time.Duration) time.Duration {
	v := os.Getenv(name)
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		slog.Warn("invalid duration env, using fallback", "name", name, "value", v, "fallback", fallback)
		return fallback
	}
	return d
}

// splitCSV splits a comma-separated env value, trimming whitespace and
// dropping empty items; nil for an empty value.
func splitCSV(s string) []string {
	var out []string
	for item := range strings.SplitSeq(s, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

// corsAllowedOrigins returns the origins from CORS_ALLOWED_ORIGINS. There is
// deliberately no default: the vendor SaaS Console is the wrong origin for a
// self-hosted box, and every deployment knows where its own Console lives.
func corsAllowedOrigins() []string {
	return splitCSV(os.Getenv("CORS_ALLOWED_ORIGINS"))
}

// firstCORSOrigin returns the first configured CORS origin, or "" when unset.
func firstCORSOrigin() string {
	if origins := corsAllowedOrigins(); len(origins) > 0 {
		return origins[0]
	}
	return ""
}

// consoleUserAuth is the policy for Console sign-in tokens: this workspace's
// issuer, organization and Console app (plus AUTH_EXPECTED_AUDIENCES). It
// logs the policy, so which tokens a running pod accepts is answerable from
// its log rather than from its env.
func consoleUserAuth(logger *slog.Logger, jwks keyfunc.Keyfunc, ws *workspace.Workspace, clientID string) core.UserAuth {
	auth := core.UserAuth{
		JWKS:         jwks,
		Issuer:       ws.CasdoorIssuer,
		Audiences:    userAudiences(clientID, os.Getenv("AUTH_EXPECTED_AUDIENCES")),
		Organization: ws.CasdoorOrg,
	}
	if len(auth.Audiences) == 0 {
		logger.Error("neither WORKSPACE_CONSOLE_CLIENT_ID nor AUTH_EXPECTED_AUDIENCES is set; every Console sign-in token will be refused")
	}
	logger.Info("Console token policy", "issuer", auth.Issuer, "audiences", auth.Audiences, "organization", auth.Organization)
	return auth
}

// userAudiences is the set of OIDC client IDs a Console sign-in token may be
// issued to: always the Console's own app (the one the bootstrap document
// sends the browser to), plus any listed in AUTH_EXPECTED_AUDIENCES — for a
// deployment that signs people in through more than one app. The Console's
// app is not optional: the token it is handed is the one it sends.
func userAudiences(consoleClientID, extra string) []string {
	auds := splitCSV(extra)
	if consoleClientID != "" && !slices.Contains(auds, consoleClientID) {
		auds = append([]string{consoleClientID}, auds...)
	}
	return auds
}

// consoleClientID returns the box Casdoor app the Console signs in with.
//
// It is seeded by the box's console-seed job, so it is legitimately empty on a
// box deployed before that job existed — the bootstrap document then advertises
// no sign-in and the Console reports that, rather than starting a PKCE flow
// that cannot complete.
func consoleClientID(logger *slog.Logger) string {
	id := os.Getenv("WORKSPACE_CONSOLE_CLIENT_ID")
	if id == "" {
		logger.Warn("WORKSPACE_CONSOLE_CLIENT_ID not set; the Console cannot sign in to this workspace")
	}
	return id
}

// wrapPublicHandler wraps the public mux with OTel HTTP tracing and CORS for
// browser Connect clients (same shape as the control-plane binary). With no
// configured origins the CORS middleware is skipped entirely — rs/cors treats
// an empty AllowedOrigins list as allow-all, and failing browser calls loudly
// beats silently trusting every origin.
func wrapPublicHandler(mux *http.ServeMux, origins []string, logger *slog.Logger) http.Handler {
	skipProbes := otelhttp.WithFilter(func(r *http.Request) bool {
		return r.URL.Path != "/healthz" && r.URL.Path != "/readyz"
	})
	tracedMux := telemetry.InstrumentHandler(mux, "workspace-api", skipProbes)
	if len(origins) == 0 {
		logger.Warn("CORS_ALLOWED_ORIGINS not set; browser cross-origin calls (the Console) will be refused")
		return tracedMux
	}
	return rscors.New(rscors.Options{
		AllowedOrigins: origins,
		AllowedMethods: connectcors.AllowedMethods(),
		AllowedHeaders: append(connectcors.AllowedHeaders(), "Authorization"),
		ExposedHeaders: connectcors.ExposedHeaders(),
	}).Handler(tracedMux)
}

// serveAndShutdown starts both HTTP servers, blocks until the context is
// cancelled or a listener fails, then gracefully shuts both down.
func serveAndShutdown(ctx context.Context, cancel context.CancelFunc, logger *slog.Logger,
	httpServer, internalServer *http.Server, internalPort string,
) error {
	errCh := make(chan error, 2)

	go func() {
		logger.Info("server listening", "addr", ":8080")
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("public server failed: %w", err)
		}
	}()
	go func() {
		logger.Info("internal server listening", "addr", ":"+internalPort)
		if err := internalServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("internal server failed: %w", err)
		}
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutting down servers...")
	case err := <-errCh:
		logger.Error("server error, shutting down...", "err", err)
		cancel()
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), serverShutdownTimeout)
	defer shutdownCancel()

	var shutdownErr error
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		shutdownErr = fmt.Errorf("failed to shutdown public server: %w", err)
	}
	if err := internalServer.Shutdown(shutdownCtx); err != nil {
		shutdownErr = errors.Join(shutdownErr, fmt.Errorf("failed to shutdown internal server: %w", err))
	}
	if shutdownErr != nil {
		return shutdownErr
	}
	logger.Info("servers stopped gracefully")
	return nil
}

// startTransformationSchemas wires what dbt may write in the catalog: the
// transformations' schemas, kept in step at startup, every
// TRANSFORMATION_SCHEMAS_INTERVAL (1h), after each save and after a repo edit
// is adopted (workspace/transformation_schemas.go, docs/transformation-schemas.md).
func startTransformationSchemas(ctx context.Context, logger *slog.Logger, ws *workspace.Workspace, resolver workspace.Resolver, repo *postgres.Repository, mirror *workspace.TransformationMirror) *workspace.TransformationSchemas {
	schemas := &workspace.TransformationSchemas{
		Workspaces:      resolver,
		Catalog:         &lakekeeper.Client{},
		Tokens:          &casdoor.TokenProvider{Endpoint: ws.CasdoorIssuer},
		Transformations: repo,
		Pipelines:       repo,
		Reserved:        repo,
		Mirror:          mirror,
		Logger:          logger,
	}
	mirror.Schemas = schemas
	mirror.OnSchemasChanged = func(ctx context.Context, slug string) {
		if _, err := schemas.Reconcile(ctx, slug); err != nil {
			logger.WarnContext(ctx, "transformation schemas: reconcile after a repo edit", "customer", slug, "err", err)
		}
	}
	// Run is started once the audit trail is wired, in main.
	return schemas
}
