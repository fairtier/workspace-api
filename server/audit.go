package server

import (
	"context"
	"errors"
	"net/http"
	"net/netip"
	"regexp"
	"strings"
	"unicode"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/fairtier/workspace-api/core"
	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// The audit interceptor writes one audit event (workspace.Auditor) for every
// change made through the public ConnectRPC services, refused calls
// included, once the caller is authenticated: it runs after the auth
// interceptor. Reads are not recorded here (an agent's tool calls are, by
// the MCP layer). Two phases, fail-closed: the row is begun before the
// handler runs, and a failure to write it refuses the call (UNAVAILABLE)
// without calling the handler; the row is completed after.
//
// What a row says about a request is read from it by protobuf reflection
// over a fixed set of field names — the resource's uid and slug, the
// expected version — and from the response's resource (its uid, slug and
// version). A request field is otherwise only named ("fields sent"), and a
// field marked [debug_redact = true] is fingerprinted, never stored. No
// message is ever serialised, and no error's text is stored: only its code,
// the field a validation error names and, for a stale write, the current
// version.
//
// auditRPCs classifies every RPC; TestAuditRPCs_EveryRPCClassified fails on
// one that is not, and auditHTTPRoutes does the same for every plain-HTTP
// route of the public mux.

// AuditRecorder is the audit trail's wiring on the public API.
type AuditRecorder struct {
	Auditor *workspace.Auditor
	// Names resolves a resource's slug from its uid before a call that names
	// only the uid (a delete), so the row keeps the name the resource had.
	Names AuditResourceNames
	// ConsoleClientID tells the Console's sign-ins from other clients' (the
	// token's azp).
	ConsoleClientID string
	// ClientIPHeader names the header the trusted reverse proxy puts the
	// client's address in (X-Forwarded-For: its last entry). Empty: no
	// address is recorded, since any other header is the client's claim.
	ClientIPHeader string
	// IsReadOnlySQL reports whether a Console statement only reads, which is
	// then not recorded. Nil records every statement.
	IsReadOnlySQL func(sql string) bool
}

// AuditResourceNames resolves a resource's slug from its uid.
// postgres.Repository implements it.
type AuditResourceNames interface {
	AuditResourceName(ctx context.Context, customerSlug, kind, uid string) (string, error)
}

// auditClass is how a procedure is recorded.
type auditClass int

const (
	// auditNone: not recorded (reads, personal state, worker RPCs).
	auditNone auditClass = iota
	auditChange
	auditCredential
	// auditStatement: ExecuteQuery, recorded as a change unless the
	// statement only reads.
	auditStatement
)

// auditSpec says how one procedure is recorded.
type auditSpec struct {
	class  auditClass
	action string
	kind   string
	// uidField names the request's uid field when it is not "id".
	uidField string
	// pathResource: the resource is the request's repo and path (a file).
	pathResource bool
	// childAction names the events of commits to other files (default
	// converge.heal).
	childAction string
}

func change(action, kind string) auditSpec {
	return auditSpec{class: auditChange, action: action, kind: kind}
}

func credential(action, kind string) auditSpec {
	return auditSpec{class: auditCredential, action: action, kind: kind}
}

func (s auditSpec) uid(field string) auditSpec { s.uidField = field; return s }

var none = auditSpec{}

// auditRPCs classifies every RPC of the workspace plane.
var auditRPCs = map[string]auditSpec{
	// Tokens: who and what may reach the workspace.
	"/access_token.v1.AccessTokenService/CreateAccessToken":          credential("access_token.create", "access_token"),
	"/access_token.v1.AccessTokenService/CreateWorkspaceAccessToken": credential("access_token.create_workspace", "access_token"),
	"/access_token.v1.AccessTokenService/RevokeAccessToken":          credential("access_token.revoke", "access_token"),
	"/access_token.v1.AccessTokenService/RevokeWorkspaceAccessToken": credential("access_token.revoke_workspace", "access_token"),
	"/access_token.v1.AccessTokenService/ListAccessTokens":           none,
	"/access_token.v1.AccessTokenService/ListWorkspaceAccessTokens":  none,
	// The failure webhook: where failed runs are sent, outside the workspace.
	"/alertwebhook.v1.AlertWebhookService/SetAlertWebhook":    credential("alert_webhook.set", "alert_webhook"),
	"/alertwebhook.v1.AlertWebhookService/DeleteAlertWebhook": credential("alert_webhook.delete", "alert_webhook"),
	"/alertwebhook.v1.AlertWebhookService/TestAlertWebhook":   credential("alert_webhook.test", "alert_webhook"),
	"/alertwebhook.v1.AlertWebhookService/GetAlertWebhook":    none,
	// Drafts change nothing.
	"/assist.v1.AssistService/DraftRillDashboard":             none,
	"/assist.v1.AssistService/DraftSql":                       none,
	"/assist.v1.AssistService/DraftTransformation":            none,
	"/assist.v1.AssistService/ExplainError":                   none,
	"/pipeline_assist.v1.PipelineAssistService/DraftPipeline": none,
	// Served on the internal mux only, which has no audit interceptor.
	"/boxcredential.v1.BoxCredentialService/DepositFederationClient": none,
	"/boxcredential.v1.BoxCredentialService/FetchBoxSecrets":         none,
	// Repository files and the push mirror.
	"/boxrepo.v1.BoxRepoService/PutFile":          {class: auditChange, action: "repo_file.put", kind: "repo_file", pathResource: true},
	"/boxrepo.v1.BoxRepoService/SetPushMirror":    credential("push_mirror.set", "push_mirror"),
	"/boxrepo.v1.BoxRepoService/DeletePushMirror": credential("push_mirror.delete", "push_mirror"),
	"/boxrepo.v1.BoxRepoService/SyncPushMirror":   credential("push_mirror.sync", "push_mirror"),
	"/boxrepo.v1.BoxRepoService/GetFile":          none,
	"/boxrepo.v1.BoxRepoService/GetFileAtRef":     none,
	"/boxrepo.v1.BoxRepoService/GetPushMirror":    none,
	"/boxrepo.v1.BoxRepoService/ListFileHistory":  none,
	"/boxrepo.v1.BoxRepoService/ListFiles":        none,
	// Connections.
	"/connection.v1.ConnectionService/CreateConnection": change("connection.create", "connection"),
	"/connection.v1.ConnectionService/UpdateConnection": change("connection.update", "connection"),
	"/connection.v1.ConnectionService/DeleteConnection": change("connection.delete", "connection"),
	"/connection.v1.ConnectionService/GetConnection":    none,
	"/connection.v1.ConnectionService/ListConnections":  none,
	"/dashboard.v1.DashboardService/GetChangeStatus":    none,
	// The demo project seeds and prunes pipelines, a transformation and files.
	"/demo.v1.DemoService/LoadDemoProject":   {class: auditChange, action: "demo.load", kind: "demo", childAction: "demo.seed_file"},
	"/demo.v1.DemoService/RemoveDemoProject": {class: auditChange, action: "demo.remove", kind: "demo", childAction: "demo.prune_file"},
	"/demo.v1.DemoService/GetDemoStatus":     none,
	// Catalog users hand out client secrets.
	"/lakekeeper_user.v1.LakekeeperUserService/AddUser":          credential("lakekeeper_user.add", "lakekeeper_user"),
	"/lakekeeper_user.v1.LakekeeperUserService/RemoveUser":       credential("lakekeeper_user.remove", "lakekeeper_user").uid("user_id"),
	"/lakekeeper_user.v1.LakekeeperUserService/UpdateUser":       credential("lakekeeper_user.update", "lakekeeper_user").uid("user_id"),
	"/lakekeeper_user.v1.LakekeeperUserService/RotateUserSecret": credential("lakekeeper_user.rotate_secret", "lakekeeper_user").uid("user_id"),
	"/lakekeeper_user.v1.LakekeeperUserService/ListUsers":        none,
	"/lakekeeper_user.v1.LakekeeperUserService/GetUser":          none,
	// The machine's status: read only.
	"/machine.v1.MachineService/GetMachineStatus": none,
	// The maintenance job's run report: served on the internal mux only, and
	// the report itself is the record.
	"/machine.v1.MaintenanceReportService/ReportMaintenanceRun": none,
	// Who the caller is: read only.
	"/member.v1.MemberService/WhoAmI": none,
	// A person's own read marks.
	"/notification.v1.NotificationService/GetUnreadCount":      none,
	"/notification.v1.NotificationService/ListNotifications":   none,
	"/notification.v1.NotificationService/MarkAllRead":         none,
	"/notification.v1.NotificationService/MarkRead":            none,
	"/notification.v1.NotificationService/StreamNotifications": none,
	// The OAuth application every Google pipeline signs in through.
	"/oauthclient.v1.OAuthClientService/SetOAuthClient":    credential("oauth_client.set", "oauth_client"),
	"/oauthclient.v1.OAuthClientService/DeleteOAuthClient": credential("oauth_client.delete", "oauth_client"),
	"/oauthclient.v1.OAuthClientService/GetOAuthClient":    none,
	// Pipelines.
	"/pipeline.v1.PipelineService/CreatePipeline":         change("pipeline.create", "pipeline"),
	"/pipeline.v1.PipelineService/UpdatePipeline":         change("pipeline.update", "pipeline"),
	"/pipeline.v1.PipelineService/SetPipelineEnabled":     change("pipeline.set_enabled", "pipeline"),
	"/pipeline.v1.PipelineService/DeletePipeline":         change("pipeline.delete", "pipeline"),
	"/pipeline.v1.PipelineService/PurgePipeline":          change("pipeline.purge", "pipeline"),
	"/pipeline.v1.PipelineService/TriggerPipeline":        change("pipeline.trigger", "pipeline"),
	"/pipeline.v1.PipelineService/RestorePipelineVersion": change("pipeline.restore_version", "pipeline").uid("pipeline_id"),
	"/pipeline.v1.PipelineService/DeleteUploadedFile":     change("pipeline.delete_file", "pipeline").uid("pipeline_id"),
	// A probe of a source: it configures nothing.
	"/pipeline.v1.PipelineService/TestSourceConnection":   none,
	"/pipeline.v1.PipelineService/GetPipeline":            none,
	"/pipeline.v1.PipelineService/GetPipelineRun":         none,
	"/pipeline.v1.PipelineService/GetSourceTest":          none,
	"/pipeline.v1.PipelineService/ListPipelineDependants": none,
	"/pipeline.v1.PipelineService/ListPipelines":          none,
	"/pipeline.v1.PipelineService/ListPipelineVersions":   none,
	"/pipeline.v1.PipelineService/ListUploadedFiles":      none,
	// The worker's: refused on the public mux, served on the internal one
	// (run history is their record).
	"/pipeline.v1.PipelineService/GetPendingSourceTests":                none,
	"/pipeline.v1.PipelineService/GetPipelineConfigs":                   none,
	"/pipeline.v1.PipelineService/ReportPipelineRun":                    none,
	"/pipeline.v1.PipelineService/ReportSourceTest":                     none,
	"/transformation.v1.TransformationService/GetTransformationConfigs": none,
	"/transformation.v1.TransformationService/ReportTransformationRun":  none,
	"/workflow.v1.WorkflowService/GetWorkflowConfigs":                   none,
	"/workflow.v1.WorkflowService/ReportWorkflowRun":                    none,
	// The Console's SQL editor: a statement that writes is a change.
	"/query.v1.QueryService/ExecuteQuery":  {class: auditStatement, action: "query.execute", kind: "query"},
	"/query.v1.QueryService/DescribeTable": none,
	"/query.v1.QueryService/ListTables":    none,
	// Snapshots.
	"/snapshot.v1.SnapshotService/TriggerSnapshot": change("snapshot.trigger", "snapshot"),
	"/snapshot.v1.SnapshotService/ListSnapshots":   none,
	// Transformations.
	"/transformation.v1.TransformationService/CreateTransformation":         change("transformation.create", "transformation"),
	"/transformation.v1.TransformationService/UpdateTransformation":         change("transformation.update", "transformation"),
	"/transformation.v1.TransformationService/SetTransformationEnabled":     change("transformation.set_enabled", "transformation"),
	"/transformation.v1.TransformationService/DeleteTransformation":         change("transformation.delete", "transformation"),
	"/transformation.v1.TransformationService/TriggerTransformation":        change("transformation.trigger", "transformation"),
	"/transformation.v1.TransformationService/GetTransformation":            none,
	"/transformation.v1.TransformationService/GetTransformationRun":         none,
	"/transformation.v1.TransformationService/ListTransformationDependants": none,
	"/transformation.v1.TransformationService/ListTransformations":          none,
	// Warehouses.
	"/warehouse.v1.WarehouseService/CreateWarehouse": change("warehouse.create", "warehouse"),
	"/warehouse.v1.WarehouseService/UpdateWarehouse": change("warehouse.update", "warehouse"),
	"/warehouse.v1.WarehouseService/DeleteWarehouse": change("warehouse.delete", "warehouse"),
	"/warehouse.v1.WarehouseService/GetWarehouse":    none,
	"/warehouse.v1.WarehouseService/ListWarehouses":  none,
	// Workflows.
	"/workflow.v1.WorkflowService/CreateWorkflow":     change("workflow.create", "workflow"),
	"/workflow.v1.WorkflowService/UpdateWorkflow":     change("workflow.update", "workflow"),
	"/workflow.v1.WorkflowService/SetWorkflowEnabled": change("workflow.set_enabled", "workflow"),
	"/workflow.v1.WorkflowService/DeleteWorkflow":     change("workflow.delete", "workflow"),
	"/workflow.v1.WorkflowService/TriggerWorkflow":    change("workflow.trigger", "workflow"),
	"/workflow.v1.WorkflowService/CancelWorkflowRun":  change("workflow.cancel_run", "workflow").uid("workflow_id"),
	"/workflow.v1.WorkflowService/GetWorkflow":        none,
	"/workflow.v1.WorkflowService/ListWorkflowRuns":   none,
	"/workflow.v1.WorkflowService/ListWorkflows":      none,
	// Reading the trail is not recorded in it.
	"/audit.v1.AuditService/ListAuditEvents": none,
	"/audit.v1.AuditService/GetAuditEvent":   none,
	// Unauthenticated.
	"/workspace_health.v1.HealthService/Check": none,
}

// auditHTTPRoutes classifies every plain-HTTP route of the public mux, by its
// pattern. Changes are recorded by their handlers (FileDropUploadHandler,
// GoogleOAuthCallbackHandler), because only they know the caller.
var auditHTTPRoutes = map[string]auditSpec{
	"POST /filedrop/{pipelineID}/{filename}": change("pipeline.upload_file", "pipeline").uid("pipelineID"),
	"GET /oauth/google/callback":             credential("google_grant.create", "google_grant"),
	// Builds a consent URL; changes nothing.
	"GET /oauth/google/start": none,
	"/healthz":                none,
	"/readyz":                 none,
	// Discovery documents.
	"GET /.well-known/fairtier-workspace": none,
	// The definition files' JSON Schemas, the same for every workspace.
	definitionSchemaRoute: none,
	// The box's Gitea reporting a push (workspace/git_push.go): it changes
	// nothing of the workspace, and what it stores, git_pushes, is itself
	// the trail's record of who pushed. The webhooks it is signed by are
	// made by the workspace, which records that (push_webhook.create).
	gitPushWebhookRoute: none,
}

// auditSpecFor is the classification of a procedure; an unknown one is
// recorded as a change, so a classification slip errs towards the record.
func auditSpecFor(procedure string) auditSpec {
	if s, ok := auditRPCs[procedure]; ok {
		return s
	}
	return auditSpec{class: auditChange, action: "unclassified"}
}

// NewAuditInterceptor records the public ConnectRPC services' changes. A nil
// recorder (or one without an Auditor) is a passthrough.
func NewAuditInterceptor(rec *AuditRecorder) connect.Interceptor {
	return auditInterceptor{rec: rec}
}

type auditInterceptor struct{ rec *AuditRecorder }

func (i auditInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	if i.rec == nil || i.rec.Auditor == nil {
		return next
	}
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		if req.Spec().IsClient {
			return next(ctx, req)
		}
		spec := auditSpecFor(req.Spec().Procedure)
		msg, _ := req.Any().(proto.Message)
		if !i.rec.records(spec, msg) {
			return next(ctx, req)
		}
		ctx, scope, err := i.rec.begin(ctx, spec, req.Spec().Procedure, req.Header(), req.Peer().Addr, msg)
		if err != nil {
			return nil, connect.NewError(connect.CodeUnavailable, workspace.ErrAuditUnavailable)
		}
		res, err := next(ctx, req)
		var out proto.Message
		if res != nil {
			out, _ = res.Any().(proto.Message)
		}
		i.rec.finish(ctx, scope, spec, out, err)
		return res, err
	}
}

// WrapStreamingClient is a passthrough: this server never calls a stream.
func (i auditInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return next
}

// WrapStreamingHandler is a passthrough: the only stream is a read
// (TestAuditRPCs_StreamsAreNotChanges).
func (i auditInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return next
}

// records reports whether a call is recorded at all.
func (r *AuditRecorder) records(spec auditSpec, msg proto.Message) bool {
	switch spec.class {
	case auditChange, auditCredential:
		return true
	case auditStatement:
		if r.IsReadOnlySQL == nil || msg == nil {
			return true
		}
		return !r.IsReadOnlySQL(stringField(msg.ProtoReflect(), "sql"))
	}
	return false
}

func (s auditSpec) category() workspace.AuditCategory {
	if s.class == auditCredential {
		return workspace.AuditCredential
	}
	return workspace.AuditChange
}

// begin writes the pending row for a call and returns the context the
// handler runs under.
func (r *AuditRecorder) begin(ctx context.Context, spec auditSpec, procedure string, h http.Header, peer string, msg proto.Message) (context.Context, *workspace.AuditScope, error) {
	actor := r.actor(ctx, h, peer)
	ev := &workspace.AuditEvent{
		CustomerSlug: r.Auditor.CustomerSlugFor(ctx, string(core.UserIDFromContext(ctx))),
		Category:     spec.category(),
		Action:       spec.action,
		Procedure:    procedure,
		Actor:        actor,
		ResourceKind: spec.kind,
	}
	if t := AccessTokenFromContext(ctx); t != nil && t.WorkspaceOwned() {
		ev.Detail.MintedBy = string(t.UserSub)
	}
	if msg != nil {
		r.fromRequest(ctx, ev, spec, msg.ProtoReflect())
	}
	ctx, scope, err := r.Auditor.Begin(ctx, ev)
	if err != nil {
		return ctx, nil, err
	}
	if spec.childAction != "" {
		scope.SetChildAction(spec.childAction)
	}
	return ctx, scope, nil
}

// finish completes the row from the response and the error.
func (r *AuditRecorder) finish(ctx context.Context, scope *workspace.AuditScope, spec auditSpec, out proto.Message, err error) {
	outcome, code := auditOutcome(err)
	scope.Finish(ctx, outcome, code, func(c *workspace.AuditCompletion) {
		if out != nil {
			fromResponse(c, spec, out.ProtoReflect())
		}
		fromError(c, err)
	})
}

// actor is who made the call, as the auth interceptor left it in ctx.
func (r *AuditRecorder) actor(ctx context.Context, h http.Header, peer string) workspace.AuditActor {
	a := workspace.AuditActor{
		UserAgent:     h.Get("User-Agent"),
		CorrelationID: h.Get("X-FairTier-Change-Id"),
		ClientIP:      r.clientIP(h, peer),
	}
	if t := AccessTokenFromContext(ctx); t != nil {
		a.CredentialKind, a.CredentialID = workspace.AuditCredAccessToken, t.ID
		a.CredentialLabel = AccessTokenLabel(t)
		a.Client = workspace.AuditClientAPI
		if t.WorkspaceOwned() {
			a.Kind, a.ID, a.Label = workspace.AuditActorToken, string(t.Principal()), t.Name
		} else {
			a.Kind, a.ID = workspace.AuditActorPerson, string(t.UserSub)
			a.Label = r.Auditor.PersonLabel(ctx, string(t.UserSub))
		}
		return a
	}
	p, _ := core.TokenProfileFromContext(ctx)
	a.Kind, a.ID = workspace.AuditActorPerson, string(core.UserIDFromContext(ctx))
	a.Label = ProfileLabel(p)
	a.CredentialKind = workspace.AuditCredSignIn
	a.Client = workspace.AuditClientAPI
	if r.ConsoleClientID != "" && p.AuthorizedParty == r.ConsoleClientID {
		a.Client = workspace.AuditClientConsole
	}
	return a
}

// AccessTokenLabel names a token in the trail and in a commit's trailer:
// its displayed prefix and its name, never its secret.
func AccessTokenLabel(t *workspace.AccessToken) string {
	return "access token " + t.Prefix + "… (" + t.Name + ")"
}

// ProfileLabel is how a sign-in's person is shown: display name, else email,
// else user name.
func ProfileLabel(p core.TokenProfile) string {
	switch {
	case p.DisplayName != "":
		return p.DisplayName
	case p.Email != "":
		return p.Email
	}
	return p.Name
}

// ClientIP is the caller's address as the trusted proxy reported it in h, or
// the zero address: anything that does not parse is not stored.
func (r *AuditRecorder) ClientIP(h http.Header) netip.Addr { return r.clientIP(h, "") }

// clientIP is the caller's address as the trusted proxy reported it, or the
// zero address: anything that does not parse is not stored.
func (r *AuditRecorder) clientIP(h http.Header, _ string) netip.Addr {
	if r == nil || r.ClientIPHeader == "" {
		return netip.Addr{}
	}
	v := h.Values(r.ClientIPHeader)
	if len(v) == 0 {
		return netip.Addr{}
	}
	last := v[len(v)-1]
	if i := strings.LastIndexByte(last, ','); i >= 0 {
		last = last[i+1:]
	}
	addr, err := netip.ParseAddr(strings.TrimSpace(last))
	if err != nil {
		return netip.Addr{}
	}
	return addr.Unmap()
}

// Identity fields the extractor may copy out of a request. Everything else is
// only named.
const (
	fieldID              = "id"
	fieldSlug            = "slug"
	fieldExpectedVersion = "expected_version"
	fieldVersion         = "version"
)

// fromRequest fills the row's resource, expected version, fields sent and
// secret fingerprints from the request.
func (r *AuditRecorder) fromRequest(ctx context.Context, ev *workspace.AuditEvent, spec auditSpec, m protoreflect.Message) {
	ev.Detail.Fields = sentFields(m)
	ev.Detail.Secrets = r.secretFields(m, "")
	ev.VersionBefore = stringField(m, fieldExpectedVersion)
	switch {
	case spec.class == auditStatement:
		sql := stringField(m, "sql")
		ev.Detail.SQL = &workspace.AuditSQL{Kind: statementKind(sql), Bytes: len(sql)}
	case spec.pathResource:
		ev.ResourceKind, ev.ResourceName = workspace.AuditResourceForPath(stringField(m, "repo"), stringField(m, "path"))
		ev.Detail.Files = []workspace.AuditFile{{Repo: stringField(m, "repo"), Path: stringField(m, "path"), BlobBefore: stringField(m, "sha")}}
	default:
		r.requestResource(ctx, ev, spec, m)
	}
}

// requestResource names the resource a request is about: its uid and slug
// as sent, the slug read from the database when only the uid was (a delete:
// afterwards there is nothing to ask).
func (r *AuditRecorder) requestResource(ctx context.Context, ev *workspace.AuditEvent, spec auditSpec, m protoreflect.Message) {
	uidField := cmpOr(spec.uidField, fieldID)
	ev.ResourceUID = stringField(m, protoreflect.Name(uidField))
	ev.ResourceName = stringField(m, fieldSlug)
	switch ev.ResourceKind {
	case "push_mirror", "oauth_client":
		// One per repository or provider: that is their name.
		ev.ResourceName = cmpOr(stringField(m, "repo"), stringField(m, "provider"))
	case "access_token", "lakekeeper_user":
		ev.ResourceName = ev.ResourceUID
	}
	if ev.ResourceName != "" || ev.ResourceUID == "" || r.Names == nil {
		return
	}
	if name, err := r.Names.AuditResourceName(ctx, ev.CustomerSlug, ev.ResourceKind, ev.ResourceUID); err == nil {
		ev.ResourceName = name
	}
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// fromResponse fills what only the answer knows: a created resource's uid
// and slug, the version after, a run's id, a minted token's scopes.
func fromResponse(c *workspace.AuditCompletion, spec auditSpec, m protoreflect.Message) {
	if v := stringField(m, fieldVersion); v != "" {
		c.VersionAfter = v
	}
	fields := m.Descriptor().Fields()
	for i := range fields.Len() {
		f := fields.Get(i)
		if f.Kind() == protoreflect.MessageKind && !f.IsList() && !f.IsMap() && m.Has(f) {
			fromResponseField(c, spec, f.Name(), m.Get(f).Message())
		}
	}
}

// fromResponseField reads one message field of a response.
func fromResponseField(c *workspace.AuditCompletion, spec auditSpec, name protoreflect.Name, sub protoreflect.Message) {
	switch name {
	case "run":
		c.Detail.RunID = stringField(sub, fieldID)
		return
	case "token":
		c.Detail.Scopes = stringList(sub, "scopes")
		c.Detail.ExpiresAt = stringField(sub, "expires_at")
		fallthrough
	case "user":
		c.ResourceUID = cmpOr(c.ResourceUID, stringField(sub, fieldID))
		c.ResourceName = cmpOr(c.ResourceName, c.ResourceUID)
		if v := stringField(sub, fieldVersion); v != "" {
			c.VersionAfter = v
		}
		return
	case "mirror":
		// One per repository, named by the request; only the version is new.
		if v := stringField(sub, fieldVersion); v != "" {
			c.VersionAfter = v
		}
		return
	}
	if spec.pathResource || !hasField(sub, fieldID) {
		return
	}
	// The resource the call answers with.
	c.ResourceUID = cmpOr(c.ResourceUID, stringField(sub, fieldID))
	c.ResourceName = cmpOr(c.ResourceName, stringField(sub, fieldSlug))
	if v := stringField(sub, fieldVersion); v != "" {
		c.VersionAfter = v
	}
}

// fieldPathRE is what a refused field's name may look like to be recorded.
var fieldPathRE = regexp.MustCompile(`^[A-Za-z0-9_.\[\]-]{1,100}$`)

// fromError records a refusal's field and a stale write's current version,
// read from the error's typed details; never its text.
func fromError(c *workspace.AuditCompletion, err error) {
	var cerr *connect.Error
	if !errors.As(err, &cerr) {
		return
	}
	for _, d := range cerr.Details() {
		v, derr := d.Value()
		if derr != nil {
			continue
		}
		switch x := v.(type) {
		case *pipelinev1.VersionConflict:
			c.VersionAfter = x.GetCurrentVersion()
		case *pipelinev1.ValidationErrors:
			for _, fv := range x.GetViolations() {
				if fieldPathRE.MatchString(fv.GetField()) {
					c.Detail.ErrorField = fv.GetField()
					break
				}
			}
		}
	}
}

// auditOutcome maps an error to the row's outcome and code.
func auditOutcome(err error) (workspace.AuditOutcome, string) {
	if err == nil {
		return workspace.AuditOK, ""
	}
	code := connect.CodeOf(err)
	switch code {
	case connect.CodePermissionDenied, connect.CodeUnauthenticated:
		return workspace.AuditDenied, code.String()
	case connect.CodeAborted:
		return workspace.AuditConflict, code.String()
	case connect.CodeInvalidArgument, connect.CodeAlreadyExists, connect.CodeNotFound,
		connect.CodeFailedPrecondition, connect.CodeOutOfRange:
		return workspace.AuditInvalid, code.String()
	}
	return workspace.AuditFailed, code.String()
}

// sentFields names the top-level fields the request set.
func sentFields(m protoreflect.Message) []string {
	var out []string
	m.Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		out = append(out, string(fd.Name()))
		return true
	})
	return out
}

// isRedacted reports whether a field is marked [debug_redact = true].
func isRedacted(fd protoreflect.FieldDescriptor) bool {
	o, ok := fd.Options().(*descriptorpb.FieldOptions)
	return ok && o.GetDebugRedact()
}

// secretFields fingerprints every secret field the request set, at any depth.
func (r *AuditRecorder) secretFields(m protoreflect.Message, prefix string) []workspace.AuditSecret {
	var out []workspace.AuditSecret
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		out = append(out, r.secretField(fd, v, prefix+string(fd.Name()))...)
		return true
	})
	return out
}

// secretField is one set field's secrets: itself when it is one, or the
// secrets of the message(s) it holds.
func (r *AuditRecorder) secretField(fd protoreflect.FieldDescriptor, v protoreflect.Value, name string) []workspace.AuditSecret {
	if isRedacted(fd) {
		return []workspace.AuditSecret{r.redacted(fd, v, name)}
	}
	if fd.Kind() != protoreflect.MessageKind || fd.IsMap() {
		return nil
	}
	if !fd.IsList() {
		return r.secretFields(v.Message(), name+".")
	}
	var out []workspace.AuditSecret
	l := v.List()
	for i := range l.Len() {
		out = append(out, r.secretFields(l.Get(i).Message(), name+".")...)
	}
	return out
}

// redacted is a secret field that was sent: a single string or bytes value
// fingerprinted, a list, map or message only named.
func (r *AuditRecorder) redacted(fd protoreflect.FieldDescriptor, v protoreflect.Value, name string) workspace.AuditSecret {
	sec := workspace.AuditSecret{Field: name}
	if fd.IsList() || fd.IsMap() {
		return sec
	}
	switch fd.Kind() {
	case protoreflect.StringKind:
		sec.Fingerprint = r.Auditor.SecretFingerprint(name, []byte(v.String()))
	case protoreflect.BytesKind:
		sec.Fingerprint = r.Auditor.SecretFingerprint(name, v.Bytes())
	}
	return sec
}

func hasField(m protoreflect.Message, name protoreflect.Name) bool {
	return m.Descriptor().Fields().ByName(name) != nil
}

// stringField is a singular string field's value, "" when absent.
func stringField(m protoreflect.Message, name protoreflect.Name) string {
	fd := m.Descriptor().Fields().ByName(name)
	if fd == nil || fd.Kind() != protoreflect.StringKind || fd.IsList() || fd.IsMap() {
		return ""
	}
	return m.Get(fd).String()
}

// stringList is a repeated string field's values.
func stringList(m protoreflect.Message, name protoreflect.Name) []string {
	fd := m.Descriptor().Fields().ByName(name)
	if fd == nil || fd.Kind() != protoreflect.StringKind || !fd.IsList() {
		return nil
	}
	l := m.Get(fd).List()
	out := make([]string, 0, l.Len())
	for i := range l.Len() {
		out = append(out, l.Get(i).String())
	}
	return out
}

// statementKinds are the first keywords a statement's kind may be recorded
// as; any other is "other". A closed set, so the column can never carry a
// word of the statement that is not SQL.
var statementKinds = map[string]bool{
	"ALTER": true, "ATTACH": true, "CALL": true, "CHECKPOINT": true, "COMMENT": true, "COPY": true,
	"CREATE": true, "DELETE": true, "DESCRIBE": true, "DETACH": true, "DROP": true, "EXECUTE": true,
	"EXPLAIN": true, "EXPORT": true, "FROM": true, "GRANT": true, "IMPORT": true, "INSERT": true,
	"INSTALL": true, "LOAD": true, "MERGE": true, "PIVOT": true, "PRAGMA": true, "PREPARE": true,
	"RESET": true, "REVOKE": true, "SELECT": true, "SET": true, "SHOW": true, "SUMMARIZE": true,
	"TRUNCATE": true, "UNPIVOT": true, "UPDATE": true, "USE": true, "VACUUM": true, "VALUES": true,
	"WITH": true, "BEGIN": true, "COMMIT": true, "ROLLBACK": true, "ABORT": true,
}

// statementKind is a SQL statement's first keyword (CREATE, INSERT, ...) from
// a closed set, "other" for any other word: never more of it.
func statementKind(sql string) string {
	s := strings.TrimLeftFunc(sql, func(r rune) bool { return unicode.IsSpace(r) || r == '(' })
	end := strings.IndexFunc(s, func(r rune) bool { return (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') })
	if end < 0 {
		end = len(s)
	}
	if kw := strings.ToUpper(s[:end]); statementKinds[kw] {
		return kw
	}
	return "other"
}

// AuditClassOf says how the audit trail treats a ConnectRPC procedure
// ("/pkg.Service/Method") or a plain-HTTP route pattern as registered:
// "change", "credential", "statement" (ExecuteQuery: recorded unless
// read-only) or "none", and false for one it does not know, which the
// interceptor would record as an unclassified change.
func AuditClassOf(procedureOrRoute string) (string, bool) {
	spec, ok := auditRPCs[procedureOrRoute]
	if !ok {
		spec, ok = auditHTTPRoutes[procedureOrRoute]
	}
	if !ok {
		return "", false
	}
	switch spec.class {
	case auditChange:
		return "change", true
	case auditCredential:
		return "credential", true
	case auditStatement:
		return "statement", true
	}
	return "none", true
}
