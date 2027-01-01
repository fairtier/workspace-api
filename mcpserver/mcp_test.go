package mcpserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/golang-jwt/jwt/v5"
	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/fairtier/workspace-api/core"
	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	workflowv1 "github.com/fairtier/workspace-api/proto/workflow/v1"
	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/workspace"
)

const (
	testIssuer  = "https://auth.example.test"
	testConsole = "https://console.example.test"
	testOrg     = "customer-acme"
	testClient  = "https://claude.ai/oauth/mcp-oauth-client-metadata"
)

type testEnv struct {
	srv        *httptest.Server
	fake       *fakeWorkspace
	pats       *workspace.AccessTokenService
	members    *workspace.StaticMemberDirectory
	introspect *fakeIntrospector
	// audit is the trail every tool call is recorded in.
	audit *workspace.MemoryAuditLog
	// sign signs arbitrary claims with the key the server trusts.
	sign func(jwt.MapClaims) string
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	return newTestEnvWith(t, nil)
}

// newTestEnvWith is newTestEnv with some backends replaced by override.
func newTestEnvWith(t *testing.T, override func(*Backends)) *testEnv {
	t.Helper()
	jwks, sign := testJWKS(t)
	members := &workspace.StaticMemberDirectory{Members: []workspace.Member{{Subject: "customer-acme/alice", Name: "alice"}}}
	pats := &workspace.AccessTokenService{
		Workspaces: &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme", CasdoorOrg: testOrg}},
		Tokens:     &workspace.MemoryAccessTokenStore{},
		Members:    members,
	}
	fake := &fakeWorkspace{}
	introspect := &fakeIntrospector{}
	mux := http.NewServeMux()
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	backends := fake.backends()
	audit := &workspace.MemoryAuditLog{}
	backends.Audit = &server.AuditRecorder{Auditor: &workspace.Auditor{Log: audit, Workspaces: pats.Workspaces, Members: members}}
	if override != nil {
		override(&backends)
	}
	Register(mux, backends, Options{
		ResourceURL:          srv.URL + Path,
		AuthorizationServers: []string{testIssuer},
		AllowedOrigins:       []string{testConsole},
		Verifier: NewTokenVerifier(pats, &OAuth{
			Tokens:       core.ResourceTokenAuth{JWKS: jwks, Issuer: testIssuer, Resource: srv.URL + Path, Organization: testOrg, AllowedClients: []string{testClient}},
			Introspector: introspect,
		}),
		Version: "test",
	})
	return &testEnv{srv: srv, fake: fake, pats: pats, members: members, introspect: introspect, sign: sign, audit: audit}
}

// oauthClaims are what the workspace's Casdoor puts in an access token
// requested with resource=<this /mcp URL>.
func (e *testEnv) oauthClaims(sub, scope string) jwt.MapClaims {
	return jwt.MapClaims{
		"iss": testIssuer, "aud": []string{e.srv.URL + Path}, "sub": sub, "owner": testOrg,
		"exp": time.Now().Add(time.Hour).Unix(), "tokenType": "access-token", "scope": scope,
		"azp": testClient, "email": "alice@example.test", "name": "alice",
	}
}

// oauth is an OAuth access token for this resource.
func (e *testEnv) oauth(sub, scope string) string {
	return e.sign(e.oauthClaims(sub, scope))
}

// fakeIntrospector answers like Casdoor's introspection endpoint: active
// unless the token was marked inactive; err simulates Casdoor being down.
type fakeIntrospector struct {
	mu       sync.Mutex
	inactive map[string]bool
	err      error
	calls    int
}

func (f *fakeIntrospector) Active(_ context.Context, token string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return false, f.err
	}
	return !f.inactive[token], nil
}

func (f *fakeIntrospector) deactivate(token string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.inactive == nil {
		f.inactive = map[string]bool{}
	}
	f.inactive[token] = true
}

func (e *testEnv) mintPAT(t *testing.T, scopes ...string) (string, *workspace.AccessToken) {
	t.Helper()
	tok, secret, err := e.pats.CreateAccessToken(context.Background(), "customer-acme/alice", workspace.CreateAccessTokenInput{Name: "agent", Scopes: scopes})
	if err != nil {
		t.Fatal(err)
	}
	return secret, tok
}

type bearerTransport struct {
	token  string
	header http.Header
}

func (b bearerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	for k, v := range b.header {
		r.Header[k] = v
	}
	return http.DefaultTransport.RoundTrip(r)
}

func (e *testEnv) connect(t *testing.T, token string) *mcp.ClientSession {
	t.Helper()
	client := mcp.NewClient(&mcp.Implementation{Name: "test-agent", Version: "1"}, nil)
	session, err := client.Connect(context.Background(), &mcp.StreamableClientTransport{
		Endpoint:             e.srv.URL + Path,
		HTTPClient:           &http.Client{Transport: bearerTransport{token: token}},
		DisableStandaloneSSE: true,
		MaxRetries:           -1,
	}, nil)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}

func toolNames(t *testing.T, s *mcp.ClientSession) []string {
	t.Helper()
	res, err := s.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatalf("tools/list: %v", err)
	}
	var names []string
	for _, tool := range res.Tools {
		names = append(names, tool.Name)
	}
	return names
}

func call(t *testing.T, s *mcp.ClientSession, name string, args map[string]any) *mcp.CallToolResult {
	t.Helper()
	res, err := s.CallTool(context.Background(), &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatalf("tools/call %s: %v", name, err)
	}
	return res
}

func text(res *mcp.CallToolResult) string {
	var b strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			b.WriteString(tc.Text)
		}
	}
	return b.String()
}

var (
	readTools = []string{
		"workspace_status", "list_tables", "describe_table", "run_query", "list_pipelines", "get_pipeline",
		"list_transformations", "get_transformation", "list_workflows", "get_workflow", "list_workflow_runs",
		"list_connections", "list_warehouses", "list_repo_files", "read_repo_file", "get_repo_file_status", "get_file_schema", "list_notifications", "list_changes",
		"machine_status",
	}
	writeTools = []string{"trigger_pipeline", "create_pipeline", "update_pipeline", "trigger_transformation", "trigger_workflow", "create_workflow", "update_workflow", "cancel_workflow_run", "write_repo_file"}
)

func TestMCP_ToolsListDependsOnScope(t *testing.T) {
	env := newTestEnv(t)
	readPAT, _ := env.mintPAT(t, workspace.ScopeWorkspaceRead)
	writePAT, _ := env.mintPAT(t, workspace.ScopeWorkspaceWrite)

	got := toolNames(t, env.connect(t, readPAT))
	slices.Sort(got)
	want := slices.Clone(readTools)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("read token sees %v, want %v", got, want)
	}

	if len(got) != 20 {
		t.Errorf("read token sees %d tools, want 20", len(got))
	}
	if slices.Contains(got, "delete_workflow") {
		t.Error("a delete_workflow tool exists")
	}

	got = toolNames(t, env.connect(t, writePAT))
	slices.Sort(got)
	want = append(slices.Clone(readTools), writeTools...)
	slices.Sort(want)
	if !slices.Equal(got, want) || len(got) != 29 {
		t.Errorf("write token sees %v, want %v", got, want)
	}

	// An OAuth token's scope claim decides, like an access token's scopes.
	if got := toolNames(t, env.connect(t, env.oauth("customer-acme/alice", "workspace:read workspace:write offline_access"))); len(got) != len(readTools)+len(writeTools) {
		t.Errorf("OAuth write token sees %v", got)
	}
	if got := toolNames(t, env.connect(t, env.oauth("customer-acme/alice", "workspace:read offline_access"))); len(got) != len(readTools) {
		t.Errorf("OAuth read token sees %v", got)
	}
}

func TestMCP_ToolAnnotations(t *testing.T) {
	env := newTestEnv(t)
	res, err := env.connect(t, env.oauth("customer-acme/alice", "workspace:write")).ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range res.Tools {
		write := slices.Contains(writeTools, tool.Name)
		if tool.Annotations == nil || tool.Annotations.ReadOnlyHint == write {
			t.Errorf("%s: readOnlyHint wrong (write=%v): %+v", tool.Name, write, tool.Annotations)
		}
		if tool.Description == "" || tool.InputSchema == nil {
			t.Errorf("%s: missing description or input schema", tool.Name)
		}
	}
}

func TestMCP_WriteToolWithReadTokenFails(t *testing.T) {
	env := newTestEnv(t)
	readPAT, _ := env.mintPAT(t, workspace.ScopeWorkspaceRead)
	s := env.connect(t, readPAT)

	for name, args := range map[string]map[string]any{
		"trigger_pipeline":    {"id": "p1"},
		"trigger_workflow":    {"id": "w1"},
		"create_workflow":     {"name": "x", "steps": []any{map[string]any{"kind": "pipeline", "ref_id": "p1"}}},
		"update_workflow":     {"id": "w1", "enabled": false},
		"cancel_workflow_run": {"workflow_id": "w1", "run_id": "wr1"},
	} {
		res, err := s.CallTool(context.Background(), &mcp.CallToolParams{Name: name, Arguments: args})
		if err == nil && !res.IsError {
			t.Fatalf("%s with a read token succeeded: %s", name, text(res))
		}
	}
	for _, c := range []string{"TriggerPipeline", "TriggerWorkflow", "CreateWorkflow", "UpdateWorkflow", "GetWorkflow", "CancelWorkflowRun"} {
		if env.fake.called(c) {
			t.Fatalf("the backend was reached: %s", c)
		}
	}
}

func structured[T any](t *testing.T, res *mcp.CallToolResult) T {
	t.Helper()
	var out T
	raw, _ := json.Marshal(res.StructuredContent)
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("%v (%s)", err, raw)
	}
	return out
}

func TestMCP_WorkflowHappyPath(t *testing.T) {
	env := newTestEnv(t)
	writePAT, _ := env.mintPAT(t, workspace.ScopeWorkspaceWrite)
	s := env.connect(t, writePAT)

	res := call(t, s, "create_workflow", map[string]any{
		"name": "daily", "schedule": "0 0 * * *",
		"steps": []any{map[string]any{"kind": "pipeline", "ref_id": "p1"}, map[string]any{"kind": "transformation", "ref_id": "t1"}},
	})
	if res.IsError {
		t.Fatalf("create_workflow: %s", text(res))
	}
	created := structured[workflowOut](t, res).Workflow
	if created.ID != "w2" || !created.Enabled || len(created.Steps) != 2 || created.Steps[1].Kind != "transformation" {
		t.Fatalf("created = %+v", created)
	}

	// Only the flag: SetWorkflowEnabled, no full rewrite.
	res = call(t, s, "update_workflow", map[string]any{"id": "w2", "enabled": false})
	if res.IsError || structured[workflowOut](t, res).Workflow.Enabled {
		t.Fatalf("update_workflow: %s", text(res))
	}
	if !env.fake.called("SetWorkflowEnabled") || env.fake.called("UpdateWorkflow") {
		t.Error("enabled-only update did not use SetWorkflowEnabled")
	}
	// Anything else is a read-modify-write that keeps the omitted fields.
	res = call(t, s, "update_workflow", map[string]any{"id": "w2", "description": "nightly load"})
	if res.IsError {
		t.Fatalf("update_workflow: %s", text(res))
	}
	upd := env.fake.updates[len(env.fake.updates)-1]
	if upd.Enabled || upd.Name != "daily" || upd.Description != "nightly load" || upd.Schedule != "0 0 * * *" || len(upd.Steps) != 2 {
		t.Errorf("update request = %+v", upd)
	}
	// The merge names the version it was made onto, so an edit made in
	// between is refused instead of overwritten; the answer shows the new one.
	if upd.ExpectedVersion != "7" {
		t.Errorf("update made against version %q, want the one read (7)", upd.ExpectedVersion)
	}
	if v := structured[workflowOut](t, res).Workflow.Version; v != "8" {
		t.Errorf("version after the update = %q", v)
	}
	// An agent's own version is the one checked.
	res = call(t, s, "update_workflow", map[string]any{"id": "w2", "description": "x", "expected_version": "3"})
	if res.IsError {
		t.Fatalf("update_workflow: %s", text(res))
	}
	if upd = env.fake.updates[len(env.fake.updates)-1]; upd.ExpectedVersion != "3" {
		t.Errorf("update made against version %q, want the agent's (3)", upd.ExpectedVersion)
	}
	// An explicit "" clears the schedule; steps replace the list.
	res = call(t, s, "update_workflow", map[string]any{"id": "w2", "schedule": "", "steps": []any{map[string]any{"kind": "pipeline", "ref_id": "p1"}}})
	if res.IsError {
		t.Fatalf("update_workflow: %s", text(res))
	}
	upd = env.fake.updates[len(env.fake.updates)-1]
	if upd.Schedule != "" || upd.Enabled || len(upd.Steps) != 1 {
		t.Errorf("update request = %+v", upd)
	}

	// A step's failure policy passes through when given; left out, it is
	// absent on the wire, so the API keeps the stored step's.
	res = call(t, s, "update_workflow", map[string]any{"id": "w2", "steps": []any{
		map[string]any{"kind": "pipeline", "ref_id": "p1", "retries": 2, "retry_delay_seconds": 30, "on_failure": "continue"},
		map[string]any{"kind": "transformation", "ref_id": "t1"},
	}})
	if res.IsError {
		t.Fatalf("update_workflow with a step policy: %s", text(res))
	}
	upd = env.fake.updates[len(env.fake.updates)-1]
	if st := upd.Steps[0]; st.GetRetries() != 2 || st.GetRetryDelaySeconds() != 30 || st.GetOnFailure() != "continue" {
		t.Errorf("step policy sent = %+v", st)
	}
	if st := upd.Steps[1]; st.Retries != nil || st.RetryDelaySeconds != nil || st.OnFailure != nil {
		t.Errorf("an omitted step policy was sent: %+v", st)
	}
	if res := call(t, s, "create_workflow", map[string]any{
		"name": "bad", "steps": []any{map[string]any{"kind": "pipeline", "ref_id": "p1", "retries": "two"}},
	}); !res.IsError {
		t.Error("a non-integer retries was accepted by the tool schema")
	}

	run := structured[workflowRunOut](t, call(t, s, "trigger_workflow", map[string]any{"id": "w2"})).Run
	if run.Status != "pending" || run.Trigger != "manual" {
		t.Errorf("trigger_workflow run = %+v", run)
	}

	// An agent may cancel a run (it only stops work); the answer is the run
	// as the API left it, and a finished run's refusal reaches the agent.
	cancelled := structured[workflowRunOut](t, call(t, s, "cancel_workflow_run", map[string]any{"workflow_id": "w2", "run_id": "wr3"})).Run
	if cancelled.ID != "wr3" || cancelled.CancelRequestedAt == "" {
		t.Errorf("cancel_workflow_run run = %+v", cancelled)
	}
	if res := call(t, s, "cancel_workflow_run", map[string]any{"workflow_id": "w2", "run_id": "wr-done"}); !res.IsError || !strings.Contains(text(res), "already finished") {
		t.Errorf("cancel of a finished run: %s", text(res))
	}
	if res := call(t, s, "cancel_workflow_run", map[string]any{"workflow_id": "w2"}); !res.IsError {
		t.Error("cancel_workflow_run without run_id succeeded")
	}

	got := structured[getWorkflowOut](t, call(t, s, "get_workflow", map[string]any{"id": "w1"}))
	if len(got.RecentRuns) != 2 || len(got.RecentRuns[0].StepRuns) != 2 || got.RecentRuns[0].StepRuns[1].Status != "skipped" {
		t.Fatalf("get_workflow = %+v", got)
	}
	// A pipeline step that succeeded with warnings carries them, redacted.
	if ws := got.RecentRuns[1].StepRuns[0].Warnings; len(ws) != 2 || ws[0].Code != "paginator_fallback" || ws[0].Params["resource"] != "clicks" ||
		strings.Contains(ws[0].Message, "s3cret") {
		t.Errorf("step warnings = %+v", ws)
	}
	if ws := got.RecentRuns[0].StepRuns[0].Warnings; ws != nil {
		t.Errorf("a step without warnings carries %+v", ws)
	}
	if strings.Contains(got.RecentRuns[0].StepRuns[0].ErrorMessage, "s3cret") {
		t.Error("get_workflow leaked a step run's credential")
	}

	page := structured[listWorkflowRunsOut](t, call(t, s, "list_workflow_runs", map[string]any{"workflow_id": "w1"}))
	if len(page.Runs) != 1 || page.NextPageToken != "page2" {
		t.Fatalf("page 1 = %+v", page)
	}
	page = structured[listWorkflowRunsOut](t, call(t, s, "list_workflow_runs", map[string]any{"workflow_id": "w1", "page_token": page.NextPageToken}))
	if len(page.Runs) != 1 || page.Runs[0].ID != "wr1" || page.NextPageToken != "" {
		t.Fatalf("page 2 = %+v", page)
	}

	if res := call(t, s, "update_workflow", map[string]any{"id": "nope", "enabled": true}); !res.IsError || !strings.Contains(text(res), "not found") {
		t.Errorf("update of a missing workflow: %s", text(res))
	}
}

func TestMCP_WorkspaceStatus(t *testing.T) {
	env := newTestEnv(t)
	readPAT, _ := env.mintPAT(t, workspace.ScopeWorkspaceRead)
	s := env.connect(t, readPAT)

	res := call(t, s, "workspace_status", map[string]any{})
	if res.IsError {
		t.Fatalf("workspace_status: %s", text(res))
	}
	if raw := text(res); strings.Contains(raw, "s3cret") || strings.Contains(raw, "hunter2") {
		t.Fatalf("workspace_status leaked a credential: %s", raw)
	}
	out := structured[workspaceStatusOut](t, res)
	if len(out.Pipelines) != 3 || len(out.Transformations) != 1 || len(out.Workflows) != 1 || out.Now == "" {
		t.Fatalf("status = %+v", out)
	}
	if p := out.Pipelines[0]; p.LastRunStatus != "failed" || !strings.Contains(p.LastError, "refused") || !strings.Contains(p.LastError, "[redacted]") {
		t.Errorf("failed pipeline = %+v", p)
	}
	// The step's own error is dlt-shaped: its cause, not its preamble.
	if w := out.Workflows[0]; !strings.HasPrefix(w.LastError, `step 1 (pipeline "orders") failed: connect `) || !strings.HasSuffix(w.LastError, "refused") {
		t.Errorf("failed workflow = %+v", w)
	}
	if out.Transformations[0].LastError != "" {
		t.Errorf("a successful transformation carries an error: %+v", out.Transformations[0])
	}
	// A pipeline whose last run succeeded with warnings is flagged with them:
	// its tables may be incomplete.
	if p := out.Pipelines[2]; p.LastRunStatus != "success" || len(p.LastRunWarnings) != 2 || p.LastRunWarningCount != 2 || p.LastRunWarnings[1].Params["resource"] != "views" ||
		strings.Contains(p.LastRunWarnings[0].Message, "s3cret") {
		t.Errorf("warned pipeline = %+v", p)
	}
	if out.Pipelines[0].LastRunWarnings != nil || out.Pipelines[1].LastRunWarnings != nil {
		t.Errorf("pipelines without warnings carry some: %+v", out.Pipelines[:2])
	}
	// Failed pipeline, never-run scheduled pipeline, warned pipeline, failed workflow.
	if len(out.Attention) != 4 || !strings.Contains(out.Attention[1], "never run") ||
		out.Attention[2] != `pipeline "events" (p3): last run had warnings (paginator_fallback: "clicks", "views"); its tables may be incomplete` {
		t.Errorf("attention = %q", out.Attention)
	}
	// The warnings come with the list: no get call for the warned pipeline.
	gets := 0
	env.fake.mu.Lock()
	for _, c := range env.fake.calls {
		if c == "GetPipeline" {
			gets++
		}
	}
	env.fake.mu.Unlock()
	if gets != 1 {
		t.Errorf("GetPipeline called %d times, want once (the failed pipeline only)", gets)
	}
	// Only failed items cost a get call.
	if env.fake.called("GetTransformation") {
		t.Error("a successful transformation was fetched")
	}
	if out.AgentSQL.EnforcedBy != "unknown" {
		t.Errorf("agent_sql = %+v, want unknown from a backend that reports nothing", out.AgentSQL)
	}
}

// workspace_status says what keeps run_query read-only, with the reason
// redacted like any other error text.
func TestMCP_WorkspaceStatusReportsSQLSafety(t *testing.T) {
	env := newTestEnv(t)
	env.fake.safety = SQLSafety{
		EnforcedBy: "guard_only",
		Mode:       "guard_only",
		Detail:     "the query engine has no read-only session: dial postgres://agent:hunter2@engine:5432\nsecond line",

		StatementTimeoutSeconds: 30,
	}
	readPAT, _ := env.mintPAT(t, workspace.ScopeWorkspaceRead)
	res := call(t, env.connect(t, readPAT), "workspace_status", map[string]any{})
	if res.IsError {
		t.Fatalf("workspace_status: %s", text(res))
	}
	got := structured[workspaceStatusOut](t, res).AgentSQL
	if got.EnforcedBy != "guard_only" || !strings.Contains(got.Detail, "no read-only session") || got.StatementTimeoutSeconds != 30 {
		t.Errorf("agent_sql = %+v", got)
	}
	if strings.Contains(text(res), "hunter2") {
		t.Errorf("agent_sql leaked a credential: %+v", got)
	}
}

// A statement the lexical guard lets through but the engine's read-only
// session refuses comes back as a tool error carrying the engine's reason.
func TestMCP_RunQueryEngineRefusal(t *testing.T) {
	env := newTestEnv(t)
	env.fake.queryErr = connect.NewError(connect.CodePermissionDenied,
		errors.New(`the query engine's read-only session refused this statement: table function "read_blob" is not allowed`))
	readPAT, _ := env.mintPAT(t, workspace.ScopeWorkspaceRead)
	res := call(t, env.connect(t, readPAT), "run_query", map[string]any{"sql": "SELECT 1"})
	if !res.IsError {
		t.Fatalf("run_query succeeded: %s", text(res))
	}
	if msg := text(res); !strings.Contains(msg, "read-only session refused") || !strings.Contains(msg, "read_blob") {
		t.Errorf("tool error = %q, want the engine's refusal and reason", msg)
	}
}

// The scope check inside a write tool holds even if the tool were somehow
// listed for a read token.
func TestCallContext_WriteScope(t *testing.T) {
	read := &auth.TokenInfo{Scopes: []string{workspace.ScopeWorkspaceRead}, Extra: map[string]any{callerKey: Caller{UserID: "alice"}}}
	req := &mcp.CallToolRequest{Extra: &mcp.RequestExtra{TokenInfo: read}}
	if _, err := callContext(context.Background(), req, true); !errors.Is(err, errWriteScope) {
		t.Errorf("write tool with read scope: %v, want errWriteScope", err)
	}
	ctx, err := callContext(context.Background(), req, false)
	if err != nil || core.UserIDFromContext(ctx) != "alice" {
		t.Errorf("read tool: ctx caller %q, err %v", core.UserIDFromContext(ctx), err)
	}
	if _, err := callContext(context.Background(), &mcp.CallToolRequest{Extra: &mcp.RequestExtra{}}, false); err == nil {
		t.Error("a call with no token info was authorized")
	}
}

func TestMCP_WriteToolsReachBackendAsCaller(t *testing.T) {
	env := newTestEnv(t)
	writePAT, tok := env.mintPAT(t, workspace.ScopeWorkspaceWrite)
	s := env.connect(t, writePAT)

	if res := call(t, s, "trigger_pipeline", map[string]any{"id": "p1"}); res.IsError {
		t.Fatalf("trigger_pipeline: %s", text(res))
	}
	if res := call(t, s, "trigger_transformation", map[string]any{"id": "t1"}); res.IsError {
		t.Fatalf("trigger_transformation: %s", text(res))
	}
	res := call(t, s, "write_repo_file", map[string]any{
		"repo": "transformations", "path": "models/new.sql", "content": "select 1", "message": "add model",
	})
	if res.IsError {
		t.Fatalf("write_repo_file: %s", text(res))
	}
	for _, c := range env.fake.callers {
		if c != "customer-acme/alice" {
			t.Errorf("backend saw caller %q", c)
		}
	}
	// The message goes to the repo service as written: the trailer naming
	// the event and the token is added where the commit is made, from the
	// event the call runs under.
	if msg := env.fake.puts[0].Message; msg != "add model" {
		t.Errorf("commit message = %q", msg)
	}
	ev := env.fake.scopes[len(env.fake.scopes)-1]
	if ev == nil || ev.Action != "mcp.write_repo_file" || ev.Actor.CredentialID != tok.ID ||
		!strings.HasPrefix(ev.Actor.Via(), "mcp, access token "+tok.Prefix) {
		t.Fatalf("PutFile ran under event %+v, want mcp.write_repo_file by the token", ev)
	}
	for _, e := range env.audit.Events() {
		if strings.Contains(fmt.Sprintf("%+v", e), writePAT) {
			t.Fatal("the audit trail carries the secret")
		}
	}
}

func TestMCP_RunQuery(t *testing.T) {
	env := newTestEnv(t)
	readPAT, _ := env.mintPAT(t, workspace.ScopeWorkspaceRead)
	s := env.connect(t, readPAT)

	res := call(t, s, "run_query", map[string]any{"sql": "SELECT n, s FROM sales.orders", "max_rows": 5000})
	if res.IsError {
		t.Fatalf("run_query: %s", text(res))
	}
	var out runQueryOut
	raw, _ := json.Marshal(res.StructuredContent)
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	if out.RowCount != 2 || len(out.Columns) != 2 || out.Rows[0][1] != "a" {
		t.Errorf("result = %+v", out)
	}

	for _, sql := range []string{"DELETE FROM sales.orders", "SELECT 1; DROP TABLE sales.orders", "SELECT * FROM read_text('/proc/self/environ')"} {
		res := call(t, s, "run_query", map[string]any{"sql": sql})
		if !res.IsError || !strings.Contains(text(res), "read-only") {
			t.Errorf("%q: IsError=%v %s", sql, res.IsError, text(res))
		}
	}
	if n := len(env.fake.queries); n != 1 {
		t.Errorf("%d queries reached the engine, want only the allowed one", n)
	}
}

// get_pipeline and list_pipelines flag a pipeline whose last run succeeded
// with warnings, so an agent knows its tables may be partial without reading
// the runs; the warnings are redacted like an error message.
func TestMCP_PipelineLastRunWarnings(t *testing.T) {
	env := newTestEnv(t)
	s := env.connect(t, env.oauth("customer-acme/alice", "workspace:read"))

	got := structured[getPipelineOut](t, call(t, s, "get_pipeline", map[string]any{"id": "p3"}))
	ws := got.Pipeline.LastRunWarnings
	if len(ws) != 2 || ws[0].Code != "paginator_fallback" || ws[0].Params["resource"] != "clicks" || ws[1].Params["resource"] != "views" {
		t.Fatalf("get_pipeline last_run_warnings = %+v", ws)
	}
	if strings.Contains(ws[0].Message, "s3cret") || !strings.Contains(ws[0].Message, "single page") {
		t.Errorf("warning message not redacted, or lost: %q", ws[0].Message)
	}
	if clean := structured[getPipelineOut](t, call(t, s, "get_pipeline", map[string]any{"id": "p1"})); clean.Pipeline.LastRunWarnings != nil {
		t.Errorf("a pipeline without last-run warnings carries %+v", clean.Pipeline.LastRunWarnings)
	}

	list := structured[listPipelinesOut](t, call(t, s, "list_pipelines", nil))
	if len(list.Pipelines) != 3 || len(list.Pipelines[2].LastRunWarnings) != 2 || list.Pipelines[0].LastRunWarnings != nil {
		t.Errorf("list_pipelines = %+v", list.Pipelines)
	}
}

func TestMCP_SecretHygiene(t *testing.T) {
	env := newTestEnv(t)
	s := env.connect(t, env.oauth("customer-acme/alice", "workspace:write"))

	got := text(call(t, s, "get_pipeline", map[string]any{"id": "p1"}))
	for _, secret := range []string{"hunter2", "sk-live-123", "s3cret"} {
		if strings.Contains(got, secret) {
			t.Errorf("get_pipeline leaked %q: %s", secret, got)
		}
	}
	if !strings.Contains(got, "/orders") {
		t.Errorf("get_pipeline dropped non-secret config: %s", got)
	}
	if !strings.Contains(got, `"code":"paginator_fallback"`) || !strings.Contains(got, `"resource":"orders"`) {
		t.Errorf("get_pipeline dropped the run's warning: %s", got)
	}

	files := text(call(t, s, "list_repo_files", map[string]any{"repo": "transformations"}))
	if strings.Contains(files, "profiles.yml") || strings.Contains(files, "deploy.pem") || !strings.Contains(files, "models/orders.sql") {
		t.Errorf("list_repo_files = %s", files)
	}

	for _, p := range []string{"profiles.yml", ".dlt/secrets.toml", "keys/deploy.pem", "x/.env.local"} {
		if res := call(t, s, "read_repo_file", map[string]any{"repo": "transformations", "path": p}); !res.IsError {
			t.Errorf("read_repo_file %s succeeded", p)
		}
		if res := call(t, s, "write_repo_file", map[string]any{"repo": "transformations", "path": p, "content": "x", "message": "m"}); !res.IsError {
			t.Errorf("write_repo_file %s succeeded", p)
		}
	}
	if env.fake.called("GetFile") || env.fake.called("PutFile") {
		t.Error("a secrets path reached the repository backend")
	}
}

// An agent sees what still names a pipeline or a transformation, and that its
// file's deletion is waiting: the same dependants a delete is refused for,
// by kind, id, slug and display name. Nothing names it: an empty list, not a
// missing one.
func TestMCP_UsedBy(t *testing.T) {
	env := newTestEnv(t)
	s := env.connect(t, env.oauth("customer-acme/alice", "workspace:read"))

	var p struct {
		Pipeline struct {
			DeletionPending bool `json:"deletion_pending"`
			DeletionRefused bool `json:"deletion_refused"`
		} `json:"pipeline"`
		UsedBy []usedBy `json:"used_by"`
	}
	if err := json.Unmarshal([]byte(text(call(t, s, "get_pipeline", map[string]any{"id": "p1"}))), &p); err != nil {
		t.Fatal(err)
	}
	want := []usedBy{
		{Kind: "transformation", ID: "t1", Slug: "marts", DisplayName: "Sales marts"},
		{Kind: "workflow", ID: "w1", Slug: "nightly", DisplayName: "Nightly load"},
	}
	if !p.Pipeline.DeletionPending || !p.Pipeline.DeletionRefused || !reflect.DeepEqual(p.UsedBy, want) {
		t.Errorf("get_pipeline: deletion_pending %v, deletion_refused %v, used_by %+v; want true, true, %+v", p.Pipeline.DeletionPending, p.Pipeline.DeletionRefused, p.UsedBy, want)
	}

	got := text(call(t, s, "get_transformation", map[string]any{"id": "t1"}))
	if !strings.Contains(got, `"used_by":[]`) || !strings.Contains(got, `"deletion_pending":false`) {
		t.Errorf("get_transformation = %s; want an empty used_by and deletion_pending false", got)
	}
}

func TestMCP_AllReadToolsAnswer(t *testing.T) {
	env := newTestEnv(t)
	readPAT, _ := env.mintPAT(t, workspace.ScopeWorkspaceRead)
	s := env.connect(t, readPAT)
	for name, args := range map[string]map[string]any{
		"list_tables":          {},
		"describe_table":       {"namespace": "sales", "name": "orders"},
		"list_pipelines":       {},
		"get_pipeline":         {"id": "p1"},
		"list_transformations": {},
		"get_transformation":   {"id": "t1"},
		"list_repo_files":      {"repo": "transformations"},
		"read_repo_file":       {"repo": "transformations", "path": "models/orders.sql"},
		"list_notifications":   {},
		"workspace_status":     {},
		"list_workflows":       {},
		"get_workflow":         {"id": "w1"},
		"list_workflow_runs":   {"workflow_id": "w1"},
		"get_file_schema":      {"kind": "workflow"},
		"list_connections":     {},
		"list_warehouses":      {},
	} {
		if res := call(t, s, name, args); res.IsError || res.StructuredContent == nil {
			t.Errorf("%s: IsError=%v %s", name, res.IsError, text(res))
		}
	}
	// A backend error comes back as a tool error, not a protocol failure.
	if res := call(t, s, "get_pipeline", map[string]any{"id": "nope"}); !res.IsError || !strings.Contains(text(res), "not found") {
		t.Errorf("missing pipeline: %s", text(res))
	}
}

func post(t *testing.T, url, token string, header http.Header) *http.Response {
	t.Helper()
	body := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"curl","version":"1"}}}`
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range header {
		req.Header[k] = v
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func TestMCP_Unauthenticated(t *testing.T) {
	env := newTestEnv(t)
	secret, tok := env.mintPAT(t, workspace.ScopeWorkspaceRead)
	if err := env.pats.RevokeAccessToken(context.Background(), "customer-acme/alice", tok.ID); err != nil {
		t.Fatal(err)
	}
	manage, _ := env.mintPAT(t, workspace.ScopeWorkspaceManage)
	inspect, _ := env.mintPAT(t, workspace.ScopeWorkspaceInspect)
	_, sign := testJWKS(t) // a key the server does not trust
	for name, token := range map[string]string{
		// A machine's API token is never an agent's: refused, not served
		// with no tools.
		"manage PAT":    manage,
		"inspect PAT":   inspect,
		"none":          "",
		"garbage":       "garbage",
		"unknown PAT":   "ftw_" + strings.Repeat("ab", 32),
		"revoked PAT":   secret,
		"foreign JWT":   sign(jwt.MapClaims{"sub": "customer-acme/alice", "iss": testIssuer, "exp": time.Now().Add(time.Hour).Unix()}),
		"malformed JWT": "eyJhbGciOiJFZERTQSIsImtpZCI6InRlc3Qta2V5In0.eyJleHAiOjF9.c2ln",
		"service acct":  env.oauth("admin/dlt-worker", "workspace:write"),
	} {
		resp := post(t, env.srv.URL+Path, token, nil)
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("%s: status %d, want 401", name, resp.StatusCode)
			continue
		}
		got := resp.Header.Get("WWW-Authenticate")
		want := `resource_metadata="` + env.srv.URL + `/.well-known/oauth-protected-resource/mcp"`
		if !strings.HasPrefix(got, "Bearer ") || !strings.Contains(got, want) {
			t.Errorf("%s: WWW-Authenticate = %q, want a Bearer challenge with %s", name, got, want)
		}
		// RFC 6750 §3.1: a rejected token is named as such, and a request
		// that carried none gets no error code.
		wantInvalid := token != ""
		if gotInvalid := strings.Contains(got, `error="invalid_token"`); gotInvalid != wantInvalid {
			t.Errorf("%s: WWW-Authenticate = %q, invalid_token present = %v, want %v", name, got, gotInvalid, wantInvalid)
		}
	}
}

func TestMCP_ProtectedResourceMetadata(t *testing.T) {
	env := newTestEnv(t)
	for _, p := range []string{"/.well-known/oauth-protected-resource/mcp", "/.well-known/oauth-protected-resource"} {
		resp, err := http.Get(env.srv.URL + p)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		var meta struct {
			Resource             string   `json:"resource"`
			AuthorizationServers []string `json:"authorization_servers"`
			Scopes               []string `json:"scopes_supported"`
		}
		if err := json.Unmarshal(body, &meta); err != nil {
			t.Fatalf("%s: %v (%s)", p, err, body)
		}
		if meta.Resource != env.srv.URL+Path || !slices.Equal(meta.AuthorizationServers, []string{testIssuer}) || len(meta.Scopes) != 2 {
			t.Errorf("%s: metadata = %+v", p, meta)
		}
	}
}

func TestMCP_Origin(t *testing.T) {
	env := newTestEnv(t)
	token := env.oauth("customer-acme/alice", "workspace:read")

	resp := post(t, env.srv.URL+Path, token, http.Header{"Origin": {"https://evil.example.test"}})
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("foreign origin: status %d, want 403", resp.StatusCode)
	}
	// Checked before authentication: a foreign page learns nothing about
	// the token either.
	resp = post(t, env.srv.URL+Path, "", http.Header{"Origin": {"https://evil.example.test"}})
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("foreign origin, no token: status %d, want 403", resp.StatusCode)
	}
	resp = post(t, env.srv.URL+Path, token, http.Header{"Origin": {testConsole}})
	if resp.StatusCode != http.StatusOK {
		t.Errorf("console origin: status %d, want 200", resp.StatusCode)
	}
	resp = post(t, env.srv.URL+Path, token, nil)
	if resp.StatusCode != http.StatusOK {
		t.Errorf("no origin: status %d, want 200", resp.StatusCode)
	}
}

func TestMetadataURL(t *testing.T) {
	for in, want := range map[string]string{
		"https://api.example.test/mcp":  "https://api.example.test/.well-known/oauth-protected-resource/mcp",
		"https://api.example.test":      "https://api.example.test/.well-known/oauth-protected-resource",
		"http://127.0.0.1:8080/mcp":     "http://127.0.0.1:8080/.well-known/oauth-protected-resource/mcp",
		"not a url":                     "",
		"https://api.example.test/a/b/": "https://api.example.test/.well-known/oauth-protected-resource/a/b/",
	} {
		if got := metadataURL(in); got != want {
			t.Errorf("metadataURL(%q) = %q, want %q", in, got, want)
		}
	}
}

// A token works only while its owner is in the workspace: removed from the
// directory, the very next call is refused, and the token reads as revoked
// because of it. A directory that cannot be asked refuses too, but as a
// server error, so the client keeps a token that may be perfectly good.
func TestMCP_TokenOfRemovedOwnerIsRefused(t *testing.T) {
	env := newTestEnv(t)
	secret, tok := env.mintPAT(t, workspace.ScopeWorkspaceRead)
	if resp := post(t, env.srv.URL+Path, secret, nil); resp.StatusCode == http.StatusUnauthorized {
		t.Fatalf("a member's token was refused: %d", resp.StatusCode)
	}

	env.members.Fail(errors.New("casdoor is down"))
	if resp := post(t, env.srv.URL+Path, secret, nil); resp.StatusCode != http.StatusInternalServerError {
		t.Errorf("directory outage: status %d, want 500", resp.StatusCode)
	}
	env.members.Fail(nil)

	env.members.Remove("customer-acme/alice")
	if resp := post(t, env.srv.URL+Path, secret, nil); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("removed owner's token: status %d, want 401", resp.StatusCode)
	}
	got, err := env.pats.Tokens.GetAccessTokenByHash(context.Background(), tok.Hash)
	if err != nil {
		t.Fatal(err)
	}
	if got.RevokedAt == nil || got.RevokedReason != workspace.RevokedOwnerRemoved {
		t.Errorf("revoked_at = %v, reason = %q; want the token marked owner_removed", got.RevokedAt, got.RevokedReason)
	}
}

// A workspace-owned token works at /mcp as its own principal and survives its
// creator's removal.
func TestMCP_WorkspaceOwnedTokenOutlivesItsCreator(t *testing.T) {
	env := newTestEnv(t)
	env.members.Add(workspace.Member{Subject: "customer-acme/admin", Name: "admin", Admin: true})
	tok, secret, err := env.pats.CreateWorkspaceAccessToken(context.Background(), "customer-acme/admin",
		workspace.CreateAccessTokenInput{Name: "nightly", Scopes: []string{workspace.ScopeWorkspaceRead}})
	if err != nil {
		t.Fatal(err)
	}
	env.members.Remove("customer-acme/admin")
	if resp := post(t, env.srv.URL+Path, secret, nil); resp.StatusCode == http.StatusUnauthorized {
		t.Fatalf("workspace token after its creator left: %d", resp.StatusCode)
	}
	ti, err := NewTokenVerifier(env.pats, nil)(context.Background(), secret, nil)
	if err != nil {
		t.Fatal(err)
	}
	if c, ok := callerFromTokenInfo(ti); !ok || c.UserID != tok.Principal() {
		t.Errorf("caller = %+v, want the token's principal %q", c, tok.Principal())
	}
}

func TestMCP_GetFileSchema(t *testing.T) {
	env := newTestEnv(t)
	readPAT, _ := env.mintPAT(t, workspace.ScopeWorkspaceRead)
	s := env.connect(t, readPAT)
	for _, k := range workspace.DefinitionKinds {
		res := call(t, s, "get_file_schema", map[string]any{"kind": string(k)})
		out, _ := res.StructuredContent.(map[string]any)
		schema, _ := out["schema"].(map[string]any)
		if res.IsError || schema["$schema"] != "https://json-schema.org/draft/2020-12/schema" || schema["title"] == "" {
			t.Errorf("%s: %s", k, text(res))
		}
	}
	if res := call(t, s, "get_file_schema", map[string]any{"kind": "dashboard"}); !res.IsError || !strings.Contains(text(res), "not one of") {
		t.Errorf("unknown kind: %s", text(res))
	}
}

// The pipelines repo: a definition file is read with its pipeline's version
// and written against it, the result says the workspace took it in, and the
// audit event records both versions; a credential file never reaches the
// backend.
func TestMCP_PipelinesRepo(t *testing.T) {
	env := newTestEnv(t)
	writePAT, _ := env.mintPAT(t, workspace.ScopeWorkspaceWrite)
	s := env.connect(t, writePAT)

	read := text(call(t, s, "read_repo_file", map[string]any{"repo": "pipelines", "path": "pipelines/orders.yaml"}))
	if !strings.Contains(read, `"version":"7"`) || !strings.Contains(read, `"pipeline_id":"p1"`) {
		t.Errorf("read_repo_file = %s", read)
	}
	res := call(t, s, "write_repo_file", map[string]any{
		"repo": "pipelines", "path": "pipelines/orders.yaml", "content": "source_type: rest_api\n",
		"message": "daily", "sha": "a1", "expected_version": "7",
	})
	if res.IsError {
		t.Fatalf("write_repo_file: %s", text(res))
	}
	if got := env.fake.puts[len(env.fake.puts)-1]; got.ExpectedVersion != "7" || got.Repo != "pipelines" {
		t.Errorf("PutFile got %+v", got)
	}
	out := text(res)
	if !strings.Contains(out, `"adopted":true`) || !strings.Contains(out, `"version":"8"`) || strings.Contains(out, `"next"`) {
		t.Errorf("write_repo_file = %s", out)
	}
	ev := env.fake.scopes[len(env.fake.scopes)-1]
	if ev == nil || ev.ResourceKind != "pipeline" || ev.ResourceName != "orders" || ev.VersionBefore != "7" {
		t.Errorf("write ran under event %+v", ev)
	}

	puts := len(env.fake.puts)
	for _, p := range []string{"pipelines/orders.credentials.age", ".fairtier/schemas/pipeline.schema.json"} {
		if res := call(t, s, "read_repo_file", map[string]any{"repo": "pipelines", "path": p}); !res.IsError {
			t.Errorf("read_repo_file %s succeeded", p)
		}
		if res := call(t, s, "write_repo_file", map[string]any{"repo": "pipelines", "path": p, "content": "x", "message": "m"}); !res.IsError {
			t.Errorf("write_repo_file %s succeeded", p)
		}
	}
	if len(env.fake.puts) != puts {
		t.Error("a credential path reached the repository backend")
	}
}

// workspace_status stays short however many warnings a run reported: a few
// per pipeline, their count, and a bounded attention line.
func TestWorkspaceStatusBoundsWarnings(t *testing.T) {
	var many []*pipelinev1.RunWarning
	for i := range 12 {
		many = append(many, &pipelinev1.RunWarning{Code: "paginator_fallback", Message: "one page", Params: map[string]string{"resource": fmt.Sprintf("r%d", i)}})
	}
	many = append(many, &pipelinev1.RunWarning{Code: "other_code", Message: "x"})
	st := &statusBuilder{attention: []string{}}
	items, err := st.pipelines(context.Background(), manyWarningsPipelines{ws: many})
	if err != nil {
		t.Fatal(err)
	}
	it := items[0]
	if it.LastRunWarningCount != 13 || len(it.LastRunWarnings) != maxStatusWarnings {
		t.Errorf("count = %d, listed = %d", it.LastRunWarningCount, len(it.LastRunWarnings))
	}
	want := `pipeline "big" (p9): last run had warnings (paginator_fallback: "r0", "r1", "r2", "r3", "r4" and 7 more; other_code); its tables may be incomplete`
	if len(st.attention) != 1 || st.attention[0] != want {
		t.Errorf("attention = %q, want %q", st.attention, want)
	}

	// Codes are bounded too, and a resource name cannot pass for two.
	var kinds []runWarning
	for i := range 8 {
		kinds = append(kinds, runWarning{Code: fmt.Sprintf("code_%d", i)})
	}
	kinds[0].Params = map[string]string{"resource": `a", "b`}
	if got, want := warningCodes(kinds), `code_0: "a\", \"b"; code_1; code_2; code_3; code_4; 3 more kinds`; got != want {
		t.Errorf("warningCodes = %s, want %s", got, want)
	}
}

type manyWarningsPipelines struct {
	PipelineBackend
	ws []*pipelinev1.RunWarning
}

func (m manyWarningsPipelines) ListPipelines(context.Context, *connect.Request[pipelinev1.ListPipelinesRequest]) (*connect.Response[pipelinev1.ListPipelinesResponse], error) {
	return connect.NewResponse(&pipelinev1.ListPipelinesResponse{Pipelines: []*pipelinev1.Pipeline{
		{Id: "p9", Name: "big", LastRunStatus: "success", LastRunWarnings: m.ws},
	}}), nil
}

// A workflow whose last run had steps with warnings is flagged like a
// pipeline: in workspace_status (with a bounded list of codes) and in the
// workflow summary; a failed run is flagged as failed, its warnings carried.
func TestWorkspaceStatusWorkflowWarnings(t *testing.T) {
	codes := []string{"paginator_fallback", "c1", "c2", "c3", "c4", "c5", "c6"}
	st := &statusBuilder{budget: 0, attention: []string{}}
	items, err := st.workflows(context.Background(), warnedWorkflows{codes: codes})
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 3 {
		t.Fatalf("items = %+v", items)
	}
	if it := items[0]; it.LastRunWarnedSteps != 2 || len(it.LastRunWarningCodes) != maxStatusWarningResources || it.LastRunWarningCodes[0] != "paginator_fallback" {
		t.Errorf("warned workflow = %+v", it)
	}
	if it := items[1]; it.LastRunWarnedSteps != 1 || len(it.LastRunWarningCodes) != 1 {
		t.Errorf("failed workflow = %+v", it)
	}
	if it := items[2]; it.LastRunWarnedSteps != 0 || it.LastRunWarningCodes != nil {
		t.Errorf("clean workflow = %+v", it)
	}
	want := []string{
		`workflow "nightly" (w7): last run had warnings (2 steps: paginator_fallback, c1, c2, c3, c4 and more kinds); its tables may be incomplete`,
		`workflow "hourly" (w8): last run failed`,
	}
	if !slices.Equal(st.attention, want) {
		t.Errorf("attention = %q, want %q", st.attention, want)
	}

	sum := workflowSummaryOf(&workflowv1.Workflow{Id: "w7", LastRunWarnedSteps: 2, LastRunWarningCodes: codes})
	if sum.LastRunWarnedSteps != 2 || len(sum.LastRunWarningCodes) != maxStatusWarningResources {
		t.Errorf("summary = %+v", sum)
	}
	if clean := workflowSummaryOf(&workflowv1.Workflow{Id: "w9"}); clean.LastRunWarnedSteps != 0 || clean.LastRunWarningCodes != nil {
		t.Errorf("clean summary = %+v", clean)
	}
}

type warnedWorkflows struct {
	WorkflowBackend
	codes []string
}

func (m warnedWorkflows) ListWorkflows(context.Context, *connect.Request[workflowv1.ListWorkflowsRequest]) (*connect.Response[workflowv1.ListWorkflowsResponse], error) {
	return connect.NewResponse(&workflowv1.ListWorkflowsResponse{Workflows: []*workflowv1.Workflow{
		{Id: "w7", Name: "nightly", LastRunStatus: "success", LastRunWarnedSteps: 2, LastRunWarningCodes: m.codes},
		{Id: "w8", Name: "hourly", LastRunStatus: "failed", LastRunWarnedSteps: 1, LastRunWarningCodes: []string{"paginator_fallback"}},
		{Id: "w9", Name: "weekly", LastRunStatus: "success"},
	}}), nil
}
