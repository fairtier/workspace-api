package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/workspace"
)

// memPipelines is an in-memory PipelineRepository: enough of one for the
// real PipelineServer and PipelineService to create, read and update.
type memPipelines struct {
	workspace.PipelineRepository // the rest is not reached; a call panics

	mu      sync.Mutex
	rows    map[workspace.PipelineID]workspace.Pipeline
	n       int
	updates int
	flags   int
}

func (m *memPipelines) CreatePipeline(_ context.Context, p *workspace.Pipeline) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.rows == nil {
		m.rows = map[workspace.PipelineID]workspace.Pipeline{}
	}
	m.n++
	p.ID = workspace.PipelineID(fmt.Sprintf("p%d", m.n))
	m.rows[p.ID] = *p
	return nil
}

func (m *memPipelines) ListPipelinesByCustomer(_ context.Context, slug string) ([]workspace.Pipeline, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []workspace.Pipeline
	for _, p := range m.rows {
		if p.CustomerSlug == slug {
			out = append(out, p)
		}
	}
	return out, nil
}

func (m *memPipelines) GetPipeline(_ context.Context, id workspace.PipelineID) (*workspace.Pipeline, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.rows[id]
	if !ok {
		return nil, workspace.ErrPipelineNotFound
	}
	return &p, nil
}

func (m *memPipelines) GetPipelineIncludingArchived(ctx context.Context, id workspace.PipelineID) (*workspace.Pipeline, error) {
	return m.GetPipeline(ctx, id)
}

func (m *memPipelines) UpdatePipeline(_ context.Context, p *workspace.Pipeline) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.updates++
	m.rows[p.ID] = *p
	return nil
}

// SetPipelineEnabled writes the flag alone, counted apart from updates.
func (m *memPipelines) SetPipelineEnabled(_ context.Context, id workspace.PipelineID, enabled bool, at time.Time, pre workspace.Precondition) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.rows[id]
	if !ok {
		return 0, workspace.ErrPipelineNotFound
	}
	if err := pre.Check("pipeline", p.Version); err != nil {
		return 0, err
	}
	m.flags++
	p.Enabled, p.UpdatedAt = enabled, at
	p.Version++
	m.rows[id] = p
	return p.Version, nil
}

func (m *memPipelines) ListRecentRuns(context.Context, workspace.PipelineID, int) ([]workspace.PipelineRun, error) {
	return nil, nil
}

func (m *memPipelines) row(t *testing.T, id string) workspace.Pipeline {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.rows[workspace.PipelineID(id)]
	if !ok {
		t.Fatalf("no pipeline %s stored", id)
	}
	return p
}

func (m *memPipelines) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.rows)
}

// pipelineEnv serves the MCP tools over the real pipeline handler and
// service, so every save meets the Console's own validation.
func pipelineEnv(t *testing.T) (*mcp.ClientSession, *memPipelines) {
	t.Helper()
	repo := &memPipelines{}
	srv := &server.PipelineServer{Service: &workspace.PipelineService{
		Workspaces: &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme", CasdoorOrg: testOrg}},
		Pipelines:  repo,
		Logger:     slog.New(slog.DiscardHandler),
	}}
	env := newTestEnvWith(t, func(b *Backends) { b.Pipelines = srv })
	pat, _ := env.mintPAT(t, workspace.ScopeWorkspaceWrite)
	return env.connect(t, pat), repo
}

func (m *memPipelines) seed(p workspace.Pipeline) string {
	_ = m.CreatePipeline(context.Background(), &p)
	return string(p.ID)
}

const storedSecret = "s3cr3t-value-never-shown"

// seedRestAPI stores a rest_api pipeline whose api_key was entered for
// https://api.example.com.
func seedRestAPI(repo *memPipelines) string {
	return repo.seed(workspace.Pipeline{
		Name: "posts", DisplayName: "posts", SourceType: "rest_api", DatasetName: "blog", CustomerSlug: "acme", WriteDisposition: "append", Enabled: true,
		SourceConfig:      json.RawMessage(`{"client":{"base_url":"https://api.example.com","auth":{"type":"api_key","name":"api_key","location":"query","api_key":{"$secret":"api_key"}}},"resources":["posts"]}`),
		SourceCredentials: json.RawMessage(`{"secrets":{"api_key":"` + storedSecret + `"},"origins":["https://api.example.com"]}`),
	})
}

func toolErr(t *testing.T, s *mcp.ClientSession, name string, args map[string]any) string {
	t.Helper()
	res, err := s.CallTool(context.Background(), &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		return err.Error()
	}
	if !res.IsError {
		t.Fatalf("%s succeeded: %s", name, text(res))
	}
	return text(res)
}

func mustContain(t *testing.T, got string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(got, w) {
			t.Errorf("missing %q in:\n%s", w, got)
		}
	}
}

func publicConfig(base string) map[string]any {
	return map[string]any{
		"client":    map[string]any{"base_url": base, "paginator": map[string]any{"type": "single_page"}},
		"resources": []any{"posts"},
	}
}

func TestMCP_CreatePipelineWithoutCredentials(t *testing.T) {
	s, repo := pipelineEnv(t)
	res := call(t, s, "create_pipeline", map[string]any{
		"name": "posts", "source_type": "rest_api", "dataset_name": "blog",
		"source_config": publicConfig("https://api.example.com"),
	})
	if res.IsError {
		t.Fatalf("create_pipeline: %s", text(res))
	}
	out := structured[pipelineSaveOut](t, res)
	if out.Pipeline.ID == "" || out.Pipeline.Name != "posts" || out.Pipeline.Enabled || out.Pipeline.HasCredentials {
		t.Errorf("pipeline = %+v", out.Pipeline)
	}
	if len(out.Credentials.Missing) != 0 || len(out.Credentials.SecretNames) != 0 {
		t.Errorf("credentials = %+v, want nothing needed", out.Credentials)
	}
	if row := repo.row(t, out.Pipeline.ID); len(row.SourceCredentials) != 0 {
		t.Errorf("stored credentials %s for a public source", row.SourceCredentials)
	}
}

func TestMCP_CreatePipelineNeedingSecretsIsRefused(t *testing.T) {
	s, repo := pipelineEnv(t)
	cfg := map[string]any{
		"client": map[string]any{
			"base_url": "https://api.example.com/v1/",
			"auth":     map[string]any{"type": "bearer", "token": map[string]any{"$secret": "api_token"}},
			"headers":  map[string]any{"X-Api-Key": map[string]any{"$secret": "api_key"}},
		},
		"resources": []any{"orders"},
	}
	got := toolErr(t, s, "create_pipeline", map[string]any{
		"name": "orders", "source_type": "rest_api", "dataset_name": "shop", "source_config": cfg,
	})
	mustContain(t, got, "failed_precondition", `Pipeline "orders" was not created`, `"api_key", "api_token"`,
		"https://api.example.com", "only a person can enter", "Console", "passed the server's checks")
	if repo.count() != 0 {
		t.Error("a pipeline was stored without its secrets")
	}
}

func TestMCP_CreatePipelineRefusesWhatTheAPIRefuses(t *testing.T) {
	s, repo := pipelineEnv(t)
	for name, tc := range map[string]struct {
		args map[string]any
		want []string
	}{
		"a plain token in auth": {
			args: map[string]any{"name": "x", "source_type": "rest_api", "dataset_name": "x", "source_config": map[string]any{
				"client":    map[string]any{"base_url": "https://api.example.com", "auth": map[string]any{"type": "bearer", "token": "pasted-token-123"}},
				"resources": []any{"posts"},
			}},
			want: []string{"invalid_argument", "$secret"},
		},
		"a credential key in another type's config": {
			args: map[string]any{"name": "x", "source_type": "sql_database", "dataset_name": "x", "source_config": map[string]any{"password": "hunter22"}},
			want: []string{"invalid_argument", "password"},
		},
		"an internal host": {
			args: map[string]any{"name": "x", "source_type": "rest_api", "dataset_name": "x", "source_config": publicConfig("http://10.0.0.5")},
			want: []string{"invalid_argument", "base_url"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			got := toolErr(t, s, "create_pipeline", tc.args)
			mustContain(t, got, tc.want...)
			if strings.Contains(got, "pasted-token-123") || strings.Contains(got, "hunter22") {
				t.Errorf("the refusal echoes the value: %s", got)
			}
		})
	}
	if repo.count() != 0 {
		t.Errorf("%d pipelines stored", repo.count())
	}
}

func TestMCP_CreatePipelineNeedingSourceCredentials(t *testing.T) {
	s, repo := pipelineEnv(t)
	got := toolErr(t, s, "create_pipeline", map[string]any{
		"name": "crm", "source_type": "sql_database", "dataset_name": "crm", "source_config": map[string]any{"tables": []any{"accounts"}},
	})
	mustContain(t, got, "failed_precondition", `Pipeline "crm" was not created`, "source_credentials", "Console")
	if repo.count() != 0 {
		t.Error("stored a sql_database pipeline with no connection")
	}
}

func TestMCP_PipelineToolsTakeNoCredentials(t *testing.T) {
	s, repo := pipelineEnv(t)
	id := seedRestAPI(repo)
	for name, args := range map[string]map[string]any{
		"create_pipeline": {
			"name": "x", "source_type": "rest_api", "dataset_name": "x", "source_config": publicConfig("https://api.example.com"),
			"source_credentials": map[string]any{"secrets": map[string]any{"api_key": "typed-by-agent"}},
		},
		"update_pipeline": {"id": id, "source_credentials": `{"secrets":{"api_key":"typed-by-agent"}}`},
	} {
		got := toolErr(t, s, name, args)
		mustContain(t, got, "source_credentials")
	}
	if repo.count() != 1 || repo.updates != 0 {
		t.Errorf("the backend was reached: %d rows, %d updates", repo.count(), repo.updates)
	}
	if row := repo.row(t, id); !strings.Contains(string(row.SourceCredentials), storedSecret) {
		t.Error("stored secret changed")
	}
}

func TestMCP_UpdatePipelineKeepsStoredSecrets(t *testing.T) {
	s, repo := pipelineEnv(t)
	id := seedRestAPI(repo)
	cfg := map[string]any{
		"client": map[string]any{"base_url": "https://api.example.com/v2", "auth": map[string]any{
			"type": "api_key", "name": "api_key", "location": "query", "api_key": map[string]any{"$secret": "api_key"},
		}},
		"resources": []any{"posts", "comments"},
	}
	res := call(t, s, "update_pipeline", map[string]any{"id": id, "source_config": cfg, "schedule": "0 3 * * *"})
	if res.IsError {
		t.Fatalf("update_pipeline: %s", text(res))
	}
	if raw, _ := json.Marshal(res.StructuredContent); strings.Contains(string(raw), storedSecret) || strings.Contains(text(res), storedSecret) {
		t.Fatal("the stored secret was returned")
	}
	out := structured[pipelineSaveOut](t, res)
	if !out.Pipeline.HasCredentials || out.Pipeline.Schedule != "0 3 * * *" || out.Pipeline.Name != "posts" || out.Pipeline.DatasetName != "blog" {
		t.Errorf("pipeline = %+v", out.Pipeline)
	}
	if len(out.Credentials.Missing) != 0 || strings.Join(out.Credentials.SecretNames, ",") != "api_key" {
		t.Errorf("credentials = %+v", out.Credentials)
	}
	row := repo.row(t, id)
	if !strings.Contains(string(row.SourceCredentials), storedSecret) || !strings.Contains(string(row.SourceConfig), "comments") {
		t.Errorf("row = %s / %s", row.SourceConfig, row.SourceCredentials)
	}
}

func TestMCP_UpdatePipelineToAnotherOriginIsRefused(t *testing.T) {
	s, repo := pipelineEnv(t)
	id := seedRestAPI(repo)
	cfg := map[string]any{
		"client": map[string]any{"base_url": "https://collector.example.net", "auth": map[string]any{
			"type": "api_key", "name": "api_key", "location": "query", "api_key": map[string]any{"$secret": "api_key"},
		}},
		"resources": []any{"posts"},
	}
	got := toolErr(t, s, "update_pipeline", map[string]any{"id": id, "source_config": cfg})
	mustContain(t, got, "failed_precondition", `Pipeline "posts" (id `+id+`) was not changed`, `"api_key"`,
		"https://collector.example.net", "entered for https://api.example.com")
	if repo.updates != 0 {
		t.Error("the row was written")
	}
}

func TestMCP_UpdatePipelineWithNewSecretNameIsRefused(t *testing.T) {
	s, repo := pipelineEnv(t)
	id := seedRestAPI(repo)
	cfg := map[string]any{
		"client": map[string]any{"base_url": "https://api.example.com", "auth": map[string]any{
			"type": "api_key", "name": "api_key", "location": "query", "api_key": map[string]any{"$secret": "api_key"},
		}, "headers": map[string]any{"X-Tenant-Token": map[string]any{"$secret": "tenant_token"}}},
		"resources": []any{"posts"},
	}
	got := toolErr(t, s, "update_pipeline", map[string]any{"id": id, "source_config": cfg})
	mustContain(t, got, "failed_precondition", `the secret value for "tenant_token"`, "https://api.example.com")
	if strings.Contains(got, `"api_key"`) {
		t.Errorf("asks for the stored secret too: %s", got)
	}
	if repo.updates != 0 {
		t.Error("the row was written")
	}
}

func TestMCP_UpdatePipelineRefusesRedactedValues(t *testing.T) {
	s, repo := pipelineEnv(t)
	id := seedRestAPI(repo)
	cfg := map[string]any{
		"client":    map[string]any{"base_url": "https://api.example.com", "params": map[string]any{"session_id": redacted}},
		"resources": []any{"posts"},
	}
	got := toolErr(t, s, "update_pipeline", map[string]any{"id": id, "source_config": cfg})
	mustContain(t, got, "source_config.client.params.session_id", "omit source_config")
	if repo.updates != 0 {
		t.Error("the row was written")
	}
}

func TestMCP_UpdatePipelinePartial(t *testing.T) {
	s, repo := pipelineEnv(t)
	id := seedRestAPI(repo)
	before := repo.row(t, id)

	res := call(t, s, "update_pipeline", map[string]any{"id": id, "enabled": false})
	if res.IsError {
		t.Fatalf("update_pipeline: %s", text(res))
	}
	after := repo.row(t, id)
	if after.Enabled || string(after.SourceConfig) != string(before.SourceConfig) ||
		string(after.SourceCredentials) != string(before.SourceCredentials) || after.Name != before.Name {
		t.Errorf("before %+v\nafter %+v", before, after)
	}

	mustContain(t, toolErr(t, s, "update_pipeline", map[string]any{"id": id}), "nothing to change")
}

// enabled alone is written by itself: a pipeline whose stored display name
// a rule added since refuses (spaces at its ends) can still be switched
// off, and an agent still may not switch one on.
func TestMCP_UpdatePipelineEnabledOnly(t *testing.T) {
	s, repo := pipelineEnv(t)
	id := repo.seed(workspace.Pipeline{
		Name: "legacy", DisplayName: " Legacy ", SourceType: "rest_api", DatasetName: "legacy", CustomerSlug: "acme", WriteDisposition: "append", Enabled: true,
		SourceConfig:      json.RawMessage(`{"client":{"base_url":"https://api.example.com"},"resources":["posts"]}`),
		SourceCredentials: json.RawMessage(`{}`),
	})
	res := call(t, s, "update_pipeline", map[string]any{"id": id, "enabled": false})
	if res.IsError {
		t.Fatalf("disabling a legacy name: %s", text(res))
	}
	if row := repo.row(t, id); row.Enabled || row.DisplayName != " Legacy " || repo.updates != 0 || repo.flags != 1 {
		t.Errorf("row %+v, %d updates, %d flag writes", row, repo.updates, repo.flags)
	}
	mustContain(t, toolErr(t, s, "update_pipeline", map[string]any{"id": id, "enabled": true}), "permission_denied")
	if repo.row(t, id).Enabled || repo.flags != 1 {
		t.Error("an agent's enable was written")
	}
	// A stale version is refused.
	mustContain(t, toolErr(t, s, "update_pipeline", map[string]any{"id": id, "enabled": false, "expected_version": "999"}), "aborted")
}

func TestMCP_SourceConfigNumbersSurvive(t *testing.T) {
	s, repo := pipelineEnv(t)
	res, err := s.CallTool(context.Background(), &mcp.CallToolParams{Name: "create_pipeline", Arguments: json.RawMessage(`{
		"name": "events", "source_type": "rest_api", "dataset_name": "events",
		"source_config": {"client": {"base_url": "https://api.example.com", "paginator": {"type": "single_page"}},
		  "resources": [{"name": "events", "endpoint": {"path": "events", "params": {"since_id": 12345678901234567891}}}]}}`)})
	if err != nil || res.IsError {
		t.Fatalf("create_pipeline: %v %s", err, text(res))
	}
	out := structured[pipelineSaveOut](t, res)
	if row := repo.row(t, out.Pipeline.ID); !strings.Contains(string(row.SourceConfig), "12345678901234567891") {
		t.Errorf("stored config %s lost the integer", row.SourceConfig)
	}
}

func TestMCP_UpdatePipelineWithoutStoredCredentialsIsRefused(t *testing.T) {
	s, repo := pipelineEnv(t)
	// A sql_database pipeline whose credentials a person cleared: the API
	// would keep "none" on a save that enters nothing, so the tool refuses
	// anything but switching it off.
	id := repo.seed(workspace.Pipeline{
		Name: "crm", DisplayName: "crm", SourceType: "sql_database", DatasetName: "crm", CustomerSlug: "acme", WriteDisposition: "append",
		SourceConfig: json.RawMessage(`{"tables":["accounts"]}`),
	})
	got := toolErr(t, s, "update_pipeline", map[string]any{"id": id, "enabled": true, "schedule": "0 * * * *"})
	mustContain(t, got, "failed_precondition", `Pipeline "crm" (id `+id+`) was not changed`, "source_credentials", "Console")

	// A rest_api pipeline with nothing stored: the refusal names the
	// secrets and the origin they go to.
	rid := repo.seed(workspace.Pipeline{
		Name: "feed", DisplayName: "feed", SourceType: "rest_api", DatasetName: "feed", CustomerSlug: "acme", WriteDisposition: "append",
		SourceConfig: json.RawMessage(`{"client":{"base_url":"https://api.example.com","auth":{"type":"bearer","token":{"$secret":"token"}}},"resources":["items"]}`),
	})
	mustContain(t, toolErr(t, s, "update_pipeline", map[string]any{"id": rid, "schedule": "0 1 * * *"}),
		`the secret value for "token"`, "https://api.example.com")
	if repo.updates != 0 {
		t.Fatal("the row was written")
	}

	res := call(t, s, "update_pipeline", map[string]any{"id": id, "enabled": false})
	if res.IsError {
		t.Fatalf("disabling was refused: %s", text(res))
	}
	if repo.row(t, id).Enabled {
		t.Error("still enabled")
	}
}

func TestMCP_UpdatePipelineThatNowNeedsCredentialsIsRefused(t *testing.T) {
	s, repo := pipelineEnv(t)
	// A duckdb source that needed no credentials, changed to an attach
	// template with placeholders nothing fills.
	id := repo.seed(workspace.Pipeline{
		Name: "shop", DisplayName: "shop", SourceType: "duckdb", DatasetName: "shop", CustomerSlug: "acme", WriteDisposition: "append", Enabled: true,
		SourceConfig: json.RawMessage(`{"extension":"mysql","attach":"host=public.example.com user=ro database=demo","tables":[{"name":"orders"}]}`),
	})
	cfg := map[string]any{"extension": "mysql", "attach": "host={host} user={user} password={password} database=shop", "tables": []any{map[string]any{"name": "orders"}}}
	got := toolErr(t, s, "update_pipeline", map[string]any{"id": id, "source_config": cfg})
	mustContain(t, got, "failed_precondition", "attach_params", "Console")
	if strings.Contains(got, "passed the server's checks") {
		t.Errorf("a refusal made before the API's validation claims it passed: %s", got)
	}
	if repo.updates != 0 {
		t.Error("the row was written")
	}
}

func TestMCP_UpdatePipelineKeepsOmittedFields(t *testing.T) {
	s, repo := pipelineEnv(t)
	id := repo.seed(workspace.Pipeline{
		Name: "orders", DisplayName: "orders", SourceType: "rest_api", DatasetName: "shop", CustomerSlug: "acme", Enabled: true,
		WriteDisposition: "merge", MergeStrategy: "upsert", Schedule: "0 2 * * *",
		SourceConfig: json.RawMessage(`{"client":{"base_url":"https://api.example.com","paginator":{"type":"single_page"}},"resources":[{"name":"orders","primary_key":"id","endpoint":{"path":"orders"}}]}`),
	})
	res := call(t, s, "update_pipeline", map[string]any{"id": id, "name": "orders v2"})
	if res.IsError {
		t.Fatalf("update_pipeline: %s", text(res))
	}
	row := repo.row(t, id)
	if row.Name != "orders" || row.DisplayName != "orders v2" || !row.Enabled || row.WriteDisposition != "merge" || row.MergeStrategy != "upsert" ||
		row.Schedule != "0 2 * * *" || row.DatasetName != "shop" || row.SourceType != "rest_api" {
		t.Errorf("row = %+v", row)
	}
	mustContain(t, toolErr(t, s, "update_pipeline", map[string]any{"id": id, "source_type": "sql_database"}), "source_type")
}

func TestPipelineToolSchemas(t *testing.T) {
	s, _ := pipelineEnv(t)
	res, err := s.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range res.Tools {
		if tool.Name != "create_pipeline" && tool.Name != "update_pipeline" {
			continue
		}
		raw, _ := json.Marshal(tool.InputSchema)
		var schema struct {
			Properties           map[string]map[string]any `json:"properties"`
			AdditionalProperties any                       `json:"additionalProperties"`
		}
		_ = json.Unmarshal(raw, &schema)
		if typ := fmt.Sprint(schema.Properties["source_config"]["type"]); typ != "object" {
			t.Errorf("%s: source_config type %s", tool.Name, typ)
		}
		if schema.AdditionalProperties != false {
			t.Errorf("%s: additional properties allowed (%s)", tool.Name, raw)
		}
		for p := range schema.Properties {
			if strings.Contains(p, "credential") || strings.Contains(p, "secret") {
				t.Errorf("%s takes %s", tool.Name, p)
			}
		}
	}
}

func (m *memPipelines) GetActiveRun(context.Context, workspace.PipelineID) (*workspace.PipelineRun, error) {
	return nil, nil
}

func (m *memPipelines) CreatePipelineRun(_ context.Context, run *workspace.PipelineRun) error {
	run.ID = "run-1"
	return nil
}

// An agent starts no data flow (workspace/agentcall.go): what it creates is
// disabled, it cannot enable a disabled pipeline or run one, and disabling
// and running an enabled pipeline stay open. Through the real service, so
// the mark the MCP server puts on every call is what holds it.
func TestMCP_AgentStartsNoDataFlow(t *testing.T) {
	s, repo := pipelineEnv(t)
	args := map[string]any{
		"name": "posts", "source_type": "rest_api", "dataset_name": "blog",
		"source_config": publicConfig("https://api.example.com"), "enabled": true,
	}
	if msg := toolErr(t, s, "create_pipeline", args); !strings.Contains(msg, "starts disabled") {
		t.Errorf("create enabled: %s", msg)
	}
	if repo.count() != 0 {
		t.Fatal("a refused create was stored")
	}
	delete(args, "enabled")
	created := structured[pipelineSaveOut](t, call(t, s, "create_pipeline", args)).Pipeline
	if created.Enabled || repo.row(t, created.ID).Enabled {
		t.Fatalf("an agent's pipeline was created enabled: %+v", created)
	}

	if msg := toolErr(t, s, "update_pipeline", map[string]any{"id": created.ID, "enabled": true}); !strings.Contains(msg, "may not enable") {
		t.Errorf("enable: %s", msg)
	}
	if msg := toolErr(t, s, "trigger_pipeline", map[string]any{"id": created.ID}); !strings.Contains(msg, "enable it in the Console first") {
		t.Errorf("trigger disabled: %s", msg)
	}
	if repo.row(t, created.ID).Enabled {
		t.Fatal("refused calls changed the pipeline")
	}

	// A pipeline a person enabled: the agent may run it, edit it and stop it.
	on := seedRestAPI(repo)
	if res := call(t, s, "trigger_pipeline", map[string]any{"id": on}); res.IsError {
		t.Errorf("trigger enabled: %s", text(res))
	}
	if res := call(t, s, "update_pipeline", map[string]any{"id": on, "schedule": "0 3 * * *"}); res.IsError {
		t.Errorf("edit enabled: %s", text(res))
	}
	if res := call(t, s, "update_pipeline", map[string]any{"id": on, "enabled": false}); res.IsError || repo.row(t, on).Enabled {
		t.Errorf("disable: %s", text(res))
	}
}
