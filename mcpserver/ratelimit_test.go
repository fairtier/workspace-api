package mcpserver

import (
	"strings"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

func limitedTestEnv(t *testing.T, budgets map[workspace.RateClass]workspace.RateBudget) *testEnv {
	t.Helper()
	limits := workspace.NewTokenRateLimiter(workspace.TokenRateLimits{Budgets: budgets, OwnerFactor: 1}, nil)
	return newTestEnvWith(t, func(b *Backends) { b.Limits = limits })
}

// A tool call past its class's budget is a tool error the agent reads, with
// when to retry; the backend never runs and nothing is audited. Other
// classes keep their own budget.
func TestMCPRateLimit_PerTokenPerClass(t *testing.T) {
	env := limitedTestEnv(t, map[workspace.RateClass]workspace.RateBudget{
		workspace.RateQuery: {PerMinute: 1, Burst: 1},
		workspace.RateRead:  {PerMinute: 1, Burst: 1},
	})
	pat, _ := env.mintPAT(t, workspace.ScopeWorkspaceRead)
	s := env.connect(t, pat)

	if res := call(t, s, "run_query", map[string]any{"sql": "SELECT 1"}); res.IsError {
		t.Fatalf("first run_query: %s", text(res))
	}
	queries := len(eventsByAction(env, "mcp.run_query"))
	res := call(t, s, "run_query", map[string]any{"sql": "SELECT 2"})
	if !res.IsError {
		t.Fatal("second run_query was not limited")
	}
	if got := text(res); !strings.Contains(got, "rate limited") || !strings.Contains(got, "query") || !strings.Contains(got, "retry in") {
		t.Errorf("refusal = %q, want the class and when to retry", got)
	}
	if strings.Contains(text(res), pat) {
		t.Error("the refusal carries the token")
	}
	if n := len(eventsByAction(env, "mcp.run_query")); n != queries {
		t.Errorf("a limited call was audited: %d events, want %d", n, queries)
	}

	// Reads have their own budget.
	if res := call(t, s, "list_pipelines", nil); res.IsError {
		t.Fatalf("list_pipelines after the queries ran out: %s", text(res))
	}
	if res := call(t, s, "list_pipelines", nil); !res.IsError || !strings.Contains(text(res), "too many read calls") {
		t.Errorf("second list_pipelines was not limited: %s", text(res))
	}

	// Another person's token is untouched.
	env.members.Members = append(env.members.Members, workspace.Member{Subject: "customer-acme/bob", Name: "bob"})
	tok, secret, err := env.pats.CreateAccessToken(t.Context(), "customer-acme/bob", workspace.CreateAccessTokenInput{Name: "b", Scopes: []string{workspace.ScopeWorkspaceRead}})
	if err != nil || tok == nil {
		t.Fatal(err)
	}
	if res := call(t, env.connect(t, secret), "run_query", map[string]any{"sql": "SELECT 1"}); res.IsError {
		t.Errorf("bob's run_query: %s", text(res))
	}
}

// A write tool's refusal comes before the audit event and the backend: a
// limited trigger starts nothing.
func TestMCPRateLimit_TriggerStartsNothing(t *testing.T) {
	env := limitedTestEnv(t, map[workspace.RateClass]workspace.RateBudget{
		workspace.RateTrigger: {PerMinute: 1, Burst: 1},
	})
	pat, _ := env.mintPAT(t, workspace.ScopeWorkspaceWrite)
	s := env.connect(t, pat)
	if res := call(t, s, "trigger_pipeline", map[string]any{"id": "p1"}); res.IsError {
		t.Fatalf("first trigger: %s", text(res))
	}
	env.fake.mu.Lock()
	env.fake.calls = nil
	env.fake.mu.Unlock()
	before := len(eventsByAction(env, "mcp.trigger_pipeline"))
	if res := call(t, s, "trigger_workflow", map[string]any{"id": "w1"}); !res.IsError || !strings.Contains(text(res), "rate limited: too many trigger calls") {
		t.Fatalf("a second trigger (another tool, the same class) was not limited: %s", text(res))
	}
	if env.fake.called("TriggerWorkflow") {
		t.Error("the backend ran a limited trigger")
	}
	if len(eventsByAction(env, "mcp.trigger_workflow")) != 0 || len(eventsByAction(env, "mcp.trigger_pipeline")) != before {
		t.Error("a limited trigger was audited")
	}
	// Writes are another budget (unlimited here).
	if res := call(t, s, "update_workflow", map[string]any{"id": "w1", "name": "nightly", "expected_version": "7"}); res.IsError {
		t.Errorf("update_workflow: %s", text(res))
	}
}

// An OAuth grant is limited like a token: the client acting for the person.
func TestMCPRateLimit_OAuthGrant(t *testing.T) {
	env := limitedTestEnv(t, map[workspace.RateClass]workspace.RateBudget{
		workspace.RateRead: {PerMinute: 1, Burst: 1},
	})
	s := env.connect(t, env.oauth("customer-acme/alice", "workspace:read"))
	if res := call(t, s, "list_pipelines", nil); res.IsError {
		t.Fatalf("first read: %s", text(res))
	}
	// A new token from the same grant spends the same bucket.
	s2 := env.connect(t, env.oauth("customer-acme/alice", "workspace:read"))
	if res := call(t, s2, "list_pipelines", nil); !res.IsError || !strings.Contains(text(res), "rate limited") {
		t.Errorf("a second OAuth token of the same grant was not limited: %s", text(res))
	}
}

func TestToolRateClasses(t *testing.T) {
	tools := map[string]tool{}
	for _, tl := range toolset() {
		tools[tl.name] = tl
	}
	for name := range toolRateClasses {
		if _, ok := tools[name]; !ok {
			t.Errorf("toolRateClasses names %s, which is no tool", name)
		}
	}
	for name, tl := range tools {
		got := toolRateClass(name, tl.write)
		switch {
		case strings.HasPrefix(name, "trigger_") && got != workspace.RateTrigger:
			t.Errorf("%s spends %s, want trigger", name, got)
		case !tl.write && got != workspace.RateRead && got != workspace.RateQuery:
			t.Errorf("read tool %s spends %s", name, got)
		case tl.write && got != workspace.RateWrite && got != workspace.RateTrigger:
			t.Errorf("write tool %s spends %s", name, got)
		}
	}
	// Every tool that runs SQL on the query engine spends the query budget.
	for _, name := range []string{"run_query", "list_tables", "describe_table"} {
		if toolRateClass(name, false) != workspace.RateQuery {
			t.Errorf("%s is not a query", name)
		}
	}
}

// A person's access token and their OAuth grant spend the same person's
// bucket.
func TestMCPRateLimit_PersonSharedAcrossTokenAndGrant(t *testing.T) {
	env := limitedTestEnv(t, map[workspace.RateClass]workspace.RateBudget{
		workspace.RateRead: {PerMinute: 1, Burst: 1},
	})
	pat, _ := env.mintPAT(t, workspace.ScopeWorkspaceRead)
	if res := call(t, env.connect(t, pat), "list_pipelines", nil); res.IsError {
		t.Fatalf("token's read: %s", text(res))
	}
	res := call(t, env.connect(t, env.oauth("customer-acme/alice", "workspace:read")), "list_pipelines", nil)
	if !res.IsError || !strings.Contains(text(res), "this person's credentials together") {
		t.Errorf("the grant's read after the token spent alice's bucket: %s", text(res))
	}
}
