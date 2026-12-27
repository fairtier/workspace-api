package mcpserver

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/workspace"
)

func eventsByAction(env *testEnv, action string) []workspace.AuditEvent {
	var out []workspace.AuditEvent
	for _, ev := range env.audit.Events() {
		if ev.Action == action {
			out = append(out, ev)
		}
	}
	return out
}

// A write tool is a change event, begun before the tool runs and completed
// with what the backend answered.
func TestMCPAudit_WriteToolIsAChange(t *testing.T) {
	env := newTestEnv(t)
	pat, tok := env.mintPAT(t, workspace.ScopeWorkspaceWrite)
	s := env.connect(t, pat)
	res := call(t, s, "update_workflow", map[string]any{"id": "w1", "name": "nightly", "expected_version": "7"})
	if res.IsError {
		t.Fatalf("update_workflow: %s", text(res))
	}
	evs := eventsByAction(env, "mcp.update_workflow")
	if len(evs) != 1 {
		t.Fatalf("events = %+v, want one mcp.update_workflow", env.audit.Events())
	}
	ev := evs[0]
	if ev.Category != workspace.AuditChange || ev.Outcome != workspace.AuditOK || ev.CustomerSlug != "acme" {
		t.Errorf("event = %+v", ev)
	}
	if ev.ResourceKind != "workflow" || ev.ResourceUID != "w1" || ev.VersionBefore != "7" || ev.VersionAfter != "8" {
		t.Errorf("resource/versions = %s %s %s→%s", ev.ResourceKind, ev.ResourceUID, ev.VersionBefore, ev.VersionAfter)
	}
	if ev.Actor.Kind != workspace.AuditActorPerson || ev.Actor.ID != "customer-acme/alice" ||
		ev.Actor.CredentialKind != workspace.AuditCredAccessToken || ev.Actor.CredentialID != tok.ID ||
		ev.Actor.Client != workspace.AuditClientMCP || ev.Actor.Label != "alice" {
		t.Errorf("actor = %+v", ev.Actor)
	}
	if strings.Contains(strings.Join(ev.Detail.Fields, ","), "nightly") {
		t.Errorf("detail carries a value: %+v", ev.Detail)
	}
	if ev.Detail.Tool != "update_workflow" {
		t.Errorf("tool = %q", ev.Detail.Tool)
	}
}

// With the audit log down a write tool is refused before the backend sees
// it; a read tool still answers.
func TestMCPAudit_WriteRefusedWhenTheLogIsDown(t *testing.T) {
	env := newTestEnv(t)
	env.audit.SetErr(errors.New("dial tcp 10.0.0.1:5432: connection refused"))
	pat, _ := env.mintPAT(t, workspace.ScopeWorkspaceWrite)
	s := env.connect(t, pat)
	res := call(t, s, "trigger_pipeline", map[string]any{"id": "p1"})
	if !res.IsError {
		t.Fatal("trigger_pipeline succeeded with the audit log down")
	}
	if got := text(res); !strings.Contains(got, "audit log is unavailable") || strings.Contains(got, "10.0.0.1") {
		t.Errorf("refusal = %q", got)
	}
	if env.fake.called("TriggerPipeline") {
		t.Fatal("the backend ran a change that was not recorded")
	}
	if res := call(t, s, "list_pipelines", nil); res.IsError {
		t.Fatalf("list_pipelines refused with the audit log down: %s", text(res))
	}
}

// A read tool is one access event, after the call: no value of what it
// returned, and nothing for the tool's own input but the names set.
func TestMCPAudit_ReadToolIsAnAccessEvent(t *testing.T) {
	env := newTestEnv(t)
	s := env.connect(t, env.oauth("customer-acme/alice", "workspace:read"))
	if res := call(t, s, "run_query", map[string]any{"sql": "SELECT 'sentinel-q' FROM sales.orders"}); res.IsError {
		t.Fatalf("run_query: %s", text(res))
	}
	evs := eventsByAction(env, "mcp.run_query")
	if len(evs) != 1 {
		t.Fatalf("events = %+v", env.audit.Events())
	}
	ev := evs[0]
	if ev.Category != workspace.AuditAccess || ev.Outcome != workspace.AuditOK ||
		ev.Actor.CredentialKind != workspace.AuditCredOAuthGrant || ev.Actor.CredentialID != testClient {
		t.Errorf("event = %+v", ev)
	}
	b, _ := json.Marshal(ev)
	if strings.Contains(string(b), "sentinel-q") {
		t.Errorf("the access event carries the statement: %s", b)
	}
}

// list_changes answers from the trail and never lists access events.
func TestMCPAudit_ListChangesSkipsAccessEvents(t *testing.T) {
	var audit *workspace.MemoryAuditLog
	env := newTestEnvWith(t, func(b *Backends) {
		audit = b.Audit.Auditor.Log.(*workspace.MemoryAuditLog)
		b.Changes = &server.AuditServer{Workspaces: b.Audit.Auditor.Workspaces, Log: audit}
	})
	pat, _ := env.mintPAT(t, workspace.ScopeWorkspaceWrite)
	s := env.connect(t, pat)
	call(t, s, "list_pipelines", nil)
	call(t, s, "trigger_pipeline", map[string]any{"id": "p1"})
	res := call(t, s, "list_changes", map[string]any{"since": "1h"})
	if res.IsError {
		t.Fatalf("list_changes: %s", text(res))
	}
	var out listChangesOut
	if err := json.Unmarshal([]byte(text(res)), &out); err != nil {
		t.Fatalf("%v: %s", err, text(res))
	}
	if len(out.Changes) != 1 || out.Changes[0].Action != "mcp.trigger_pipeline" || out.Changes[0].Actor != "alice" {
		t.Errorf("changes = %+v", out.Changes)
	}
	if !strings.HasPrefix(out.Changes[0].Via, "mcp, access token ") {
		t.Errorf("via = %q", out.Changes[0].Via)
	}
}

// list_changes names every push of a git change's newest commit.
func TestMCPAudit_ListChangesListsEveryPush(t *testing.T) {
	var audit *workspace.MemoryAuditLog
	pushes := &workspace.MemoryGitPushStore{}
	env := newTestEnvWith(t, func(b *Backends) {
		audit = b.Audit.Auditor.Log.(*workspace.MemoryAuditLog)
		b.Changes = &server.AuditServer{Workspaces: b.Audit.Auditor.Workspaces, Log: audit, Pushers: pushes}
	})
	sha := strings.Repeat("d", 40)
	ctx := context.Background()
	const slug = "acme"
	(&workspace.Auditor{Log: audit}).Record(ctx, &workspace.AuditEvent{
		CustomerSlug: slug, Category: workspace.AuditSystem, Action: "git.adopt", OccurredAt: time.Now(),
		Actor: workspace.AuditActor{Kind: workspace.AuditActorGit}, Commits: []string{sha},
		Detail: workspace.AuditDetail{Files: []workspace.AuditFile{{Repo: "pipelines", Path: "pipelines/orders.yaml"}}},
	})
	row := workspace.GitPush{Repo: "pipelines", Ref: "refs/heads/main", SHA: sha, DefaultBranch: true, PusherLogin: "alice", Source: "webhook"}
	at := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	if err := pushes.RecordGitPushes(ctx, slug, []workspace.GitPush{row}, []workspace.GitPushEvent{
		{Repo: row.Repo, Ref: row.Ref, PusherLogin: "alice", Source: "webhook", ReceivedAt: at},
		{Repo: row.Repo, Ref: row.Ref, PusherLogin: "carol", Source: "webhook", ReceivedAt: at.Add(time.Minute)},
	}, workspace.GitPushHead{}); err != nil {
		t.Fatal(err)
	}
	pat, _ := env.mintPAT(t, workspace.ScopeWorkspaceRead)
	res := call(t, env.connect(t, pat), "list_changes", map[string]any{"since": "1h"})
	if res.IsError {
		t.Fatalf("list_changes: %s", text(res))
	}
	var out listChangesOut
	if err := json.Unmarshal([]byte(text(res)), &out); err != nil {
		t.Fatalf("%v: %s", err, text(res))
	}
	var got []pushOut
	for _, c := range out.Changes {
		if c.Action == "git.adopt" {
			got = c.Pushes
		}
	}
	if len(got) != 2 || got[0].Pusher != "alice" || got[1].Pusher != "carol" || got[1].At != "2026-12-02T00:01:00Z" || got[1].Ref != "refs/heads/main" {
		t.Errorf("pushes = %+v", got)
	}
}

func TestParseSince(t *testing.T) {
	for _, bad := range []string{"yesterday", "-1h", "0d", "1.5d"} {
		if _, err := parseSince(bad, testNow); err == nil {
			t.Errorf("parseSince(%q) accepted", bad)
		}
	}
	if got, _ := parseSince("7d", testNow); !got.Equal(testNow.AddDate(0, 0, -7)) {
		t.Errorf("7d = %v", got)
	}
}

var testNow = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
