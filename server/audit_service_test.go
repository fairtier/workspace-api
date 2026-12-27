package server

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	auditv1 "github.com/fairtier/workspace-api/proto/audit/v1"
	"github.com/fairtier/workspace-api/workspace"
)

type auditTokens map[core.UserID][]workspace.AccessToken

func (a auditTokens) ListAccessTokens(_ context.Context, _ string, sub core.UserID) ([]workspace.AccessToken, error) {
	return a[sub], nil
}

const (
	auditAdmin = core.UserID("customer-acme/admin")
	auditBob   = core.UserID("customer-acme/bob")
)

// seedAuditTrail writes one event of each category, by alice (with her
// token for the access event), and a credential event by bob.
func seedAuditTrail(t *testing.T) (*AuditServer, *workspace.MemoryAuditLog, map[string]string) {
	t.Helper()
	log := &workspace.MemoryAuditLog{}
	a := &workspace.Auditor{Log: log}
	ids := map[string]string{}
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for i, ev := range []workspace.AuditEvent{
		{Category: workspace.AuditChange, Action: "pipeline.update", ResourceKind: "pipeline", ResourceName: "orders", Commits: []string{"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}, Actor: workspace.AuditActor{Kind: "person", ID: string(auditTestUser)}},
		{Category: workspace.AuditSystem, Action: "git.adopt", ResourceKind: "pipeline", ResourceName: "orders", Actor: workspace.AuditActor{Kind: "git"}},
		{Category: workspace.AuditCredential, Action: "access_token.create", Actor: workspace.AuditActor{Kind: "person", ID: string(auditBob)}},
		{Category: workspace.AuditAccess, Action: "mcp.run_query", Actor: workspace.AuditActor{Kind: "person", ID: string(auditTestUser), CredentialID: "tok-alice"}},
	} {
		ev.CustomerSlug, ev.OccurredAt = "acme", base.Add(time.Duration(i)*time.Minute)
		a.Record(context.Background(), &ev)
		ids[ev.Action] = ev.ID
	}
	// Another workspace's event, which nobody here may see.
	a.Record(context.Background(), &workspace.AuditEvent{CustomerSlug: "other", Category: workspace.AuditChange, Action: "pipeline.update"})
	srv := &AuditServer{
		Workspaces: &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme", CasdoorOrg: "customer-acme"}},
		Log:        log,
		Members: &workspace.StaticMemberDirectory{Members: []workspace.Member{
			{Subject: auditTestUser, Name: "alice"}, {Subject: auditBob, Name: "bob"}, {Subject: auditAdmin, Name: "admin", Admin: true},
		}},
		Tokens: auditTokens{auditTestUser: {{ID: "tok-alice"}}},
	}
	return srv, log, ids
}

func listActions(t *testing.T, srv *AuditServer, ctx context.Context, req *auditv1.ListAuditEventsRequest) []string {
	t.Helper()
	res, err := srv.ListAuditEvents(ctx, connect.NewRequest(req))
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, ev := range res.Msg.Events {
		out = append(out, ev.Action)
	}
	return out
}

func TestAuditServer_Visibility(t *testing.T) {
	srv, _, ids := seedAuditTrail(t)
	as := func(u core.UserID) context.Context { return core.ContextWithUserID(context.Background(), u) }
	for _, tc := range []struct {
		name string
		ctx  context.Context
		want string
	}{
		{"admin sees everything", as(auditAdmin), "[mcp.run_query access_token.create git.adopt pipeline.update]"},
		{"alice: changes + her token's access", as(auditTestUser), "[mcp.run_query git.adopt pipeline.update]"},
		{"bob: changes + his own credential event", as(auditBob), "[access_token.create git.adopt pipeline.update]"},
		{"a manage token: changes only (its own: none)", ContextWithAccessToken(as(auditTestUser), &workspace.AccessToken{ID: "tok-other", UserSub: auditTestUser}), "[git.adopt pipeline.update]"},
		{"alice's token itself sees its access event", ContextWithAccessToken(as(auditTestUser), &workspace.AccessToken{ID: "tok-alice", UserSub: auditTestUser}), "[mcp.run_query git.adopt pipeline.update]"},
	} {
		if got := fmt.Sprint(listActions(t, srv, tc.ctx, &auditv1.ListAuditEventsRequest{})); got != tc.want {
			t.Errorf("%s: %s, want %s", tc.name, got, tc.want)
		}
	}
	// One event follows the same rule.
	if _, err := srv.GetAuditEvent(as(auditBob), connect.NewRequest(&auditv1.GetAuditEventRequest{Id: ids["mcp.run_query"]})); connect.CodeOf(err) != connect.CodeNotFound {
		t.Errorf("bob read alice's access event: %v", err)
	}
	if _, err := srv.GetAuditEvent(as(auditAdmin), connect.NewRequest(&auditv1.GetAuditEventRequest{Id: ids["mcp.run_query"]})); err != nil {
		t.Errorf("admin: %v", err)
	}
	// Not a member: refused, not an empty list.
	if _, err := srv.ListAuditEvents(as("customer-acme/mallory"), connect.NewRequest(&auditv1.ListAuditEventsRequest{})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("a non-member: %v", err)
	}
}

// A trailer is verified by asking for its event with the commit: an event
// that did not make the commit is NOT_FOUND.
func TestAuditServer_GetByCommit(t *testing.T) {
	srv, _, ids := seedAuditTrail(t)
	ctx := core.ContextWithUserID(context.Background(), auditTestUser)
	get := func(id, sha string) error {
		_, err := srv.GetAuditEvent(ctx, connect.NewRequest(&auditv1.GetAuditEventRequest{Id: id, CommitSha: sha}))
		return err
	}
	if err := get(ids["pipeline.update"], strings.Repeat("A", 40)); err != nil {
		t.Errorf("the event's own commit: %v", err)
	}
	// An abbreviation never matches: a forger can grind a commit to share one.
	for _, sha := range []string{"aaaaaaaaaaaa", strings.Repeat("b", 40), "aaa", strings.Repeat("a", 41)} {
		if err := get(ids["pipeline.update"], sha); connect.CodeOf(err) != connect.CodeNotFound {
			t.Errorf("commit %s: %v, want NOT_FOUND", sha, err)
		}
	}
	if err := get("not-a-uuid", ""); connect.CodeOf(err) != connect.CodeNotFound {
		t.Errorf("a bad id: %v", err)
	}
}

// Pages continue below the last event of the one before, so events written
// meanwhile neither repeat nor shift a page.
func TestAuditServer_PagingIsStable(t *testing.T) {
	srv, log, _ := seedAuditTrail(t)
	ctx := core.ContextWithUserID(context.Background(), auditAdmin)
	res, err := srv.ListAuditEvents(ctx, connect.NewRequest(&auditv1.ListAuditEventsRequest{PageSize: 2}))
	if err != nil || len(res.Msg.Events) != 2 || res.Msg.NextPageToken == "" {
		t.Fatalf("page 1: %v %+v", err, res)
	}
	(&workspace.Auditor{Log: log}).Record(context.Background(), &workspace.AuditEvent{CustomerSlug: "acme", Category: workspace.AuditChange, Action: "pipeline.create"})
	res2, err := srv.ListAuditEvents(ctx, connect.NewRequest(&auditv1.ListAuditEventsRequest{PageSize: 2, PageToken: res.Msg.NextPageToken}))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, ev := range res2.Msg.Events {
		got = append(got, ev.Action)
	}
	if fmt.Sprint(got) != "[git.adopt pipeline.update]" || res2.Msg.NextPageToken != "" {
		t.Errorf("page 2 = %v (next %q)", got, res2.Msg.NextPageToken)
	}
	if _, err := srv.ListAuditEvents(ctx, connect.NewRequest(&auditv1.ListAuditEventsRequest{PageToken: "!!"})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("bad token: %v", err)
	}
	if _, err := srv.ListAuditEvents(ctx, connect.NewRequest(&auditv1.ListAuditEventsRequest{Categories: []string{"secrets"}})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("bad category: %v", err)
	}
}

// list_changes's source never has access events, whoever asks.
func TestAuditServer_ListChangesHasNoAccessEvents(t *testing.T) {
	srv, _, _ := seedAuditTrail(t)
	evs, err := srv.ListChanges(core.ContextWithUserID(context.Background(), auditAdmin), "", "", time.Time{}, 50)
	if err != nil {
		t.Fatal(err)
	}
	for _, ev := range evs {
		if ev.Category != workspace.AuditChange && ev.Category != workspace.AuditSystem {
			t.Errorf("list_changes returned a %s event", ev.Category)
		}
	}
	if len(evs) != 2 {
		t.Errorf("%d events", len(evs))
	}
}

// A git event lists every push of its newest commit, a repeated one by
// another account too, read as the records are now.
func TestAuditServer_ListsEveryPush(t *testing.T) {
	srv, log, _ := seedAuditTrail(t)
	store := &workspace.MemoryGitPushStore{}
	srv.Pushers = store
	sha := strings.Repeat("c", 40)
	at := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	(&workspace.Auditor{Log: log}).Record(context.Background(), &workspace.AuditEvent{
		CustomerSlug: "acme", Category: workspace.AuditSystem, Action: "git.adopt", OccurredAt: at,
		Actor: workspace.AuditActor{Kind: workspace.AuditActorGit}, Commits: []string{sha},
		Detail: workspace.AuditDetail{Files: []workspace.AuditFile{{Repo: "transformations", Path: "models/a.sql"}}},
	})
	row := workspace.GitPush{Repo: "transformations", Ref: "refs/heads/main", SHA: sha, DefaultBranch: true, PusherLogin: "alice", Source: "webhook"}
	events := []workspace.GitPushEvent{
		{Repo: row.Repo, Ref: row.Ref, DefaultBranch: true, PusherLogin: "alice", Source: "webhook", ReceivedAt: at},
		{Repo: row.Repo, Ref: row.Ref, DefaultBranch: true, PusherLogin: "carol", Source: "webhook", ReceivedAt: at.Add(time.Minute)},
	}
	if err := store.RecordGitPushes(context.Background(), "acme", []workspace.GitPush{row}, events, workspace.GitPushHead{}); err != nil {
		t.Fatal(err)
	}
	ctx := core.ContextWithUserID(context.Background(), auditAdmin)
	res, err := srv.ListAuditEvents(ctx, connect.NewRequest(&auditv1.ListAuditEventsRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, ev := range res.Msg.Events {
		if len(ev.Commits) == 1 && ev.Commits[0] == sha {
			if ev.Detail.Pusher != "alice" {
				t.Errorf("pusher = %q, want the first", ev.Detail.Pusher)
			}
			for _, p := range ev.Detail.Pushes {
				got = append(got, p.Pusher+" "+p.Source+" "+p.Ref+" "+p.ReceivedAt)
			}
		}
	}
	if want := []string{"alice webhook refs/heads/main 2026-12-02T00:00:00Z", "carol webhook refs/heads/main 2026-12-02T00:01:00Z"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("pushes = %v, want %v", got, want)
	}
}
