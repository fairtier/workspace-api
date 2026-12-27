package workspace_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

// auditRepo is fakeMirrorRepo that also keeps git's side: a commit per
// write, with its message, listed newest first per path.
type auditRepo struct {
	*fakeMirrorRepo
	commits  map[string][]workspace.RepoCommit
	messages map[string]string // commit sha → message
	n        int
}

func newAuditRepo() *auditRepo {
	return &auditRepo{fakeMirrorRepo: newFakeMirrorRepo(nil), commits: map[string][]workspace.RepoCommit{}, messages: map[string]string{}}
}

func (r *auditRepo) commit(path, msg, author, email string) string {
	r.n++
	sha := fmt.Sprintf("%040x", r.n)
	r.commits[path] = append([]workspace.RepoCommit{{SHA: sha, Message: msg, AuthorName: author, AuthorEmail: email}}, r.commits[path]...)
	r.messages[sha] = msg
	return sha
}

func (r *auditRepo) PutContentsCommit(ctx context.Context, repo, path, content, sha, msg string, a *workspace.CommitAuthor) (workspace.RepoPutResult, error) {
	blob, err := r.fakeMirrorRepo.PutContents(ctx, repo, path, content, sha, msg, a)
	if err != nil {
		return workspace.RepoPutResult{}, err
	}
	return workspace.RepoPutResult{SHA: blob, CommitSHA: r.commit(path, msg, "FairTier", "")}, nil
}

func (r *auditRepo) PutContents(ctx context.Context, repo, path, content, sha, msg string, a *workspace.CommitAuthor) (string, error) {
	res, err := r.PutContentsCommit(ctx, repo, path, content, sha, msg, a)
	return res.SHA, err
}

func (r *auditRepo) DeleteContentsCommit(ctx context.Context, repo, path, sha, msg string, a *workspace.CommitAuthor) (string, error) {
	if err := r.fakeMirrorRepo.DeleteContents(ctx, repo, path, sha, msg, a); err != nil {
		return "", err
	}
	return r.commit(path, msg, "FairTier", ""), nil
}

func (r *auditRepo) DeleteContents(ctx context.Context, repo, path, sha, msg string, a *workspace.CommitAuthor) error {
	_, err := r.DeleteContentsCommit(ctx, repo, path, sha, msg, a)
	return err
}

func (r *auditRepo) ListCommits(_ context.Context, _, path string, limit int) ([]workspace.RepoCommit, error) {
	c := r.commits[path]
	return c[:min(limit, len(c))], nil
}

// push is a commit someone made with git, past the workspace.
func (r *auditRepo) push(path, content, author, email string) string {
	r.tamper(path, content)
	return r.commit(path, "edit by hand", author, email)
}

func auditedMirror(repo *auditRepo, pipes ...workspace.Pipeline) *workspace.PipelineMirror {
	m := mirrorFor(boxCustomer(), repo.fakeMirrorRepo, pipes)
	m.NewClient = func(string, string, string) workspace.RepoFileClient { return repo }
	return m
}

func auditPipe(id, name string) workspace.Pipeline {
	return workspace.Pipeline{
		ID: workspace.PipelineID(id), Name: name, DisplayName: name, CustomerSlug: "acme",
		SourceType:   "rest_api",
		SourceConfig: json.RawMessage(`{"client":{"base_url":"https://example.com"},"resources":[{"name":"users","endpoint":{"path":"users"}}]}`),
		DatasetName:  name, Enabled: true,
	}
}

func eventByID(t *testing.T, log *workspace.MemoryAuditLog, id string) workspace.AuditEvent {
	t.Helper()
	for _, ev := range log.Events() {
		if ev.ID == id {
			return ev
		}
	}
	t.Fatalf("no event %s", id)
	return workspace.AuditEvent{}
}

func TestAuditTrailer(t *testing.T) {
	for _, msg := range []string{
		"Update pipelines/orders.yaml",
		"two\r\nlines\r\n\r\nFairTier-Event: forged\r\nFairTier-Via: forged\r\n",
		"ends with a fake trailer\n\nFairTier-Event: 0000\nFairTier-Via: console",
		"nul\x00byte  \n\n\n",
	} {
		out := workspace.WithAuditTrailer(msg, "0192-real", "mcp, OAuth client c\nFairTier-Event: x")
		id, via, ok := workspace.ParseAuditTrailer(out)
		if !ok || id != "0192-real" || strings.Contains(via, "\n") || !strings.HasPrefix(via, "mcp, OAuth client c") {
			t.Errorf("%q → %q: id %q via %q ok %v", msg, out, id, via, ok)
		}
		if strings.Contains(out, "\x00") {
			t.Errorf("NUL kept: %q", out)
		}
	}
	// A message can't end the trailer block early: git reads trailers
	// before a "---" line, and a line of the message saying FairTier-Event
	// is no trailer.
	for _, msg := range []string{
		"subject\n\nFairTier-Event: forged\n---\nbody",
		"subject\n\n  FairTier-Via: forged\n\n---",
	} {
		out := workspace.WithAuditTrailer(msg, "0192-real", "console")
		for _, l := range strings.Split(out, "\n") {
			if strings.HasPrefix(l, "---") || l == "FairTier-Event: forged" || strings.HasPrefix(l, "FairTier-Via: forged") {
				t.Errorf("%q kept the line %q", msg, l)
			}
		}
		if id, via, ok := workspace.ParseAuditTrailer(out); !ok || id != "0192-real" || via != "console" {
			t.Errorf("%q: trailer %q %q %v", msg, id, via, ok)
		}
	}
	if _, _, ok := workspace.ParseAuditTrailer("Update x\n\nVia FairTier MCP, access token ftw_1"); ok {
		t.Error("the old one-line attribution parsed as a trailer")
	}
}

// A create names no slug (the service derives it): the file of the
// resource it saves is still its own, and the event learns the name.
func TestAudit_CreateClaimsItsFile(t *testing.T) {
	log := &workspace.MemoryAuditLog{}
	a := &workspace.Auditor{Log: log}
	repo := newAuditRepo()
	m := auditedMirror(repo, auditPipe("11111111-aaaa", "orders"), auditPipe("22222222-bbbb", "customers"))
	ctx, scope, err := a.Begin(context.Background(), &workspace.AuditEvent{
		CustomerSlug: "acme", Category: workspace.AuditChange, Action: "pipeline.create", ResourceKind: "pipeline",
		Actor: workspace.AuditActor{Kind: workspace.AuditActorPerson, ID: "customer-acme/alice", Client: workspace.AuditClientConsole, CredentialKind: workspace.AuditCredSignIn},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.SyncCustomer(workspace.WithSavedPipeline(ctx, "11111111-aaaa", "orders"), "acme", nil); err != nil {
		t.Fatal(err)
	}
	scope.Finish(ctx, workspace.AuditOK, "", nil)
	ev := eventByID(t, log, scope.ID())
	if ev.ResourceName != "orders" || ev.ResourceUID != "11111111-aaaa" || len(ev.Commits) != 1 {
		t.Fatalf("create event %+v, want orders with its one commit", ev)
	}
	for sha, msg := range repo.messages {
		id, _, _ := workspace.ParseAuditTrailer(msg)
		if owner := eventByID(t, log, id); (sha == ev.Commits[0]) != (owner.ID == ev.ID) {
			t.Errorf("commit %s on %s (%s)", sha, owner.Action, owner.ResourceName)
		}
	}
}

// Every commit a request makes carries its event, and the event lists the
// commit: the file of the request's own resource on the request's event,
// any other file the converge rewrites on a child event of it.
func TestAudit_EveryCommitHasItsEvent(t *testing.T) {
	log := &workspace.MemoryAuditLog{}
	a := &workspace.Auditor{Log: log}
	repo := newAuditRepo()
	m := auditedMirror(repo, auditPipe("11111111-aaaa", "orders"), auditPipe("22222222-bbbb", "customers"))
	ctx, scope, err := a.Begin(context.Background(), &workspace.AuditEvent{
		CustomerSlug: "acme", Category: workspace.AuditChange, Action: "pipeline.update",
		ResourceKind: "pipeline", ResourceName: "orders",
		Actor: workspace.AuditActor{Kind: workspace.AuditActorPerson, ID: "customer-acme/alice", Client: workspace.AuditClientConsole, CredentialKind: workspace.AuditCredSignIn},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.SyncCustomer(ctx, "acme", nil); err != nil {
		t.Fatal(err)
	}
	scope.Finish(ctx, workspace.AuditOK, "", nil)
	if len(repo.messages) < 2 {
		t.Fatalf("%d commits, want both pipelines' files", len(repo.messages))
	}
	sawChild := false
	for sha, msg := range repo.messages {
		id, via, ok := workspace.ParseAuditTrailer(msg)
		if !ok || id == "" {
			t.Fatalf("commit %s has no trailer: %q", sha, msg)
		}
		ev := eventByID(t, log, id)
		if !strings.Contains(strings.Join(ev.Commits, ","), sha) {
			t.Errorf("event %s (%s) does not list commit %s", ev.ID, ev.Action, sha)
		}
		switch ev.ResourceName {
		case "orders":
			if ev.ID != scope.ID() || via != "console" {
				t.Errorf("orders.yaml committed under %s/%q, want the request's event", ev.Action, via)
			}
		default:
			sawChild = true
			if ev.ParentID != scope.ID() || ev.Action != "converge.heal" || ev.Category != workspace.AuditSystem || ev.Outcome != workspace.AuditOK {
				t.Errorf("%s committed under %+v, want a child event of the request", ev.ResourceName, ev)
			}
		}
	}
	if !sawChild {
		t.Error("no commit of another file: the test does not test children")
	}

	// A converge with nothing to write writes no event.
	before := len(log.Events())
	ctx2 := workspace.ContextWithAuditSlug(a.SystemScope(context.Background(), "converge", "converge.render"), "acme")
	if err := m.SyncCustomer(ctx2, "acme", nil); err != nil {
		t.Fatal(err)
	}
	if got := len(log.Events()); got != before {
		t.Errorf("a no-op converge wrote %d events", got-before)
	}
}

// A commit made where no event is open still carries who made it (the
// workspace, unattributed), and is never refused for it.
func TestAudit_CommitOutsideAnyEvent(t *testing.T) {
	repo := newAuditRepo()
	m := auditedMirror(repo, auditPipe("11111111-aaaa", "orders"))
	if err := m.SyncCustomer(context.Background(), "acme", nil); err != nil {
		t.Fatal(err)
	}
	for _, msg := range repo.messages {
		if id, via, ok := workspace.ParseAuditTrailer(msg); !ok || id != "" || via != "system, unattributed" {
			t.Errorf("trailer = %q %q %v", id, via, ok)
		}
	}
}

// A child event that cannot be begun refuses its commit.
func TestAudit_ChildFailsClosed(t *testing.T) {
	log := &workspace.MemoryAuditLog{}
	a := &workspace.Auditor{Log: log}
	repo := newAuditRepo()
	m := auditedMirror(repo, auditPipe("11111111-aaaa", "orders"))
	ctx := workspace.ContextWithAuditSlug(a.SystemScope(context.Background(), "converge", "converge.render"), "acme")
	log.SetErr(errors.New("down"))
	if err := m.SyncCustomer(ctx, "acme", nil); err == nil {
		t.Fatal("the converge committed with the audit log down")
	}
	if len(repo.messages) != 0 {
		t.Fatalf("%d commits made unrecorded", len(repo.messages))
	}
}

func adoptSetup(t *testing.T) (*workspace.MemoryAuditLog, *auditRepo, *workspace.PipelineMirror, *fakeDefRenderStore, *[]workspace.Pipeline, context.Context) {
	t.Helper()
	log := &workspace.MemoryAuditLog{}
	a := &workspace.Auditor{Log: log}
	repo := newAuditRepo()
	pipe := auditPipe("11111111-aaaa", "orders")
	m := auditedMirror(repo, pipe)
	store := newFakeDefRenderStore()
	m.DefinitionRenders = store
	m.Notifications = &fakeNotifier{}
	ctx := workspace.ContextWithAuditSlug(a.SystemScope(context.Background(), "adopt-sweep", "converge.render"), "acme")
	if err := m.SyncCustomer(ctx, "acme", nil); err != nil {
		t.Fatal(err)
	}
	var updated []workspace.Pipeline
	m.Pipelines = &mockPipelineRepo{
		listPipelinesByCustomerFn: func(context.Context, string) ([]workspace.Pipeline, error) { return []workspace.Pipeline{pipe}, nil },
		getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
			c := pipe
			return &c, nil
		},
		updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
			updated = append(updated, *p)
			return nil
		},
	}
	return log, repo, m, store, &updated, ctx
}

func eventsWith(log *workspace.MemoryAuditLog, action string) []workspace.AuditEvent {
	var out []workspace.AuditEvent
	for _, ev := range log.Events() {
		if ev.Action == action {
			out = append(out, ev)
		}
	}
	return out
}

// An adopted git edit is one system event by git, listing the commits git
// made since the workspace's own render, with what they claim as author.
func TestAudit_AdoptionIsAGitEvent(t *testing.T) {
	log, repo, m, store, updated, ctx := adoptSetup(t)
	const path = "pipelines/orders.yaml"
	first := repo.push(path, strings.Replace(repo.files[path], `schedule: ""`, `schedule: "0 6 * * *"`, 1), "Mallory", "m@example.test")
	second := repo.push(path, strings.Replace(repo.files[path], `0 6 * * *`, `0 7 * * *`, 1), "Mallory", "m@example.test")
	if err := m.AdoptCustomer(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	if len(*updated) != 1 {
		t.Fatalf("%d updates", len(*updated))
	}
	evs := eventsWith(log, "git.adopt")
	if len(evs) != 1 {
		t.Fatalf("git.adopt events = %+v", evs)
	}
	ev := evs[0]
	if ev.Category != workspace.AuditSystem || ev.Outcome != workspace.AuditOK || ev.Actor.Kind != workspace.AuditActorGit ||
		ev.Actor.CredentialKind != workspace.AuditCredGitPush || ev.ResourceName != "orders" || ev.ResourceUID != "11111111-aaaa" || ev.CustomerSlug != "acme" {
		t.Errorf("event = %+v", ev)
	}
	if fmt.Sprint(ev.Commits) != fmt.Sprint([]string{second, first}) || ev.Detail.CommitsTotal != 2 || ev.Detail.CommitsTruncated {
		t.Errorf("commits = %v (total %d), want the two pushes and not the render", ev.Commits, ev.Detail.CommitsTotal)
	}
	if ev.Detail.ClaimedAuthor != "Mallory <m@example.test>" {
		t.Errorf("claimed author = %q", ev.Detail.ClaimedAuthor)
	}
	// Taken in: the next pass has nothing to record.
	if err := m.AdoptCustomer(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	if n := len(eventsWith(log, "git.adopt")); n != 1 {
		t.Errorf("%d git.adopt events after a second pass", n)
	}

	// With the trail down the edit is not taken in, and the render row is
	// left unstamped for the next pass.
	repo.push(path, strings.Replace(repo.files[path], `0 7 * * *`, `0 8 * * *`, 1), "Mallory", "m@example.test")
	stamped := store.rows["11111111-aaaa"].BlobSHA
	log.SetErr(errors.New("down"))
	if err := m.AdoptCustomer(ctx, "acme"); err == nil {
		t.Fatal("adopted with the audit log down")
	}
	if len(*updated) != 1 || store.rows["11111111-aaaa"].BlobSHA != stamped {
		t.Errorf("the edit was taken in unrecorded: %d updates, row %s", len(*updated), store.rows["11111111-aaaa"].BlobSHA)
	}
}

// A refused edit is one event, however many passes see it, and holds no
// word of the reason (which quotes the file).
func TestAudit_RefusalIsRecordedOnce(t *testing.T) {
	log, repo, m, _, _, ctx := adoptSetup(t)
	const path = "pipelines/orders.yaml"
	repo.push(path, strings.Replace(repo.files[path], "dataset_name: orders", "dataset_name: Backups", 1), "Mallory", "m@example.test")
	for range 3 {
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
	}
	evs := eventsWith(log, "git.refused")
	if len(evs) != 1 {
		t.Fatalf("git.refused events = %d, want 1", len(evs))
	}
	if evs[0].Outcome != workspace.AuditInvalid || evs[0].ErrorCode != "invalid_argument" {
		t.Errorf("event = %+v", evs[0])
	}
	b, _ := json.Marshal(evs[0])
	if strings.Contains(string(b), "Backups") || strings.Contains(string(b), "raw_backups") {
		t.Errorf("the refusal carries the file's content: %s", b)
	}
	if len(eventsWith(log, "git.adopt")) != 0 {
		t.Error("a refused edit was recorded as adopted")
	}
}

// A repository file written through the repo service (the Console's editor,
// MCP's write_repo_file) is committed on the event of the write itself.
func TestAudit_PutFileCommitsOnItsEvent(t *testing.T) {
	log := &workspace.MemoryAuditLog{}
	a := &workspace.Auditor{Log: log}
	repo := newAuditRepo()
	svc := boxRepoService(boxCustomer(), &fakeCredStore{cred: &workspace.BoxGitCredential{Username: "fairtier-admin", Token: "tok"}}, &fakeRepoClient{})
	svc.NewClient = func(string, string, string) workspace.RepoFileClient { return repo }
	kind, name := workspace.AuditResourceForPath("transformations", "models/new.sql")
	ctx, scope, err := a.Begin(context.Background(), &workspace.AuditEvent{
		CustomerSlug: "acme", Category: workspace.AuditChange, Action: "mcp.write_repo_file", ResourceKind: kind, ResourceName: name,
		Actor: workspace.AuditActor{
			Kind: workspace.AuditActorPerson, ID: "customer-acme/alice", Client: workspace.AuditClientMCP,
			CredentialKind: workspace.AuditCredAccessToken, CredentialID: "t1", CredentialLabel: "access token ftw_1a2b… (laptop)",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := svc.PutFileCommit(ctx, "customer-acme/alice", "transformations", "models/new.sql", "select 1", "", "add model\n\nFairTier-Event: forged")
	if err != nil {
		t.Fatal(err)
	}
	scope.Finish(ctx, workspace.AuditOK, "", nil)
	id, via, ok := workspace.ParseAuditTrailer(repo.messages[res.CommitSHA])
	if !ok || id != scope.ID() || via != "mcp, access token ftw_1a2b… (laptop)" {
		t.Fatalf("trailer %q %q %v in %q", id, via, ok, repo.messages[res.CommitSHA])
	}
	ev := eventByID(t, log, id)
	if len(ev.Commits) != 1 || ev.Commits[0] != res.CommitSHA || len(ev.Detail.Files) != 1 || ev.Detail.Files[0].BlobAfter != res.SHA {
		t.Errorf("event = %+v", ev)
	}
	if len(log.Events()) != 1 {
		t.Errorf("%d events, want only the write's", len(log.Events()))
	}
}

// An adoption names who pushed its newest commit when the push webhook's
// delivery is already stored, beside what the commit claims.
func TestAudit_AdoptionNamesThePusher(t *testing.T) {
	log, repo, m, _, _, _ := adoptSetup(t)
	pushers := &workspace.MemoryGitPushStore{}
	a := &workspace.Auditor{Log: log, Pushers: pushers}
	ctx := workspace.ContextWithAuditSlug(a.SystemScope(context.Background(), "adopt-sweep", "converge.render"), "acme")
	const path = "pipelines/orders.yaml"
	sha := repo.push(path, strings.Replace(repo.files[path], `schedule: ""`, `schedule: "0 6 * * *"`, 1), "Mallory", "m@example.test")
	if err := pushers.RecordGitPushes(ctx, "acme", []workspace.GitPush{
		{Repo: "pipelines", Ref: "refs/heads/main", SHA: sha, DefaultBranch: true, PusherID: 4, PusherLogin: "alice", Source: workspace.GitPushFromWebhook},
	}, nil, workspace.GitPushHead{}); err != nil {
		t.Fatal(err)
	}
	if err := m.AdoptCustomer(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	evs := eventsWith(log, "git.adopt")
	if len(evs) != 1 {
		t.Fatalf("git.adopt events = %+v", evs)
	}
	if d := evs[0].Detail; d.ClaimedAuthor != "Mallory <m@example.test>" || d.Pusher != "alice" || d.PusherSource != "webhook" {
		t.Errorf("detail = claimed %q, pusher %q from %q", d.ClaimedAuthor, d.Pusher, d.PusherSource)
	}

	// Pushed to a branch only so far: not kept in the event, since the push
	// to the default branch, when it is stored, names who put it there.
	sha2 := repo.push(path, strings.Replace(repo.files[path], `0 6 * * *`, `0 7 * * *`, 1), "Mallory", "m@example.test")
	if err := pushers.RecordGitPushes(ctx, "acme", []workspace.GitPush{
		{Repo: "pipelines", Ref: "refs/heads/feature", SHA: sha2, PusherLogin: "bob", Source: workspace.GitPushFromWebhook},
	}, nil, workspace.GitPushHead{}); err != nil {
		t.Fatal(err)
	}
	if err := m.AdoptCustomer(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	evs = eventsWith(log, "git.adopt")
	if len(evs) != 2 {
		t.Fatalf("git.adopt events = %+v", evs)
	}
	if d := evs[1].Detail; d.Pusher != "" || d.PusherSource != "" {
		t.Errorf("a provisional pusher was kept: %q from %q", d.Pusher, d.PusherSource)
	}
}
