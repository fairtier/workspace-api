package workspace_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// fakeHooks is the webhooks of the box's repositories.
type fakeHooks struct {
	next    int64
	hooks   map[string][]workspace.RepoHook
	secrets map[int64]string
	missing map[string]bool
	ops     []string
}

func newFakeHooks() *fakeHooks {
	return &fakeHooks{next: 1, hooks: map[string][]workspace.RepoHook{}, secrets: map[int64]string{}, missing: map[string]bool{}}
}

func (f *fakeHooks) ListHooks(_ context.Context, repo string) ([]workspace.RepoHook, error) {
	if f.missing[repo] {
		return nil, workspace.ErrGitRepoNotFound
	}
	return slices.Clone(f.hooks[repo]), nil
}

func (f *fakeHooks) CreatePushHook(_ context.Context, repo, url, secret string) (int64, error) {
	id := f.next
	f.next++
	f.hooks[repo] = append(f.hooks[repo], workspace.RepoHook{ID: id, URL: url, Active: true, Events: []string{"push"}, ContentType: "json"})
	f.secrets[id] = secret
	f.ops = append(f.ops, fmt.Sprintf("create %s %d", repo, id))
	return id, nil
}

func (f *fakeHooks) ActivatePushHook(_ context.Context, repo string, id int64, url string) error {
	for i, h := range f.hooks[repo] {
		if h.ID == id {
			f.hooks[repo][i] = workspace.RepoHook{ID: id, URL: url, Active: true, Events: []string{"push"}, ContentType: "json"}
		}
	}
	f.ops = append(f.ops, fmt.Sprintf("activate %s %d", repo, id))
	return nil
}

func (f *fakeHooks) DeleteHook(_ context.Context, repo string, id int64) error {
	f.hooks[repo] = slices.DeleteFunc(f.hooks[repo], func(h workspace.RepoHook) bool { return h.ID == id })
	f.ops = append(f.ops, fmt.Sprintf("delete %s %d", repo, id))
	return nil
}

const hookURL = "http://workspace-api:8080/webhooks/gitea/push"

func ensurerFor(hooks *fakeHooks, rill bool) (*workspace.GitPushWebhooks, *workspace.MemoryGitPushStore, *workspace.MemoryAuditLog) {
	store := &workspace.MemoryGitPushStore{}
	log := &workspace.MemoryAuditLog{}
	n := 0
	return &workspace.GitPushWebhooks{
		Workspaces:  &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme", OnVM: true, RillEnabled: rill, CustomerDomain: "acme.example.test"}},
		Credentials: &workspace.StaticBoxCredentials{Slug: "acme", GitUsername: "workspace-api", GitToken: "t"},
		NewClient:   func(string, string, string) workspace.RepoHookClient { return hooks },
		Store:       store, URL: hookURL, Slug: "acme",
		Auditor: &workspace.Auditor{Log: log},
		Random:  func() string { n++; return fmt.Sprintf("secret-%d", n) },
	}, store, log
}

// Each repository gets one push webhook, its secret kept beside its id; a
// second pass changes nothing.
func TestGitPushWebhooks_MakesOneHookPerRepository(t *testing.T) {
	hooks := newFakeHooks()
	w, store, log := ensurerFor(hooks, true)
	ctx := context.Background()
	if err := w.EnsureOnce(ctx); err != nil {
		t.Fatal(err)
	}
	for _, repo := range []string{"transformations", "pipelines", "rill"} {
		rec, err := store.GetGitPushWebhook(ctx, "acme", repo)
		if err != nil || rec == nil {
			t.Fatalf("%s: no record (%v)", repo, err)
		}
		hs := hooks.hooks[repo]
		addr := hookURL + "/" + repo
		if len(hs) != 1 || hs[0].ID != rec.HookID || hs[0].URL != addr || hooks.secrets[rec.HookID] != rec.Secret || rec.URL != addr {
			t.Errorf("%s: hooks %+v, record %+v", repo, hs, rec)
		}
	}
	if n := len(log.Events()); n != 3 {
		t.Errorf("%d audit events, want one per hook made", n)
	}
	for _, ev := range log.Events() {
		if ev.Action != "push_webhook.create" || ev.ResourceKind != "push_webhook" || ev.Actor.Kind != workspace.AuditActorSystem {
			t.Errorf("event %+v", ev)
		}
	}
	ops := len(hooks.ops)
	if err := w.EnsureOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if len(hooks.ops) != ops {
		t.Errorf("a second pass did %v", hooks.ops[ops:])
	}
}

// A hook at the address the record does not name has a secret nobody here
// knows, and one at the route's base is 0.101's: both are replaced. A
// disabled hook is enabled again; a deleted one is made again; a missing
// repository and a rill the workspace does not run are left alone.
func TestGitPushWebhooks_RepairsWhatIsNotTheRecords(t *testing.T) {
	hooks := newFakeHooks()
	hooks.missing["pipelines"] = true
	// Someone else's hook at another address stays.
	hooks.hooks["transformations"] = []workspace.RepoHook{
		{ID: 90, URL: "https://ci.example.test/hook", Active: true, Events: []string{"push"}},
		{ID: 91, URL: hookURL, Active: true, Events: []string{"push"}, ContentType: "json"},
		{ID: 92, URL: hookURL + "/transformations", Active: true, Events: []string{"push"}, ContentType: "json"},
	}
	hooks.next = 100
	w, store, log := ensurerFor(hooks, false)
	ctx := context.Background()
	if err := w.EnsureOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if want := []string{"delete transformations 91", "delete transformations 92", "create transformations 100"}; !slices.Equal(hooks.ops, want) {
		t.Fatalf("ops = %v, want %v", hooks.ops, want)
	}
	if evs := log.Events(); len(evs) != 1 || evs[0].Action != "push_webhook.replace" {
		t.Errorf("events = %+v", evs)
	}
	if rec, _ := store.GetGitPushWebhook(ctx, "acme", "rill"); rec != nil {
		t.Errorf("a hook was made on rill, which is off")
	}

	hooks.ops = nil
	hooks.hooks["transformations"][1].Active = false
	if err := w.EnsureOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if want := []string{"activate transformations 100"}; !slices.Equal(hooks.ops, want) {
		t.Errorf("a disabled hook: ops = %v, want %v", hooks.ops, want)
	}

	hooks.ops = nil
	hooks.hooks["transformations"] = hooks.hooks["transformations"][:1]
	if err := w.EnsureOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if want := []string{"create transformations 101"}; !slices.Equal(hooks.ops, want) {
		t.Errorf("a deleted hook: ops = %v, want %v", hooks.ops, want)
	}
	rec, _ := store.GetGitPushWebhook(ctx, "acme", "transformations")
	if rec.HookID != 101 || hooks.secrets[101] != rec.Secret {
		t.Errorf("record %+v after the hook was made again", rec)
	}

	// The address moves: the old hook goes, a new one is made.
	hooks.ops = nil
	w.URL = "http://workspace-api.stack.svc:8080/webhooks/gitea/push"
	if err := w.EnsureOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if want := []string{"delete transformations 101", "create transformations 102"}; !slices.Equal(hooks.ops, want) {
		t.Errorf("a new address: ops = %v, want %v", hooks.ops, want)
	}
}

// Without an address nothing is made and nothing is touched.
func TestGitPushWebhooks_OffWithoutAnAddress(t *testing.T) {
	hooks := newFakeHooks()
	w, _, _ := ensurerFor(hooks, true)
	w.URL = ""
	if err := w.EnsureOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	w.Run(context.Background(), 0)
	if len(hooks.ops) != 0 {
		t.Errorf("ops = %v", hooks.ops)
	}
}

// 0.101's hook, recorded at the route's base (one address for every
// repository), is replaced by one at the repository's own address.
func TestGitPushWebhooks_ReplacesTheOneAddressHooks(t *testing.T) {
	hooks := newFakeHooks()
	hooks.hooks["transformations"] = []workspace.RepoHook{{ID: 7, URL: hookURL, Active: true, Events: []string{"push"}, ContentType: "json"}}
	hooks.next = 100
	w, store, log := ensurerFor(hooks, false)
	ctx := context.Background()
	if err := store.SetGitPushWebhook(ctx, "acme", workspace.GitPushWebhook{Repo: "transformations", HookID: 7, URL: hookURL, Secret: "old"}); err != nil {
		t.Fatal(err)
	}
	if err := w.EnsureOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if want := []string{"delete transformations 7", "create transformations 100"}; !slices.Equal(hooks.ops[:2], want) {
		t.Fatalf("ops = %v, want %v first", hooks.ops, want)
	}
	if rec, _ := store.GetGitPushWebhook(ctx, "acme", "transformations"); rec.HookID != 100 || rec.URL != hookURL+"/transformations" {
		t.Errorf("record = %+v", rec)
	}
	if evs := log.Events(); evs[0].Action != "push_webhook.replace" || evs[0].ResourceName != "transformations" {
		t.Errorf("events = %+v", evs)
	}
}

// Deliveries refused for their signature (the secret was changed in Gitea)
// are counted per repository: five in a row are one denied audit event and
// wake the loop, which replaces that repository's hook; both at most once an
// hour per repository. A signed delivery ends the run.
func TestGitPushWebhooks_ReplacesAHookWhoseSignatureKeepsFailing(t *testing.T) {
	hooks := newFakeHooks()
	w, store, log := ensurerFor(hooks, false)
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	watch := workspace.NewGitPushSignatureWatch("acme", w.Auditor)
	watch.Now = func() time.Time { return now }
	w.Watch = watch
	if err := w.EnsureOnce(ctx); err != nil {
		t.Fatal(err)
	}
	git := newFakeGit()
	c := git.line("", 3)
	r := &workspace.GitPushReceiver{
		Workspaces:  w.Workspaces,
		Credentials: w.Credentials,
		NewClient:   func(string, string, string) workspace.RepoPushHistoryClient { return git },
		Store:       store, Owner: "fairtier-admin", Slug: "acme", Watch: watch,
	}
	refuse := func(n int) {
		t.Helper()
		for range n {
			if err := r.Receive(ctx, pushTo(t, "changed-in-gitea", "transformations", "refs/heads/main", c[0], c[1], "alice")); !errors.Is(err, workspace.ErrGitPushUnauthenticated) {
				t.Fatalf("err = %v", err)
			}
		}
	}
	refusals := func() int {
		n := 0
		for _, ev := range log.Events() {
			if ev.Action == "push_webhook.signature_refused" {
				n++
				if ev.Outcome != workspace.AuditDenied || ev.ResourceName != "transformations" || ev.Category != workspace.AuditSystem {
					t.Errorf("event %+v", ev)
				}
			}
		}
		return n
	}
	woken := func() bool {
		select {
		case <-watch.Wake():
			return true
		default:
			return false
		}
	}

	// Four, a signed one, four: no run of five.
	refuse(4)
	rec, _ := store.GetGitPushWebhook(ctx, "acme", "transformations")
	if err := r.Receive(ctx, pushTo(t, rec.Secret, "transformations", "refs/heads/main", c[0], c[1], "alice")); err != nil {
		t.Fatal(err)
	}
	refuse(4)
	if refusals() != 0 || woken() {
		t.Fatal("a run broken by a signed delivery counted as five")
	}
	refuse(1)
	if refusals() != 1 || !woken() {
		t.Fatalf("five in a row: %d events, want one, and the loop woken", refusals())
	}
	hooks.ops = nil
	if err := w.EnsureOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if want := []string{"delete transformations 1", "create transformations 3"}; !slices.Equal(hooks.ops, want) {
		t.Fatalf("ops = %v, want %v", hooks.ops, want)
	}
	again, _ := store.GetGitPushWebhook(ctx, "acme", "transformations")
	if again.HookID != 3 || again.Secret == rec.Secret {
		t.Errorf("record = %+v", again)
	}

	// Within the hour: counted, but no event and no replacement.
	refuse(10)
	hooks.ops = nil
	if err := w.EnsureOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if refusals() != 1 || woken() || len(hooks.ops) != 0 {
		t.Errorf("within the hour: %d events, ops %v", refusals(), hooks.ops)
	}
	// An hour on, the next refusal is both again.
	now = now.Add(time.Hour)
	refuse(1)
	if refusals() != 2 || !woken() {
		t.Errorf("an hour on: %d events", refusals())
	}
	if err := w.EnsureOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if rec, _ := store.GetGitPushWebhook(ctx, "acme", "transformations"); rec.HookID != 4 {
		t.Errorf("record = %+v, want the hook made again", rec)
	}
}

// However fast refusals come, the loop is woken at most once an hour per
// repository, also for one it skips (a rill turned off keeps its record).
func TestGitPushWebhooks_RefusalsWakeTheLoopOnceAnHour(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	store := &workspace.MemoryGitPushStore{}
	if err := store.SetGitPushWebhook(context.Background(), "acme", workspace.GitPushWebhook{Repo: "rill", HookID: 5, URL: hookURL + "/rill", Secret: "kept"}); err != nil {
		t.Fatal(err)
	}
	watch := workspace.NewGitPushSignatureWatch("acme", nil)
	watch.Now = func() time.Time { return now }
	git := newFakeGit()
	c := git.line("", 2)
	r := &workspace.GitPushReceiver{
		Workspaces:  &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme", OnVM: true, CustomerDomain: "acme.example.test"}},
		Credentials: &workspace.StaticBoxCredentials{Slug: "acme", GitUsername: "workspace-api", GitToken: "t"},
		NewClient:   func(string, string, string) workspace.RepoPushHistoryClient { return git },
		Store:       store, Owner: "fairtier-admin", Slug: "acme", Watch: watch,
	}
	wakes := 0
	for range 50 {
		_ = r.Receive(context.Background(), pushTo(t, "guess", "rill", "refs/heads/main", c[0], c[1], "mallory"))
		select {
		case <-watch.Wake():
			wakes++
		default:
		}
	}
	if wakes != 1 {
		t.Errorf("50 refusals woke the loop %d times, want once", wakes)
	}
}
