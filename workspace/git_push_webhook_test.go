package workspace_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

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
		if len(hs) != 1 || hs[0].ID != rec.HookID || hs[0].URL != hookURL || hooks.secrets[rec.HookID] != rec.Secret || rec.URL != hookURL {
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
// knows: it is replaced. A disabled hook is enabled again; a deleted one is
// made again; a missing repository and a rill the workspace does not run
// are left alone.
func TestGitPushWebhooks_RepairsWhatIsNotTheRecords(t *testing.T) {
	hooks := newFakeHooks()
	hooks.missing["pipelines"] = true
	// Someone else's hook at another address stays.
	hooks.hooks["transformations"] = []workspace.RepoHook{
		{ID: 90, URL: "https://ci.example.test/hook", Active: true, Events: []string{"push"}},
		{ID: 91, URL: hookURL, Active: true, Events: []string{"push"}, ContentType: "json"},
	}
	hooks.next = 100
	w, store, log := ensurerFor(hooks, false)
	ctx := context.Background()
	if err := w.EnsureOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if want := []string{"delete transformations 91", "create transformations 100"}; !slices.Equal(hooks.ops, want) {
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
