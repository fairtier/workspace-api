package gitea_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/gitea"
	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/workspace"
)

// The push webhooks against a real Gitea (scripts/gitea-push-webhook-soak.sh
// boots one; without GITEA_PUSH_SOAK_URL the test skips): the workspace's
// user, an admin collaborator and not a site admin, makes the hook; a
// writer's pushes arrive signed and are stored commit by commit with the
// writer as pusher, past the payload's five; missed deliveries are filled
// from the activity feed, and once the writer hides their activity the
// filled commits have no pusher; a deleted hook is made again with a new
// secret that the deliveries are then signed with.
func TestGiteaPushWebhookSoak(t *testing.T) {
	base := os.Getenv("GITEA_PUSH_SOAK_URL")
	if base == "" {
		t.Skip("GITEA_PUSH_SOAK_URL not set (run scripts/gitea-push-webhook-soak.sh)")
	}
	token, pusherToken := os.Getenv("GITEA_PUSH_SOAK_TOKEN"), os.Getenv("GITEA_PUSH_SOAK_PUSHER_TOKEN")
	hookURL, listen := os.Getenv("GITEA_PUSH_SOAK_HOOK_URL"), os.Getenv("GITEA_PUSH_SOAK_LISTEN")
	const repo = "transformations"
	ctx := context.Background()

	ws := workspace.Workspace{Slug: "soak", OnVM: true, CustomerDomain: "soak.invalid", GiteaURL: base}
	creds := &workspace.StaticBoxCredentials{Slug: "soak", GitUsername: "workspace-api", GitToken: token}
	store := &workspace.MemoryGitPushStore{}
	hooks := &workspace.GitPushWebhooks{
		Workspaces: &workspace.StaticResolver{Workspace: ws}, Credentials: creds, NewClient: gitea.NewHookClient,
		Store: store, URL: hookURL, Slug: "soak",
	}
	receiver := &workspace.GitPushReceiver{
		Workspaces: &workspace.StaticResolver{Workspace: ws}, Credentials: creds, NewClient: gitea.NewPushHistoryClient,
		Store: store, Owner: gitea.Owner, Slug: "soak",
	}
	deliveries := make(chan int, 64)
	handler := server.GitPushWebhookHandler(nil, receiver)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /webhooks/gitea/push", func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
		handler(rec, r)
		deliveries <- rec.code
	})
	var srv *http.Server
	up := func() {
		l, err := net.Listen("tcp", listen)
		if err != nil {
			t.Fatal(err)
		}
		srv = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		go func() { _ = srv.Serve(l) }()
	}
	down := func() { _ = srv.Close() }
	up()
	t.Cleanup(down)

	if err := hooks.EnsureOnce(ctx); err != nil {
		t.Fatalf("ensure as an admin collaborator: %v", err)
	}
	rec, _ := store.GetGitPushWebhook(ctx, "soak", repo)
	if rec == nil {
		t.Fatal("no webhook recorded")
	}

	wc := clone(t, base, pusherToken, repo)
	wait := func(want int) {
		t.Helper()
		select {
		case code := <-deliveries:
			if code != want {
				t.Fatalf("delivery answered %d, want %d", code, want)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("no delivery within 30s")
		}
	}

	// Seven commits whose author claims to be someone else.
	before := git(t, wc, "rev-parse", "HEAD")
	var seven []string
	for i := range 7 {
		seven = append(seven, commit(t, wc, fmt.Sprintf("f%d", i)))
	}
	git(t, wc, "push", "-q", "origin", "main")
	wait(http.StatusNoContent)
	rows := rowsAfter(store, before)
	if got := shas(rows); !slices.Equal(got, reversed(seven)) {
		t.Fatalf("stored %d commits %v, want all seven", len(got), got)
	}
	for _, r := range rows {
		if r.PusherLogin != "alice" || r.Source != workspace.GitPushFromWebhook || !r.DefaultBranch {
			t.Errorf("row %+v", r)
		}
	}

	// A new branch brought what main does not have, never main's history
	// (here the repository's first commit, pushed before the webhook).
	git(t, wc, "checkout", "-q", "-b", "feature")
	own := commit(t, wc, "feature-1")
	git(t, wc, "push", "-q", "origin", "feature")
	wait(http.StatusNoContent)
	var onFeature []string
	for _, r := range store.Rows() {
		if r.Ref == "refs/heads/feature" {
			onFeature = append(onFeature, r.SHA)
		}
	}
	if !slices.Equal(onFeature, []string{own}) {
		t.Errorf("a new branch stored %v, want only its own commit", onFeature)
	}
	git(t, wc, "checkout", "-q", "main")

	// Missed deliveries, filled from the feed at the next one.
	down()
	missed := []string{commit(t, wc, "m1"), commit(t, wc, "m2")}
	git(t, wc, "push", "-q", "origin", "main")
	time.Sleep(3 * time.Second) // Gitea's attempt fails and is not retried.
	up()
	next := commit(t, wc, "n1")
	git(t, wc, "push", "-q", "origin", "main")
	wait(http.StatusNoContent)
	by := byCommit(store)
	for _, s := range missed {
		if r := by[s]; r.PusherLogin != "alice" || r.Source != workspace.GitPushFromFeed {
			t.Errorf("missed commit %s: %+v", s[:8], r)
		}
	}
	if r := by[next]; r.PusherLogin != "alice" || r.Source != workspace.GitPushFromWebhook {
		t.Errorf("delivered commit: %+v", r)
	}

	// The writer hides their activity: the feed no longer names them.
	if err := patchSettings(base, pusherToken, `{"hide_activity":true}`); err != nil {
		t.Fatal(err)
	}
	down()
	hidden := commit(t, wc, "h1")
	git(t, wc, "push", "-q", "origin", "main")
	time.Sleep(3 * time.Second)
	up()
	commit(t, wc, "h2")
	git(t, wc, "push", "-q", "origin", "main")
	wait(http.StatusNoContent)
	if r, ok := byCommit(store)[hidden]; !ok || r.PusherLogin != "" || r.Source != workspace.GitPushFromFeed {
		t.Errorf("a missed commit by a hidden user: %+v (stored %v), want it unverified", r, ok)
	}

	// A deleted hook is made again, with a new secret the next push is
	// signed with.
	if err := gitea.NewHookClient(base, "workspace-api", token).DeleteHook(ctx, repo, rec.HookID); err != nil {
		t.Fatal(err)
	}
	if err := hooks.EnsureOnce(ctx); err != nil {
		t.Fatal(err)
	}
	again, _ := store.GetGitPushWebhook(ctx, "soak", repo)
	if again.HookID == rec.HookID || again.Secret == rec.Secret {
		t.Fatalf("the hook was not made again: %+v", again)
	}
	last := commit(t, wc, "r1")
	git(t, wc, "push", "-q", "origin", "main")
	wait(http.StatusNoContent)
	if r := byCommit(store)[last]; r.PusherLogin != "alice" || r.Source != workspace.GitPushFromWebhook {
		t.Errorf("after the hook was made again: %+v", r)
	}
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.code = code
	s.ResponseWriter.WriteHeader(code)
}

func clone(t *testing.T, base, token, repo string) string {
	t.Helper()
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword("alice", token)
	u.Path = "/" + gitea.Owner + "/" + repo + ".git"
	dir := filepath.Join(t.TempDir(), "wc")
	git(t, "", "clone", "-q", u.String(), dir)
	// The author is a claim: anyone can write any name here.
	git(t, dir, "config", "user.name", "Mallory")
	git(t, dir, "config", "user.email", "mallory@soak.invalid")
	return dir
}

func git(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args[0], err, out)
	}
	return strings.TrimSpace(string(out))
}

func commit(t *testing.T, dir, name string) string {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(name+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "add", name)
	git(t, dir, "commit", "-q", "-m", name)
	return git(t, dir, "rev-parse", "HEAD")
}

func patchSettings(base, token, body string) error {
	req, err := http.NewRequest(http.MethodPatch, base+"/api/v1/user/settings", strings.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "token "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return errors.New(resp.Status)
	}
	return nil
}

func rowsAfter(store *workspace.MemoryGitPushStore, before string) []workspace.GitPush {
	var out []workspace.GitPush
	for _, r := range store.Rows() {
		if r.Before == before {
			out = append(out, r)
		}
	}
	return out
}

func byCommit(store *workspace.MemoryGitPushStore) map[string]workspace.GitPush {
	out := map[string]workspace.GitPush{}
	for _, r := range store.Rows() {
		out[r.SHA] = r
	}
	return out
}

func shas(rows []workspace.GitPush) []string {
	var out []string
	for _, r := range rows {
		out = append(out, r.SHA)
	}
	return out
}

func reversed(s []string) []string {
	out := slices.Clone(s)
	slices.Reverse(out)
	return out
}
