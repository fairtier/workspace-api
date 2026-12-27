package gitea_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/gitea"
	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/workspace"
)

// The push webhooks against a real Gitea (scripts/gitea-push-webhook-soak.sh
// boots one; without GITEA_PUSH_SOAK_URL the test skips): the workspace's
// user, an admin collaborator and not a site admin, replaces 0.101's hook at
// the route's base with one at the repository's own address; a writer's
// pushes arrive signed and are stored commit by commit with the writer as
// pusher, past the payload's five; missed deliveries are filled from the
// activity feed, and once the writer hides their activity the filled
// commits have no pusher; a deleted hook is made again with a new secret
// that the deliveries are then signed with; a push repeated after it was
// undone, and an old delivery sent again after the prune, leave no false
// gap; a secret the repository's admin changes gets the deliveries refused
// until, five in a row, the loop replaces the hook; and the first push to
// an empty repository, to a branch that is not the configured default, is
// stored whole.
func TestGiteaPushWebhookSoak(t *testing.T) {
	base := os.Getenv("GITEA_PUSH_SOAK_URL")
	if base == "" {
		t.Skip("GITEA_PUSH_SOAK_URL not set (run scripts/gitea-push-webhook-soak.sh)")
	}
	token, pusherToken := os.Getenv("GITEA_PUSH_SOAK_TOKEN"), os.Getenv("GITEA_PUSH_SOAK_PUSHER_TOKEN")
	secondToken := os.Getenv("GITEA_PUSH_SOAK_SECOND_TOKEN")
	adminPassword := os.Getenv("GITEA_PUSH_SOAK_ADMIN_PASSWORD")
	hookURL, listen := os.Getenv("GITEA_PUSH_SOAK_HOOK_URL"), os.Getenv("GITEA_PUSH_SOAK_LISTEN")
	const repo = "transformations"
	ctx := context.Background()

	ws := workspace.Workspace{Slug: "soak", OnVM: true, CustomerDomain: "soak.invalid", GiteaURL: base}
	creds := &workspace.StaticBoxCredentials{Slug: "soak", GitUsername: "workspace-api", GitToken: token}
	store := &workspace.MemoryGitPushStore{}
	audit := &workspace.MemoryAuditLog{}
	auditor := &workspace.Auditor{Log: audit}
	watch := workspace.NewGitPushSignatureWatch("soak", auditor)
	hooks := &workspace.GitPushWebhooks{
		Workspaces: &workspace.StaticResolver{Workspace: ws}, Credentials: creds, NewClient: gitea.NewHookClient,
		Store: store, URL: hookURL, Slug: "soak", Auditor: auditor, Watch: watch,
	}
	receiver := &workspace.GitPushReceiver{
		Workspaces: &workspace.StaticResolver{Workspace: ws}, Credentials: creds, NewClient: gitea.NewPushHistoryClient,
		Store: store, Owner: gitea.Owner, Slug: "soak", Watch: watch,
	}
	deliveries := make(chan int, 64)
	var captures []captured
	var capMu sync.Mutex
	handler := server.GitPushWebhookHandler(nil, receiver)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /webhooks/gitea/push/{repo}", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		capMu.Lock()
		captures = append(captures, captured{r.URL.Path, r.Header.Clone(), body})
		capMu.Unlock()
		r.Body = io.NopCloser(bytes.NewReader(body))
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

	// 0.101's hook: one address for every repository, recorded.
	hookClient := gitea.NewHookClient(base, "workspace-api", token)
	legacy, err := hookClient.CreatePushHook(ctx, repo, hookURL, "legacy-secret")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetGitPushWebhook(ctx, "soak", workspace.GitPushWebhook{Repo: repo, HookID: legacy, URL: hookURL, Secret: "legacy-secret"}); err != nil {
		t.Fatal(err)
	}
	// The repair loop, as the workspace runs it: its interval is long, so
	// it acts here only at its start and when the watch wakes it.
	loopCtx, stopLoop := context.WithCancel(ctx)
	t.Cleanup(stopLoop)
	go hooks.Run(loopCtx, time.Hour)
	rec := waitRecord(t, store, repo, func(w *workspace.GitPushWebhook) bool { return w.HookID != legacy })
	if hs, err := hookClient.ListHooks(ctx, repo); err != nil || len(hs) != 1 || hs[0].ID != rec.HookID || hs[0].URL != hookURL+"/"+repo {
		t.Fatalf("after the upgrade: hooks %+v (%v), want one, at the repository's own address", hs, err)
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
		if got := pushLogins(t, store, repo, s); !slices.Equal(got, []string{"alice@feed"}) {
			t.Errorf("missed commit %s: pushes %v, want the feed's one", s[:8], got)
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

	// A push repeated after it was undone (A→B by alice, B→A by force,
	// A→B again by bob) is a push of its own, attributed to bob beside
	// alice, and the ref's last push: the next one is no gap.
	feedRows := countFeed(store)
	a := git(t, wc, "rev-parse", "HEAD")
	b := commit(t, wc, "rep1")
	git(t, wc, "push", "-q", "origin", "main")
	wait(http.StatusNoContent)
	bc := clone(t, base, secondToken, repo)
	git(t, wc, "reset", "-q", "--hard", a)
	git(t, wc, "push", "-q", "-f", "origin", "main")
	wait(http.StatusNoContent)
	git(t, bc, "push", "-q", "origin", b+":refs/heads/main")
	wait(http.StatusNoContent)
	git(t, wc, "pull", "-q", "--ff-only", "origin", "main")
	if h, _, _ := store.GitPushHead(ctx, "soak", repo, "refs/heads/main"); h.Before != a || h.After != b {
		t.Errorf("head after the repeat = %+v, want %s..%s", h, a[:8], b[:8])
	}
	if got := pushLogins(t, store, repo, b); !slices.Equal(got, []string{"alice@webhook", "bob@webhook"}) {
		t.Errorf("the repeated push's commit: pushes %v, want alice's and bob's", got)
	}
	bRef := workspace.GitCommitRef{Repo: repo, SHA: b}
	if p, _ := store.GitPushers(ctx, "soak", []workspace.GitCommitRef{bRef}); p[bRef].Login != "alice" || !p[bRef].Final {
		t.Errorf("the repeated push's commit: pusher %+v, want alice's, final", p[bRef])
	}

	// The commit lookup the compare falls back on: Gitea answers a commit
	// it does not have with a 404, which is no error.
	history := gitea.NewPushHistoryClient(base, "workspace-api", token)
	if ok, err := history.CommitExists(ctx, repo, b); !ok || err != nil {
		t.Errorf("CommitExists(a commit it has) = %v, %v", ok, err)
	}
	if ok, err := history.CommitExists(ctx, repo, strings.Repeat("e", 40)); ok || err != nil {
		t.Errorf("CommitExists(a commit it lacks) = %v, %v, want false and no error", ok, err)
	}
	commit(t, wc, "rep2")
	git(t, wc, "push", "-q", "origin", "main")
	wait(http.StatusNoContent)
	if n := countFeed(store); n != feedRows {
		t.Errorf("a repeated push made a false gap: %d feed rows, want %d", n, feedRows)
	}

	// An old delivery sent again (Gitea's Resend: the same body, signed
	// again with the hook's secret) after the retention sweep pruned its
	// rows is older than the head: no row, no gap, the head stays.
	capMu.Lock()
	old := captures[len(captures)-4] // A→B, the first time
	capMu.Unlock()
	store.Prune(time.Now().Add(time.Hour))
	headBefore, _, _ := store.GitPushHead(ctx, "soak", repo, "refs/heads/main")
	if code := resend(t, listen, old.path, old.header, old.body); code != http.StatusNoContent {
		t.Fatalf("the resend answered %d", code)
	}
	<-deliveries
	if rows := store.Rows(); len(rows) != 0 {
		t.Errorf("the resend after the prune stored %+v", rows)
	}
	if evs := store.Events(); len(evs) != 0 {
		t.Errorf("the resend after the prune stored events %+v", evs)
	}
	if h, _, _ := store.GitPushHead(ctx, "soak", repo, "refs/heads/main"); h != headBefore {
		t.Errorf("the resend moved the head: %+v, was %+v", h, headBefore)
	}
	fresh := commit(t, wc, "after-resend")
	git(t, wc, "push", "-q", "origin", "main")
	wait(http.StatusNoContent)
	if got := shas(store.Rows()); !slices.Equal(got, []string{fresh}) || countFeed(store) != 0 {
		t.Errorf("after the resend: stored %v, want only the new push and no gap", got)
	}

	// The undo's delivery missed: alice A→B, B→A (missed), bob A→B. bob's
	// is no Resend of the head, though its range is the head's.
	a2 := git(t, wc, "rev-parse", "HEAD")
	b2 := commit(t, wc, "undo-missed")
	git(t, wc, "push", "-q", "origin", "main")
	wait(http.StatusNoContent)
	git(t, bc, "fetch", "-q", "origin")
	down()
	git(t, wc, "reset", "-q", "--hard", a2)
	git(t, wc, "push", "-q", "-f", "origin", "main")
	time.Sleep(3 * time.Second)
	up()
	git(t, bc, "push", "-q", "origin", b2+":refs/heads/main")
	wait(http.StatusNoContent)
	git(t, wc, "pull", "-q", "--ff-only", "origin", "main")
	if got := pushLogins(t, store, repo, b2); !slices.Equal(got, []string{"alice@webhook", "bob@webhook"}) {
		t.Errorf("a repeat after a missed undo: pushes %v, want alice's and bob's", got)
	}

	// The repository's admin changes the hook's secret in Gitea: every
	// delivery is refused. Five in a row are one denied event, and the loop
	// replaces the hook; the pushes refused meanwhile are filled in from the
	// feed at the next delivery (unverified: alice hides her activity).
	rec, _ = store.GetGitPushWebhook(ctx, "soak", repo)
	if err := editHookSecret(base, gitea.Owner, adminPassword, repo, rec.HookID, hookURL+"/"+repo, "chosen-by-the-admin"); err != nil {
		t.Fatal(err)
	}
	var refused []string
	for i := range 5 {
		refused = append(refused, commit(t, wc, fmt.Sprintf("s%d", i)))
		git(t, wc, "push", "-q", "origin", "main")
		wait(http.StatusUnauthorized)
	}
	replacedRec := waitRecord(t, store, repo, func(w *workspace.GitPushWebhook) bool { return w.HookID != rec.HookID })
	if hs, err := hookClient.ListHooks(ctx, repo); err != nil || len(hs) != 1 || hs[0].ID != replacedRec.HookID {
		t.Errorf("after the replacement: hooks %+v (%v)", hs, err)
	}
	var signatureEvents int
	for _, ev := range audit.Events() {
		if ev.Action == "push_webhook.signature_refused" && ev.ResourceName == repo && ev.Outcome == workspace.AuditDenied {
			signatureEvents++
		}
	}
	if signatureEvents != 1 {
		t.Errorf("%d signature_refused events, want one", signatureEvents)
	}
	signed := commit(t, wc, "s-signed")
	git(t, wc, "push", "-q", "origin", "main")
	wait(http.StatusNoContent)
	by = byCommit(store)
	if r := by[signed]; r.PusherLogin != "alice" || r.Source != workspace.GitPushFromWebhook {
		t.Errorf("after the replacement: %+v", r)
	}
	for _, s := range refused {
		if r, ok := by[s]; !ok || r.Source != workspace.GitPushFromFeed {
			t.Errorf("a refused push's commit %s: %+v (stored %v), want it filled in from the feed", s[:8], r, ok)
		}
	}

	// The first push to an empty repository, to a branch that is not the
	// default it was made with (Gitea makes it the default), is stored
	// whole.
	const empty = "pipelines"
	if err := hooks.EnsureOnce(ctx); err != nil {
		t.Fatal(err)
	}
	ec := initEmpty(t, base, pusherToken, empty)
	first := []string{commit(t, ec, "e1"), commit(t, ec, "e2")}
	git(t, ec, "push", "-q", "origin", "feature")
	wait(http.StatusNoContent)
	var onEmpty []string
	for _, r := range store.Rows() {
		if r.Repo == empty {
			onEmpty = append(onEmpty, r.SHA)
			if r.Ref != "refs/heads/feature" || r.PusherLogin != "alice" || r.Source != workspace.GitPushFromWebhook {
				t.Errorf("empty repository row %+v", r)
			}
		}
	}
	if !slices.Equal(onEmpty, reversed(first)) {
		t.Errorf("the first push to an empty repository stored %v, want %v", onEmpty, reversed(first))
	}
}

type captured = struct {
	path   string
	header http.Header
	body   []byte
}

// pushLogins is every push of one commit, as login@source.
func pushLogins(t *testing.T, store *workspace.MemoryGitPushStore, repo, sha string) []string {
	t.Helper()
	ref := workspace.GitCommitRef{Repo: repo, SHA: sha}
	p, err := store.GitPushers(context.Background(), "soak", []workspace.GitCommitRef{ref})
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, ps := range p[ref].Pushes {
		out = append(out, ps.Login+"@"+ps.Source)
	}
	return out
}

// waitRecord waits for repo's webhook record to satisfy ok.
func waitRecord(t *testing.T, store *workspace.MemoryGitPushStore, repo string, ok func(*workspace.GitPushWebhook) bool) *workspace.GitPushWebhook {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if rec, _ := store.GetGitPushWebhook(context.Background(), "soak", repo); rec != nil && ok(rec) {
			return rec
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("the webhook record of %s did not change within 30s", repo)
	return nil
}

func countFeed(store *workspace.MemoryGitPushStore) int {
	n := 0
	for _, r := range store.Rows() {
		if r.Source == workspace.GitPushFromFeed {
			n++
		}
	}
	return n
}

// resend posts a captured delivery to the listener again, as Gitea's
// Resend does: the same body and headers.
func resend(t *testing.T, listen, path string, header http.Header, body []byte) int {
	t.Helper()
	_, port, err := net.SplitHostPort(listen)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, "http://127.0.0.1:"+port+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"Content-Type", "X-Gitea-Event", "X-Gitea-Signature", "X-Gitea-Delivery"} {
		req.Header.Set(k, header.Get(k))
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

// editHookSecret changes a hook's secret as the repository's admin, through
// Gitea's settings page: its API's edit leaves a secret as it was.
func editHookSecret(base, login, password, repo string, id int64, hookURL, secret string) error {
	jar, err := cookiejar.New(nil)
	if err != nil {
		return err
	}
	c := &http.Client{Jar: jar, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	post := func(path string, form url.Values) error {
		resp, err := c.PostForm(base+path, form)
		if err != nil {
			return err
		}
		_ = resp.Body.Close()
		// Both answer a success with a redirect.
		if resp.StatusCode != http.StatusSeeOther {
			return fmt.Errorf("POST %s: %s", path, resp.Status)
		}
		return nil
	}
	if err := post("/user/login", url.Values{"user_name": {login}, "password": {password}}); err != nil {
		return err
	}
	return post(fmt.Sprintf("/%s/%s/settings/hooks/gitea/%d", gitea.Owner, repo, id), url.Values{
		"payload_url": {hookURL}, "http_method": {"POST"}, "content_type": {"1"}, "secret": {secret},
		"events": {"push_only"}, "active": {"on"}, "branch_filter": {"*"},
	})
}

// initEmpty is a new working copy on branch feature, its origin the empty
// repository.
func initEmpty(t *testing.T, base, token, repo string) string {
	t.Helper()
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword("alice", token)
	u.Path = "/" + gitea.Owner + "/" + repo + ".git"
	dir := filepath.Join(t.TempDir(), "empty")
	git(t, "", "init", "-q", "-b", "feature", dir)
	git(t, dir, "remote", "add", "origin", u.String())
	git(t, dir, "config", "user.name", "Mallory")
	git(t, dir, "config", "user.email", "mallory@soak.invalid")
	return dir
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
