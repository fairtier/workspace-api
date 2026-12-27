package workspace_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

const zeroSHA = "0000000000000000000000000000000000000000"

// fakeGit is a repository's commit graph as the commits API walks it, and
// its activity feed.
type fakeGit struct {
	seq     map[string]int
	parents map[string][]string
	feed    []workspace.RepoActivity
	refs    map[string]string
	calls   int
	failAt  int
	// failBase fails every listing whose not is it (a commit gc took).
	failBase string
}

func newFakeGit() *fakeGit {
	return &fakeGit{seq: map[string]int{}, parents: map[string][]string{}, refs: map[string]string{}}
}

// commit adds a commit on parents and returns its sha.
func (g *fakeGit) commit(parents ...string) string {
	n := len(g.seq) + 1
	sum := sha1.Sum(fmt.Appendf(nil, "commit %d", n))
	s := hex.EncodeToString(sum[:])
	g.seq[s] = n
	g.parents[s] = parents
	return s
}

// line adds n commits in a row on parent and returns them oldest first.
func (g *fakeGit) line(parent string, n int) []string {
	var out []string
	for range n {
		var p []string
		if parent != "" {
			p = []string{parent}
		}
		parent = g.commit(p...)
		out = append(out, parent)
	}
	return out
}

func (g *fakeGit) reach(head string) map[string]bool {
	seen := map[string]bool{}
	if s, ok := g.refs[head]; ok {
		head = s
	}
	stack := []string{head}
	for len(stack) > 0 {
		s := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		stack = append(stack, g.parents[s]...)
	}
	return seen
}

func (g *fakeGit) ListCommitRange(_ context.Context, _, head, base string, page, limit int) ([]string, bool, error) {
	g.calls++
	if g.failAt != 0 && g.calls >= g.failAt {
		return nil, false, errors.New("gitea down")
	}
	if g.failBase != "" && base == g.failBase {
		return nil, false, errors.New("unknown revision")
	}
	in := g.reach(head)
	if base != "" {
		for s := range g.reach(base) {
			delete(in, s)
		}
	}
	all := make([]string, 0, len(in))
	for s := range in {
		all = append(all, s)
	}
	sort.Slice(all, func(i, j int) bool { return g.seq[all[i]] > g.seq[all[j]] })
	from := (page - 1) * limit
	if from >= len(all) {
		return nil, false, nil
	}
	to := min(from+limit, len(all))
	return all[from:to], to < len(all), nil
}

func (g *fakeGit) BranchExists(_ context.Context, _, branch string) (bool, error) {
	_, ok := g.refs["refs/heads/"+branch]
	return ok, nil
}

func (g *fakeGit) ListRepoActivity(_ context.Context, _ string, page, limit int) ([]workspace.RepoActivity, error) {
	from := (page - 1) * limit
	if from >= len(g.feed) {
		return nil, nil
	}
	return g.feed[from:min(from+limit, len(g.feed))], nil
}

// pushTo is what a push of after over before to ref by login delivers,
// signed with secret.
func pushTo(t *testing.T, secret, repo, ref, before, after, login string) workspace.GitPushDelivery {
	t.Helper()
	return pushWith(t, secret, repo, ref, before, after, login, "main")
}

// pushWith is pushTo with the default branch the payload names.
func pushWith(t *testing.T, secret, repo, ref, before, after, login, defaultBranch string) workspace.GitPushDelivery {
	t.Helper()
	p := map[string]any{
		"ref": ref, "before": before, "after": after,
		"pusher": map[string]any{"id": 7, "login": login},
		// The payload's own list is cut to five; the receiver never reads it.
		"commits": []map[string]any{{"id": after}},
		"repository": map[string]any{
			"name": repo, "default_branch": defaultBranch, "owner": map[string]any{"login": "fairtier-admin"},
		},
	}
	body, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return workspace.GitPushDelivery{Repo: repo, ID: "d-" + after[:8], Signature: hex.EncodeToString(mac.Sum(nil)), Body: body}
}

func receiverFor(t *testing.T, git *fakeGit) (*workspace.GitPushReceiver, *workspace.MemoryGitPushStore) {
	t.Helper()
	store := &workspace.MemoryGitPushStore{}
	if err := store.SetGitPushWebhook(context.Background(), "acme", workspace.GitPushWebhook{Repo: "transformations", HookID: 3, URL: "http://workspace-api:8080/webhooks/gitea/push", Secret: "s3cret"}); err != nil {
		t.Fatal(err)
	}
	return &workspace.GitPushReceiver{
		Workspaces:  &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme", OnVM: true, CustomerDomain: "acme.example.test"}},
		Credentials: &workspace.StaticBoxCredentials{Slug: "acme", GitUsername: "workspace-api", GitToken: "t"},
		NewClient:   func(string, string, string) workspace.RepoPushHistoryClient { return git },
		Store:       store, Owner: "fairtier-admin", Slug: "acme",
	}, store
}

func shasOf(rows []workspace.GitPush) []string {
	var out []string
	for _, r := range rows {
		out = append(out, r.SHA)
	}
	return out
}

func newestFirst(shas []string) []string {
	out := slices.Clone(shas)
	slices.Reverse(out)
	return out
}

// A signed push is stored commit by commit, the whole range listed through
// the commits API (not the payload's five), with the account that pushed.
// The same delivery again stores nothing more.
func TestGitPush_StoresTheWholeRangeWithThePusher(t *testing.T) {
	git := newFakeGit()
	base := git.line("", 1)[0]
	pushed := git.line(base, 7)
	r, store := receiverFor(t, git)
	ctx := context.Background()
	d := pushTo(t, "s3cret", "transformations", "refs/heads/main", base, pushed[6], "alice")
	if err := r.Receive(ctx, d); err != nil {
		t.Fatal(err)
	}
	rows := store.Rows()
	if got, want := shasOf(rows), newestFirst(pushed); !slices.Equal(got, want) {
		t.Fatalf("stored %v, want the seven pushed commits %v", got, want)
	}
	for _, row := range rows {
		if row.PusherLogin != "alice" || row.PusherID != 7 || row.Source != workspace.GitPushFromWebhook ||
			!row.DefaultBranch || row.Delivery != d.ID || row.Before != base || row.After != pushed[6] {
			t.Errorf("row = %+v", row)
		}
	}
	calls := git.calls
	if err := r.Receive(ctx, d); err != nil {
		t.Fatal(err)
	}
	if len(store.Rows()) != 7 || git.calls != calls {
		t.Errorf("a redelivery stored %d rows and listed again", len(store.Rows())-7)
	}
}

// Nothing is stored for a delivery no webhook of the workspace signed, or
// for a repository the workspace does not read.
func TestGitPush_RefusesWhatItDidNotSign(t *testing.T) {
	git := newFakeGit()
	c := git.line("", 2)
	r, store := receiverFor(t, git)
	ctx := context.Background()
	for name, d := range map[string]workspace.GitPushDelivery{
		"wrong secret":   pushTo(t, "guess", "transformations", "refs/heads/main", c[0], c[1], "alice"),
		"no record":      pushTo(t, "s3cret", "pipelines", "refs/heads/main", c[0], c[1], "alice"),
		"not ours":       pushTo(t, "s3cret", "other", "refs/heads/main", c[0], c[1], "alice"),
		"no signature":   {Repo: "transformations", Body: pushTo(t, "s3cret", "transformations", "refs/heads/main", c[0], c[1], "alice").Body},
		"not hex":        {Repo: "transformations", Signature: "zz", Body: pushTo(t, "s3cret", "transformations", "refs/heads/main", c[0], c[1], "alice").Body},
		"not json":       {Repo: "transformations", Signature: "00", Body: []byte("{")},
		"no repository":  {Signature: "00", Body: pushTo(t, "s3cret", "transformations", "refs/heads/main", c[0], c[1], "alice").Body},
		"body tampering": tamper(pushTo(t, "s3cret", "transformations", "refs/heads/main", c[0], c[1], "alice")),
	} {
		if err := r.Receive(ctx, d); !errors.Is(err, workspace.ErrGitPushUnauthenticated) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
	// Signed, but not JSON, or a push to another repository than the
	// address names.
	signedJunk := pushTo(t, "s3cret", "transformations", "refs/heads/main", c[0], c[1], "alice")
	signedJunk.Body = []byte("{")
	signedJunk.Signature = sign("s3cret", signedJunk.Body)
	other := pushTo(t, "s3cret", "pipelines", "refs/heads/main", c[0], c[1], "alice")
	other.Repo, other.Signature = "transformations", sign("s3cret", other.Body)
	for name, d := range map[string]workspace.GitPushDelivery{"signed, not json": signedJunk, "signed, another repository": other} {
		if err := r.Receive(ctx, d); !errors.Is(err, workspace.ErrGitPushInvalid) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
	// Signed, but not a push to the workspace's repositories.
	r.Owner = "someone-else"
	if err := r.Receive(ctx, pushTo(t, "s3cret", "transformations", "refs/heads/main", c[0], c[1], "alice")); !errors.Is(err, workspace.ErrGitPushInvalid) {
		t.Errorf("another owner's repository: err = %v", err)
	}
	r.Owner = "fairtier-admin"
	if err := r.Receive(ctx, pushTo(t, "s3cret", "transformations", "refs/heads/main", "HEAD~1", c[1], "alice")); !errors.Is(err, workspace.ErrGitPushInvalid) {
		t.Errorf("a before that is not a commit: err = %v", err)
	}
	if n := len(store.Rows()); n != 0 {
		t.Errorf("%d rows stored", n)
	}
}

func sign(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func tamper(d workspace.GitPushDelivery) workspace.GitPushDelivery {
	d.Body = []byte(strings.Replace(string(d.Body), "alice", "bobby", 1))
	return d
}

// A new branch (before all zeros) brought what the default branch does not
// have, never the history under it: here main's history was pushed before
// the webhook existed and is in no record. A deleted one stores the push
// alone.
func TestGitPush_NewBranchWalksFromAfter(t *testing.T) {
	git := newFakeGit()
	root := git.line("", 3)
	git.refs["refs/heads/main"] = root[2]
	r, store := receiverFor(t, git)
	ctx := context.Background()
	feature := git.line(root[2], 2)
	if err := r.Receive(ctx, pushTo(t, "s3cret", "transformations", "refs/heads/feature", zeroSHA, feature[1], "bob")); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, row := range store.Rows() {
		if row.Ref == "refs/heads/feature" {
			got = append(got, row.SHA)
			if row.PusherLogin != "bob" || row.DefaultBranch {
				t.Errorf("row = %+v", row)
			}
		}
	}
	if want := newestFirst(feature); !slices.Equal(got, want) {
		t.Errorf("feature rows %v, want only its own two commits %v", got, want)
	}
	if err := r.Receive(ctx, pushTo(t, "s3cret", "transformations", "refs/heads/feature", feature[1], zeroSHA, "bob")); err != nil {
		t.Fatal(err)
	}
	rows := store.Rows()
	if last := rows[len(rows)-1]; last.SHA != "" || last.After != zeroSHA {
		t.Errorf("a deletion stored %+v", last)
	}
	// Made again after the deletion (which sends no push): not a gap.
	again := git.line(root[2], 1)
	if err := r.Receive(ctx, pushTo(t, "s3cret", "transformations", "refs/heads/feature", zeroSHA, again[0], "bob")); err != nil {
		t.Fatal(err)
	}
	for _, row := range store.Rows() {
		if row.Source == workspace.GitPushFromFeed {
			t.Errorf("a recreated branch was taken for a gap: %+v", row)
		}
	}
}

// A delivery whose before is not the ref's last stored after shows pushes
// were missed: their commits are stored too, attributed from the activity
// feed, and with no pusher where the feed hides the account.
func TestGitPush_FillsAGapFromTheFeed(t *testing.T) {
	git := newFakeGit()
	base := git.line("", 1)[0]
	r, store := receiverFor(t, git)
	ctx := context.Background()
	first := git.line(base, 1)
	if err := r.Receive(ctx, pushTo(t, "s3cret", "transformations", "refs/heads/main", base, first[0], "alice")); err != nil {
		t.Fatal(err)
	}
	// Missed: carol pushes three (her feed entry lists one, the range is in
	// its compare URL), then dave, whose activity is private, pushes two.
	carol := git.line(first[0], 3)
	dave := git.line(carol[2], 2)
	git.feed = []workspace.RepoActivity{
		{OpType: "commit_repo", RefName: "refs/heads/main", ActorID: 9, ActorLogin: "carol", Before: first[0], After: carol[2], Commits: []string{carol[2]}},
		{OpType: "commit_repo", RefName: "refs/heads/other", ActorID: 4, ActorLogin: "erin", Commits: []string{dave[1]}},
		{OpType: "create_repo", ActorLogin: "fairtier-admin"},
	}
	last := git.line(dave[1], 1)
	if err := r.Receive(ctx, pushTo(t, "s3cret", "transformations", "refs/heads/main", dave[1], last[0], "alice")); err != nil {
		t.Fatal(err)
	}
	by := map[string]workspace.GitPush{}
	for _, row := range store.Rows() {
		by[row.SHA] = row
	}
	for _, s := range carol {
		if row := by[s]; row.PusherLogin != "carol" || row.Source != workspace.GitPushFromFeed || row.Before != first[0] || row.After != carol[2] {
			t.Errorf("carol's commit %s: %+v", s[:8], row)
		}
	}
	for _, s := range dave {
		if row, ok := by[s]; !ok || row.PusherLogin != "" || row.Source != workspace.GitPushFromFeed {
			t.Errorf("dave's commit %s: %+v (want it stored, unverified)", s[:8], row)
		}
	}
	if row := by[last[0]]; row.PusherLogin != "alice" || row.Source != workspace.GitPushFromWebhook {
		t.Errorf("the delivered commit: %+v", row)
	}
	if h, _, _ := store.GitPushHead(ctx, "acme", "transformations", "refs/heads/main"); h.Before != dave[1] || h.After != last[0] {
		t.Errorf("head = %+v, want the delivery's", h)
	}
	pushers, err := store.GitPushers(ctx, "acme", []workspace.GitCommitRef{{Repo: "transformations", SHA: carol[0]}, {Repo: "transformations", SHA: dave[1]}})
	if err != nil {
		t.Fatal(err)
	}
	if p := pushers[workspace.GitCommitRef{Repo: "transformations", SHA: carol[0]}]; p.Login != "carol" || p.Source != "feed" {
		t.Errorf("carol's pusher = %+v", p)
	}
	if p := pushers[workspace.GitCommitRef{Repo: "transformations", SHA: dave[1]}]; p.Login != "" || p.Source != "feed" {
		t.Errorf("dave's pusher = %+v", p)
	}
}

// A store that fails stores nothing and says so; the next delivery to the
// ref finds the gap.
func TestGitPush_AFailureIsTheWorkspaces(t *testing.T) {
	git := newFakeGit()
	c := git.line("", 2)
	r, store := receiverFor(t, git)
	git.failAt = 1
	err := r.Receive(context.Background(), pushTo(t, "s3cret", "transformations", "refs/heads/main", c[0], c[1], "alice"))
	if err == nil || errors.Is(err, workspace.ErrGitPushUnauthenticated) || errors.Is(err, workspace.ErrGitPushInvalid) {
		t.Fatalf("err = %v", err)
	}
	if n := len(store.Rows()); n != 0 {
		t.Errorf("%d rows stored", n)
	}
}

// The trail is read with the pusher records as they are now: a git event
// written before its push was stored names its pusher once it is.
func TestFillGitPushers(t *testing.T) {
	store := &workspace.MemoryGitPushStore{}
	ctx := context.Background()
	sha := strings.Repeat("ab", 20)
	if err := store.RecordGitPushes(ctx, "acme", []workspace.GitPush{
		{Repo: "transformations", Ref: "refs/heads/feature", SHA: sha, PusherLogin: "bob", Source: "webhook"},
		{Repo: "transformations", Ref: "refs/heads/main", SHA: sha, DefaultBranch: true, PusherLogin: "alice", Source: "webhook"},
	}, workspace.GitPushHead{}); err != nil {
		t.Fatal(err)
	}
	git := workspace.AuditActor{Kind: workspace.AuditActorGit}
	events := []workspace.AuditEvent{
		{Actor: git, Commits: []string{sha}, Detail: workspace.AuditDetail{Files: []workspace.AuditFile{{Repo: "transformations"}}}},
		{Actor: git, Commits: []string{sha}, Detail: workspace.AuditDetail{Files: []workspace.AuditFile{{Repo: "pipelines"}}}},
		{Actor: workspace.AuditActor{Kind: workspace.AuditActorPerson}, Commits: []string{sha}, Detail: workspace.AuditDetail{Files: []workspace.AuditFile{{Repo: "transformations"}}}},
	}
	workspace.FillGitPushers(ctx, store, "acme", events)
	if d := events[0].Detail; d.Pusher != "alice" || d.PusherSource != "webhook" {
		t.Errorf("git event: pusher %q from %q, want alice (the default branch's push)", d.Pusher, d.PusherSource)
	}
	if d := events[1].Detail; d.Pusher != "" || d.PusherSource != "" {
		t.Errorf("another repository's commit: %+v", d)
	}
	if d := events[2].Detail; d.Pusher != "" {
		t.Errorf("a person's commit: %+v", d)
	}
	workspace.FillGitPushers(ctx, nil, "acme", events)
}

// A signed delivery that arrives after a gap filled its push in from the
// feed replaces the feed's rows, and is preferred over them.
func TestGitPush_ALateDeliveryReplacesTheFeed(t *testing.T) {
	git := newFakeGit()
	base := git.line("", 1)[0]
	r, store := receiverFor(t, git)
	ctx := context.Background()
	first := git.line(base, 1)
	if err := r.Receive(ctx, pushTo(t, "s3cret", "transformations", "refs/heads/main", base, first[0], "alice")); err != nil {
		t.Fatal(err)
	}
	late := git.line(first[0], 2)
	next := git.line(late[1], 1)
	// The feed hides who pushed late; the next delivery fills it in unverified.
	if err := r.Receive(ctx, pushTo(t, "s3cret", "transformations", "refs/heads/main", late[1], next[0], "alice")); err != nil {
		t.Fatal(err)
	}
	ref := workspace.GitCommitRef{Repo: "transformations", SHA: late[0]}
	if p, _ := store.GitPushers(ctx, "acme", []workspace.GitCommitRef{ref}); p[ref].Source != "feed" || p[ref].Login != "" || p[ref].Final {
		t.Fatalf("before the late delivery: %+v", p[ref])
	}
	if err := r.Receive(ctx, pushTo(t, "s3cret", "transformations", "refs/heads/main", first[0], late[1], "carol")); err != nil {
		t.Fatal(err)
	}
	if p, _ := store.GitPushers(ctx, "acme", []workspace.GitCommitRef{ref}); p[ref].Source != "webhook" || p[ref].Login != "carol" || !p[ref].Final {
		t.Errorf("after the late delivery: %+v", p[ref])
	}
}

// noFeedRows fails on any row a gap filled in.
func noFeedRows(t *testing.T, store *workspace.MemoryGitPushStore, why string) {
	t.Helper()
	for _, row := range store.Rows() {
		if row.Source == workspace.GitPushFromFeed {
			t.Errorf("%s: a gap was filled in: %+v", why, row)
		}
	}
}

// A push repeated after it was undone (A→B, B→A, A→B) brings no row the
// first did not, but it is the ref's last push: the next one is no gap.
func TestGitPush_ARepeatedPushIsNoGap(t *testing.T) {
	git := newFakeGit()
	a := git.line("", 1)[0]
	b := git.line(a, 1)[0]
	r, store := receiverFor(t, git)
	ctx := context.Background()
	for _, d := range []workspace.GitPushDelivery{
		pushTo(t, "s3cret", "transformations", "refs/heads/main", a, b, "alice"),
		pushTo(t, "s3cret", "transformations", "refs/heads/main", b, a, "bob"),
		pushTo(t, "s3cret", "transformations", "refs/heads/main", a, b, "carol"),
	} {
		if err := r.Receive(ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	if h, _, _ := store.GitPushHead(ctx, "acme", "transformations", "refs/heads/main"); h.Before != a || h.After != b {
		t.Fatalf("head = %+v, want the third push", h)
	}
	c := git.line(b, 1)[0]
	calls := git.calls
	if err := r.Receive(ctx, pushTo(t, "s3cret", "transformations", "refs/heads/main", b, c, "alice")); err != nil {
		t.Fatal(err)
	}
	noFeedRows(t, store, "after a repeated push")
	// One listing, of the push itself: no gap was walked.
	if n := git.calls - calls; n != 1 {
		t.Errorf("the next push listed %d times, want 1", n)
	}
}

// An old delivery sent again after the retention sweep pruned its rows (a
// "Resend" in Gitea's settings) is older than the ref's head: it adds no
// row, fills no gap and leaves the head.
func TestGitPush_AReplayAfterThePruneIsNoGap(t *testing.T) {
	git := newFakeGit()
	base := git.line("", 1)[0]
	c := git.line(base, 2)
	r, store := receiverFor(t, git)
	ctx := context.Background()
	old := pushTo(t, "s3cret", "transformations", "refs/heads/main", base, c[0], "alice")
	for _, d := range []workspace.GitPushDelivery{old, pushTo(t, "s3cret", "transformations", "refs/heads/main", c[0], c[1], "alice")} {
		if err := r.Receive(ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	store.Prune(time.Now().Add(time.Hour))
	if err := r.Receive(ctx, old); err != nil {
		t.Fatal(err)
	}
	if rows := store.Rows(); len(rows) != 0 {
		t.Errorf("the replay stored %+v", rows)
	}
	if h, _, _ := store.GitPushHead(ctx, "acme", "transformations", "refs/heads/main"); h.After != c[1] {
		t.Errorf("the replay moved the head: %+v", h)
	}
	next := git.line(c[1], 1)[0]
	if err := r.Receive(ctx, pushTo(t, "s3cret", "transformations", "refs/heads/main", c[1], next, "alice")); err != nil {
		t.Fatal(err)
	}
	noFeedRows(t, store, "after a replay")
	if got := shasOf(store.Rows()); !slices.Equal(got, []string{next}) {
		t.Errorf("stored %v, want only the new push", got)
	}
}

// A first push to an empty repository whose payload names a default branch
// that does not exist yet stores every commit it brought, rather than
// failing on the commits API's not.
func TestGitPush_FirstPushToAnEmptyRepository(t *testing.T) {
	git := newFakeGit()
	c := git.line("", 2)
	r, store := receiverFor(t, git)
	if err := r.Receive(context.Background(), pushWith(t, "s3cret", "transformations", "refs/heads/feature", zeroSHA, c[1], "bob", "main")); err != nil {
		t.Fatal(err)
	}
	if got := shasOf(store.Rows()); !slices.Equal(got, newestFirst(c)) {
		t.Errorf("stored %v, want both commits", got)
	}
}

// A ref whose head's after is gone from the repository (a missed
// force-push, then git's gc) is not stuck: the next delivery is stored and
// becomes the head, with no gap filled.
func TestGitPush_AHeadGoneFromGitIsNotStuck(t *testing.T) {
	git := newFakeGit()
	w := git.line("", 1)[0]
	x := git.line(w, 1)[0]
	r, store := receiverFor(t, git)
	ctx := context.Background()
	if err := r.Receive(ctx, pushTo(t, "s3cret", "transformations", "refs/heads/main", w, x, "alice")); err != nil {
		t.Fatal(err)
	}
	y := git.line(w, 1)[0]
	z := git.line(y, 1)[0]
	git.failBase = x
	if err := r.Receive(ctx, pushTo(t, "s3cret", "transformations", "refs/heads/main", y, z, "alice")); err != nil {
		t.Fatalf("err = %v, want the push stored", err)
	}
	if h, _, _ := store.GitPushHead(ctx, "acme", "transformations", "refs/heads/main"); h.After != z {
		t.Errorf("head = %+v, want the new push", h)
	}
	if !slices.Contains(shasOf(store.Rows()), z) {
		t.Errorf("rows %v lack the pushed commit", shasOf(store.Rows()))
	}
}
