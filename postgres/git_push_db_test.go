package postgres

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/crypto"
	"github.com/fairtier/workspace-api/workspace"
)

func sha(c string) string { return strings.Repeat(c, 40) }

// The pusher records against a real database: a row already stored is
// kept, the ref's last after is its newest push's, a commit's pusher is its
// push to the default branch first, and retention keeps each ref's newest.
func TestGitPushes_RecordReadPrune(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	r := &Repository{DB: db}
	slug := fmt.Sprintf("gp-%d", time.Now().UnixNano())
	t.Cleanup(func() { _, _ = db.Exec(`DELETE FROM git_pushes WHERE customer_slug = $1`, slug) })
	ctx := context.Background()
	old := time.Now().AddDate(0, 0, -500)
	feature := []workspace.GitPush{
		{Repo: "transformations", Ref: "refs/heads/feature", Before: sha("0"), After: sha("a"), SHA: sha("a"), PusherID: 5, PusherLogin: "bob", Source: "webhook", Delivery: "d1", ReceivedAt: old},
	}
	main := []workspace.GitPush{
		{Repo: "transformations", Ref: "refs/heads/main", Before: sha("1"), After: sha("a"), SHA: sha("b"), DefaultBranch: true, Source: "feed", ReceivedAt: old},
		{Repo: "transformations", Ref: "refs/heads/main", Before: sha("1"), After: sha("a"), SHA: sha("a"), DefaultBranch: true, PusherID: 4, PusherLogin: "alice", Source: "webhook", Delivery: "d2", ReceivedAt: old},
	}
	for _, rows := range [][]workspace.GitPush{feature, main, main} {
		if err := r.RecordGitPushes(ctx, slug, rows); err != nil {
			t.Fatal(err)
		}
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM git_pushes WHERE customer_slug = $1`, slug).Scan(&n); err != nil || n != 3 {
		t.Fatalf("%d rows (%v), want 3: a row sent twice is kept once", n, err)
	}
	if after, ok, err := r.LastGitPushAfter(ctx, slug, "transformations", "refs/heads/main"); err != nil || !ok || after != sha("a") {
		t.Errorf("last after = %q %v %v", after, ok, err)
	}
	if _, ok, _ := r.LastGitPushAfter(ctx, slug, "transformations", "refs/heads/none"); ok {
		t.Error("a ref with no push has a last after")
	}
	if has, _ := r.HasGitPush(ctx, slug, "transformations", "refs/heads/main", sha("1"), sha("a")); !has {
		t.Error("the delivered push is not found")
	}
	known, err := r.KnownGitPushCommits(ctx, slug, "transformations", []string{sha("a"), sha("c")})
	if err != nil || !known[sha("a")] || known[sha("c")] {
		t.Errorf("known = %v %v", known, err)
	}
	pushers, err := r.GitPushers(ctx, slug, []workspace.GitCommitRef{
		{Repo: "transformations", SHA: sha("a")}, {Repo: "transformations", SHA: sha("b")}, {Repo: "pipelines", SHA: sha("a")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if p := pushers[workspace.GitCommitRef{Repo: "transformations", SHA: sha("a")}]; p.Login != "alice" || p.Source != "webhook" || !p.Final {
		t.Errorf("a's pusher = %+v, want alice's push to main over bob's earlier one to a branch", p)
	}
	if p := pushers[workspace.GitCommitRef{Repo: "transformations", SHA: sha("b")}]; p.Login != "" || p.Source != "feed" || p.Final {
		t.Errorf("b's pusher = %+v, want the unverified feed row", p)
	}
	// A late signed delivery of the same push replaces the feed's row.
	late := main[0]
	late.Source, late.PusherID, late.PusherLogin, late.Delivery = "webhook", 6, "carol", "d3"
	if err := r.RecordGitPushes(ctx, slug, []workspace.GitPush{late}); err != nil {
		t.Fatal(err)
	}
	ref := workspace.GitCommitRef{Repo: "transformations", SHA: sha("b")}
	if p, err := r.GitPushers(ctx, slug, []workspace.GitCommitRef{ref}); err != nil || p[ref].Login != "carol" || !p[ref].Final {
		t.Errorf("after the late delivery: %+v %v", p[ref], err)
	}
	// And a feed row never replaces a delivered one.
	feed := late
	feed.Source, feed.PusherLogin = "feed", "mallory"
	if err := r.RecordGitPushes(ctx, slug, []workspace.GitPush{feed}); err != nil {
		t.Fatal(err)
	}
	if p, _ := r.GitPushers(ctx, slug, []workspace.GitCommitRef{ref}); p[ref].Login != "carol" {
		t.Errorf("a feed row replaced a delivery: %+v", p[ref])
	}
	if _, ok := pushers[workspace.GitCommitRef{Repo: "pipelines", SHA: sha("a")}]; ok {
		t.Error("another repository's commit has a pusher")
	}

	// Past retention, everything but each ref's newest row goes.
	if _, err := r.PruneAuditEvents(ctx, workspace.AuditRetention{Days: 400}, time.Now()); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(`SELECT ref, sha FROM git_pushes WHERE customer_slug = $1 ORDER BY id`, slug)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var left []string
	for rows.Next() {
		var ref, s string
		if err := rows.Scan(&ref, &s); err != nil {
			t.Fatal(err)
		}
		left = append(left, ref+" "+s[:1])
	}
	if fmt.Sprint(left) != "[refs/heads/feature a refs/heads/main a]" {
		t.Errorf("after the prune: %v", left)
	}
}

// A webhook's secret is stored encrypted and read back; a second record
// replaces the first.
func TestGitPushWebhooks_SecretEncrypted(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	enc, err := crypto.NewAESEncryptor([]byte(strings.Repeat("k", 32)))
	if err != nil {
		t.Fatal(err)
	}
	r := &Repository{DB: db, Encryptor: enc}
	slug := fmt.Sprintf("gw-%d", time.Now().UnixNano())
	t.Cleanup(func() { _, _ = db.Exec(`DELETE FROM git_push_webhooks WHERE customer_slug = $1`, slug) })
	ctx := context.Background()
	if w, err := r.GetGitPushWebhook(ctx, slug, "rill"); err != nil || w != nil {
		t.Fatalf("no record yet: %+v %v", w, err)
	}
	for _, w := range []workspace.GitPushWebhook{
		{Repo: "rill", HookID: 3, URL: "http://a", Secret: "first"},
		{Repo: "rill", HookID: 4, URL: "http://b", Secret: "second"},
	} {
		if err := r.SetGitPushWebhook(ctx, slug, w); err != nil {
			t.Fatal(err)
		}
	}
	w, err := r.GetGitPushWebhook(ctx, slug, "rill")
	if err != nil || w == nil || w.HookID != 4 || w.URL != "http://b" || w.Secret != "second" {
		t.Fatalf("record = %+v %v", w, err)
	}
	var stored string
	if err := db.QueryRow(`SELECT secret FROM git_push_webhooks WHERE customer_slug = $1`, slug).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(stored, "second") {
		t.Errorf("the secret is stored in the clear: %q", stored)
	}
}
