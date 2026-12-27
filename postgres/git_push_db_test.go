package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/crypto"
	"github.com/fairtier/workspace-api/workspace"
)

func sha(c string) string { return strings.Repeat(c, 40) }

// The pusher records against a real database: a row already stored is
// kept, the ref's head is the last push recorded with it, a commit's pusher
// is its push to the default branch first, a late delivery only upgrades
// feed rows, the table is append-only but for that upgrade and the
// retention sweep, and the sweep keeps the heads.
func TestGitPushes_RecordReadPrune(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	r := &Repository{DB: db}
	slug := fmt.Sprintf("gp-%d", time.Now().UnixNano())
	t.Cleanup(func() { purgeGitPushes(t, db, slug) })
	ctx := context.Background()
	old := time.Now().AddDate(0, 0, -500)
	feature := []workspace.GitPush{
		{Repo: "transformations", Ref: "refs/heads/feature", Before: sha("0"), After: sha("a"), SHA: sha("a"), PusherID: 5, PusherLogin: "bob", Source: "webhook", Delivery: "d1", ReceivedAt: old},
	}
	main := []workspace.GitPush{
		{Repo: "transformations", Ref: "refs/heads/main", Before: sha("1"), After: sha("a"), SHA: sha("b"), DefaultBranch: true, Source: "feed", ReceivedAt: old},
		{Repo: "transformations", Ref: "refs/heads/main", Before: sha("1"), After: sha("a"), SHA: sha("a"), DefaultBranch: true, PusherID: 4, PusherLogin: "alice", Source: "webhook", Delivery: "d2", ReceivedAt: old},
	}
	mainHead := workspace.GitPushHead{Repo: "transformations", Ref: "refs/heads/main", Before: sha("1"), After: sha("a"), Delivery: "d2"}
	for _, rows := range [][]workspace.GitPush{feature, main, main} {
		if err := r.RecordGitPushes(ctx, slug, rows, workspace.GitPushHead{Repo: rows[0].Repo, Ref: rows[0].Ref, Before: rows[0].Before, After: rows[0].After, Delivery: rows[len(rows)-1].Delivery}); err != nil {
			t.Fatal(err)
		}
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM git_pushes WHERE customer_slug = $1`, slug).Scan(&n); err != nil || n != 3 {
		t.Fatalf("%d rows (%v), want 3: a row sent twice is kept once", n, err)
	}
	if h, ok, err := r.GitPushHead(ctx, slug, "transformations", "refs/heads/main"); err != nil || !ok || h != mainHead {
		t.Errorf("head = %+v %v %v, want %+v", h, ok, err, mainHead)
	}
	if _, ok, _ := r.GitPushHead(ctx, slug, "transformations", "refs/heads/none"); ok {
		t.Error("a ref with no push has a head")
	}
	// Rows without a head leave it.
	if err := r.RecordGitPushes(ctx, slug, nil, workspace.GitPushHead{}); err != nil {
		t.Fatal(err)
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
	// A late signed delivery of the same push replaces the feed's row and
	// adds none; the head stays.
	late := main[0]
	late.Source, late.PusherID, late.PusherLogin, late.Delivery = "webhook", 6, "carol", "d3"
	extra := late
	extra.SHA = sha("e")
	if err := r.UpgradeGitPushes(ctx, slug, []workspace.GitPush{late, extra}); err != nil {
		t.Fatal(err)
	}
	if known, _ := r.KnownGitPushCommits(ctx, slug, "transformations", []string{sha("e")}); known[sha("e")] {
		t.Error("an upgrade added a row")
	}
	if h, _, _ := r.GitPushHead(ctx, slug, "transformations", "refs/heads/main"); h != mainHead {
		t.Errorf("an upgrade moved the head: %+v", h)
	}
	ref := workspace.GitCommitRef{Repo: "transformations", SHA: sha("b")}
	if p, err := r.GitPushers(ctx, slug, []workspace.GitCommitRef{ref}); err != nil || p[ref].Login != "carol" || !p[ref].Final {
		t.Errorf("after the late delivery: %+v %v", p[ref], err)
	}
	// And a feed row never replaces a delivered one.
	feed := late
	feed.Source, feed.PusherLogin = "feed", "mallory"
	if err := r.RecordGitPushes(ctx, slug, []workspace.GitPush{feed}, workspace.GitPushHead{}); err != nil {
		t.Fatal(err)
	}
	if p, _ := r.GitPushers(ctx, slug, []workspace.GitCommitRef{ref}); p[ref].Login != "carol" {
		t.Errorf("a feed row replaced a delivery: %+v", p[ref])
	}
	if _, ok := pushers[workspace.GitCommitRef{Repo: "pipelines", SHA: sha("a")}]; ok {
		t.Error("another repository's commit has a pusher")
	}

	// Append-only: no update but a feed row's upgrade, no delete or
	// TRUNCATE but the sweep's.
	gap := workspace.GitPush{Repo: "transformations", Ref: "refs/heads/main", Before: sha("1"), After: sha("a"), SHA: sha("c"), DefaultBranch: true, Source: "feed", ReceivedAt: old}
	if err := r.RecordGitPushes(ctx, slug, []workspace.GitPush{gap}, workspace.GitPushHead{}); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`UPDATE git_pushes SET pusher_login = 'mallory' WHERE customer_slug = $1 AND source = 'webhook'`,
		`UPDATE git_pushes SET source = 'feed' WHERE customer_slug = $1 AND source = 'webhook'`,
		`UPDATE git_pushes SET sha = 'x', source = 'webhook' WHERE customer_slug = $1 AND source = 'feed'`,
		`UPDATE git_pushes SET received_at = now(), source = 'webhook' WHERE customer_slug = $1 AND source = 'feed'`,
		`DELETE FROM git_pushes WHERE customer_slug = $1`,
	} {
		if _, err := db.ExecContext(ctx, q, slug); err == nil || !strings.Contains(err.Error(), "append-only") {
			t.Errorf("%s: err = %v, want refused as append-only", q, err)
		}
	}
	if _, err := db.ExecContext(ctx, `TRUNCATE git_pushes`); err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Errorf("TRUNCATE: err = %v", err)
	}

	// Past retention the rows go; the heads stay.
	fresh := workspace.GitPush{Repo: "transformations", Ref: "refs/heads/main", Before: sha("a"), After: sha("f"), SHA: sha("f"), DefaultBranch: true, PusherLogin: "alice", Source: "webhook", Delivery: "d4"}
	if err := r.RecordGitPushes(ctx, slug, []workspace.GitPush{fresh}, workspace.GitPushHead{}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.PruneAuditEvents(ctx, workspace.AuditRetention{Days: 400}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if h, ok, _ := r.GitPushHead(ctx, slug, "transformations", "refs/heads/main"); !ok || h != mainHead {
		t.Errorf("the prune took the head: %+v %v", h, ok)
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
	if fmt.Sprint(left) != "[refs/heads/main f]" {
		t.Errorf("after the prune: %v, want only the row inside retention", left)
	}
}

// purgeGitPushes deletes the test's rows the only way the trigger allows.
func purgeGitPushes(t *testing.T, db *sql.DB, slug string) {
	t.Helper()
	tx, err := db.Begin()
	if err != nil {
		t.Errorf("purge: %v", err)
		return
	}
	defer func() { _ = tx.Rollback() }()
	for _, q := range []string{
		`SET LOCAL fairtier.audit_prune = 'on'`,
		`DELETE FROM git_pushes WHERE customer_slug = '` + slug + `'`,
		`DELETE FROM git_push_heads WHERE customer_slug = '` + slug + `'`,
	} {
		if _, err := tx.Exec(q); err != nil {
			t.Errorf("purge: %v", err)
			return
		}
	}
	if err := tx.Commit(); err != nil {
		t.Errorf("purge: %v", err)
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
