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
		if err := r.RecordGitPushes(ctx, slug, rows, nil, workspace.GitPushHead{Repo: rows[0].Repo, Ref: rows[0].Ref, Before: rows[0].Before, After: rows[0].After, Delivery: rows[len(rows)-1].Delivery}); err != nil {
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
	if err := r.RecordGitPushes(ctx, slug, nil, nil, workspace.GitPushHead{}); err != nil {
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
	if err := r.UpgradeGitPushes(ctx, slug, []workspace.GitPush{late, extra}, workspace.GitPushEvent{}); err != nil {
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
	if err := r.RecordGitPushes(ctx, slug, []workspace.GitPush{feed}, nil, workspace.GitPushHead{}); err != nil {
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
	if err := r.RecordGitPushes(ctx, slug, []workspace.GitPush{gap}, nil, workspace.GitPushHead{}); err != nil {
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
	if err := r.RecordGitPushes(ctx, slug, []workspace.GitPush{fresh}, nil, workspace.GitPushHead{}); err != nil {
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
		`DELETE FROM git_push_events WHERE customer_slug = '` + slug + `'`,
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

// Every push is an event (migration 000036): a push repeated by another
// account is listed beside the first, a late signed delivery supersedes the
// feed event of its range and a replay adds none, the table is append-only
// but for the sweep, and the migration's backfill, run again, adds an event
// only for a push that has none.
func TestGitPushEvents_RecordReadPrune(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	r := &Repository{DB: db}
	slug := fmt.Sprintf("ge-%d", time.Now().UnixNano())
	t.Cleanup(func() { purgeGitPushes(t, db, slug) })
	ctx := context.Background()
	const repo, ref = "transformations", "refs/heads/main"
	at := time.Now().AddDate(0, 0, -500)
	push := func(before, after, login, source, delivery string, d time.Duration, shas ...string) ([]workspace.GitPush, workspace.GitPushEvent) {
		ev := workspace.GitPushEvent{Repo: repo, Ref: ref, Before: before, After: after, DefaultBranch: true, PusherLogin: login, Source: source, Delivery: delivery, ReceivedAt: at.Add(d)}
		if login != "" {
			ev.PusherID = int64(len(login))
		}
		var rows []workspace.GitPush
		for _, s := range shas {
			rows = append(rows, workspace.GitPush{
				Repo: repo, Ref: ref, Before: before, After: after, SHA: s, DefaultBranch: true,
				PusherID: ev.PusherID, PusherLogin: login, Source: source, Delivery: delivery, ReceivedAt: ev.ReceivedAt,
			})
		}
		return rows, ev
	}
	record := func(rows []workspace.GitPush, ev workspace.GitPushEvent) {
		t.Helper()
		if err := r.RecordGitPushes(ctx, slug, rows, []workspace.GitPushEvent{ev}, workspace.GitPushHead{}); err != nil {
			t.Fatal(err)
		}
	}
	// A→B by alice, B→A by bob, A→B by carol.
	record(push(sha("a"), sha("b"), "alice", "webhook", "d1", 0, sha("b"), sha("c")))
	record(push(sha("b"), sha("a"), "bob", "webhook", "d2", time.Second, ""))
	record(push(sha("a"), sha("b"), "carol", "webhook", "d3", 2*time.Second, sha("b"), sha("c")))
	// A gap's push, unverified, of D.
	feedRows, feedEv := push(sha("b"), sha("d"), "", "feed", "", 3*time.Second, sha("d"))
	record(feedRows, feedEv)

	pushesOf := func(s string) ([]string, workspace.GitPusher) {
		t.Helper()
		c := workspace.GitCommitRef{Repo: repo, SHA: s}
		p, err := r.GitPushers(ctx, slug, []workspace.GitCommitRef{c})
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, ps := range p[c].Pushes {
			out = append(out, ps.Login+"@"+ps.Source+" "+ps.Ref)
		}
		return out, p[c]
	}
	if got, p := pushesOf(sha("c")); fmt.Sprint(got) != "[alice@webhook refs/heads/main carol@webhook refs/heads/main]" || p.Login != "alice" || p.PushesTruncated {
		t.Errorf("c's pushes = %v (pusher %q), want alice's then carol's", got, p.Login)
	}
	// carol's delivery of B→D arrives late: it stands for the feed event,
	// once; a replay of it, or of a push recorded signed, adds nothing.
	lateRows, lateEv := push(sha("b"), sha("d"), "carol", "webhook", "d4", 4*time.Second, sha("d"))
	for range 2 {
		if err := r.UpgradeGitPushes(ctx, slug, lateRows, lateEv); err != nil {
			t.Fatal(err)
		}
	}
	replayRows, replayEv := push(sha("a"), sha("b"), "alice", "webhook", "d1", 5*time.Second, sha("b"), sha("c"))
	if err := r.UpgradeGitPushes(ctx, slug, replayRows, replayEv); err != nil {
		t.Fatal(err)
	}
	if got, _ := pushesOf(sha("d")); fmt.Sprint(got) != "[carol@webhook refs/heads/main]" {
		t.Errorf("d's pushes = %v, want only carol's signed one", got)
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM git_push_events WHERE customer_slug = $1`, slug).Scan(&n); err != nil || n != 5 {
		t.Errorf("%d events (%v), want 5: four pushes and the late delivery", n, err)
	}
	// A feed entry of mallory's own push of a range: alice's late delivery
	// of the same range keeps it, and its row.
	malRows, malEv := push(sha("d"), sha("f"), "mallory", "feed", "", 6*time.Second, sha("f"))
	record(malRows, malEv)
	aliceRows, aliceEv := push(sha("d"), sha("f"), "alice", "webhook", "d6", 7*time.Second, sha("f"))
	if err := r.UpgradeGitPushes(ctx, slug, aliceRows, aliceEv); err != nil {
		t.Fatal(err)
	}
	if got, p := pushesOf(sha("f")); fmt.Sprint(got) != "[mallory@feed refs/heads/main alice@webhook refs/heads/main]" || p.Login != "mallory" {
		t.Errorf("f's pushes = %v (pusher %q), want mallory's feed entry kept beside alice's", got, p.Login)
	}
	// Nor is a replay of a push whose rows are gone recorded.
	goneRows, goneEv := push(sha("7"), sha("8"), "alice", "webhook", "d7", 8*time.Second, sha("8"))
	if err := r.UpgradeGitPushes(ctx, slug, goneRows, goneEv); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM git_push_events WHERE customer_slug = $1`, slug).Scan(&n); err != nil || n != 7 {
		t.Errorf("%d events (%v), want 7", n, err)
	}
	// The head keeps who pushed it.
	head := workspace.GitPushHead{Repo: repo, Ref: ref, Before: sha("a"), After: sha("b"), Delivery: "d3", PusherID: 5}
	if err := r.RecordGitPushes(ctx, slug, nil, nil, head); err != nil {
		t.Fatal(err)
	}
	if h, _, err := r.GitPushHead(ctx, slug, repo, ref); err != nil || h != head {
		t.Errorf("head = %+v %v, want %+v", h, err, head)
	}

	// Append-only: no update, no delete or TRUNCATE but the sweep's.
	for _, q := range []string{
		`UPDATE git_push_events SET pusher_login = 'mallory' WHERE customer_slug = $1`,
		`UPDATE git_push_events SET supersedes = id WHERE customer_slug = $1`,
		`DELETE FROM git_push_events WHERE customer_slug = $1`,
	} {
		if _, err := db.ExecContext(ctx, q, slug); err == nil || !strings.Contains(err.Error(), "append-only") {
			t.Errorf("%s: err = %v, want refused as append-only", q, err)
		}
	}
	if _, err := db.ExecContext(ctx, `TRUNCATE git_push_events`); err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Errorf("TRUNCATE: err = %v", err)
	}

	// The backfill: a push stored without an event (as 0.103 stored it, in
	// a down period) gets one; the others none again.
	if err := r.RecordGitPushes(ctx, slug, []workspace.GitPush{{Repo: repo, Ref: "refs/heads/other", Before: sha("0"), After: sha("e"), SHA: sha("e"), PusherLogin: "dave", Source: "webhook", Delivery: "d5", ReceivedAt: at}}, nil, workspace.GitPushHead{}); err != nil {
		t.Fatal(err)
	}
	// And a feed push whose rows 0.103 upgraded to a signed delivery: the
	// backfill's event supersedes the feed event.
	upRows, upEv := push(sha("5"), sha("6"), "", "feed", "", 9*time.Second, sha("6"))
	record(upRows, upEv)
	if _, err := db.ExecContext(ctx, `UPDATE git_pushes SET source = 'webhook', pusher_id = 9, pusher_login = 'zed', delivery = 'd9'
	    WHERE customer_slug = $1 AND sha = $2`, slug, sha("6")); err != nil {
		t.Fatal(err)
	}
	up, err := migrations.ReadFile("migrations/000036_git_push_events.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, string(up)); err != nil {
		t.Fatalf("the up migration again: %v", err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM git_push_events WHERE customer_slug = $1`, slug).Scan(&n); err != nil || n != 10 {
		t.Errorf("after the backfill: %d events (%v), want 10", n, err)
	}
	if got, _ := pushesOf(sha("6")); fmt.Sprint(got) != "[zed@webhook refs/heads/main]" {
		t.Errorf("an upgraded feed push after the backfill: %v, want only the signed one", got)
	}
	c := workspace.GitCommitRef{Repo: repo, SHA: sha("e")}
	if p, _ := r.GitPushers(ctx, slug, []workspace.GitCommitRef{c}); len(p[c].Pushes) != 1 || p[c].Pushes[0].Login != "dave" {
		t.Errorf("e's pushes after the backfill = %+v", p[c].Pushes)
	}

	// The up again sets each head's pusher from its push's event.
	if h, _, _ := r.GitPushHead(ctx, slug, repo, ref); h.PusherID != 5 {
		t.Errorf("head after the up again = %+v, want carol's push (d3)", h)
	}

	// Past retention the events go with the rows, but a row an event of
	// its range still needs (a repeat inside the retention) stays.
	repeat := workspace.GitPushEvent{Repo: repo, Ref: ref, Before: sha("a"), After: sha("b"), PusherLogin: "erin", Source: "webhook", Delivery: "d8", ReceivedAt: time.Now()}
	if err := r.RecordGitPushes(ctx, slug, nil, []workspace.GitPushEvent{repeat}, workspace.GitPushHead{}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.PruneAuditEvents(ctx, workspace.AuditRetention{Days: 400}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if got, _ := pushesOf(sha("c")); fmt.Sprint(got) != "[erin@webhook refs/heads/main]" {
		t.Errorf("after the prune: c's pushes = %v, want the repeat's, its rows kept", got)
	}
	if err := db.QueryRow(`SELECT count(*) FROM git_pushes WHERE customer_slug = $1`, slug).Scan(&n); err != nil || n != 2 {
		t.Errorf("after the prune: %d rows (%v), want the two of the repeat's range", n, err)
	}
	if _, err := r.PruneAuditEvents(ctx, workspace.AuditRetention{Days: 400}, time.Now().AddDate(0, 0, 401)); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM git_push_events WHERE customer_slug = $1`, slug).Scan(&n); err != nil || n != 0 {
		t.Errorf("after the prune: %d events (%v)", n, err)
	}
}

// At most GitPushesListed pushes of a commit are read, the newest, and the
// reader says there were more.
func TestGitPushEvents_ListsTheNewest(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	r := &Repository{DB: db}
	slug := fmt.Sprintf("gl-%d", time.Now().UnixNano())
	t.Cleanup(func() { purgeGitPushes(t, db, slug) })
	ctx := context.Background()
	row := workspace.GitPush{Repo: "rill", Ref: "refs/heads/main", Before: sha("1"), After: sha("2"), SHA: sha("2"), DefaultBranch: true, PusherLogin: "p0", Source: "webhook"}
	var events []workspace.GitPushEvent
	at := time.Now()
	for i := range workspace.GitPushesListed + 3 {
		events = append(events, workspace.GitPushEvent{Repo: row.Repo, Ref: row.Ref, Before: row.Before, After: row.After, PusherLogin: fmt.Sprintf("p%d", i), Source: "webhook", ReceivedAt: at.Add(time.Duration(i) * time.Second)})
	}
	if err := r.RecordGitPushes(ctx, slug, []workspace.GitPush{row}, events, workspace.GitPushHead{}); err != nil {
		t.Fatal(err)
	}
	c := workspace.GitCommitRef{Repo: row.Repo, SHA: row.SHA}
	p, err := r.GitPushers(ctx, slug, []workspace.GitCommitRef{c})
	if err != nil {
		t.Fatal(err)
	}
	got := p[c]
	if len(got.Pushes) != workspace.GitPushesListed || !got.PushesTruncated || got.Pushes[0].Login != "p3" ||
		got.Pushes[len(got.Pushes)-1].Login != fmt.Sprintf("p%d", workspace.GitPushesListed+2) {
		t.Errorf("pushes = %d (truncated %v) from %q", len(got.Pushes), got.PushesTruncated, got.Pushes[0].Login)
	}
}
