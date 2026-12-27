package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// The pushes the box's Gitea reported and its push webhooks (migrations
// 000034, 000035 and 000036, workspace/git_push.go).

// GitPushHead is the last push taken in for repo's ref.
func (r *Repository) GitPushHead(ctx context.Context, customerSlug, repo, ref string) (workspace.GitPushHead, bool, error) {
	h := workspace.GitPushHead{Repo: repo, Ref: ref}
	err := r.DB.QueryRowContext(ctx,
		`SELECT before_sha, after_sha, delivery, COALESCE(pusher_id, 0) FROM git_push_heads WHERE customer_slug = $1 AND repo = $2 AND ref = $3`,
		customerSlug, repo, ref).Scan(&h.Before, &h.After, &h.Delivery, &h.PusherID)
	if errors.Is(err, sql.ErrNoRows) {
		return workspace.GitPushHead{}, false, nil
	}
	if err != nil {
		return workspace.GitPushHead{}, false, fmt.Errorf("postgres: git push head: %w", err)
	}
	return h, true, nil
}

// KnownGitPushCommits returns which of shas a stored push of repo brought.
func (r *Repository) KnownGitPushCommits(ctx context.Context, customerSlug, repo string, shas []string) (map[string]bool, error) {
	known := map[string]bool{}
	if len(shas) == 0 {
		return known, nil
	}
	raw, err := jsonText(shas)
	if err != nil {
		return nil, err
	}
	rows, err := r.DB.QueryContext(ctx,
		`SELECT DISTINCT sha FROM git_pushes WHERE customer_slug = $1 AND repo = $2
		   AND sha IN (SELECT jsonb_array_elements_text($3::jsonb))`,
		customerSlug, repo, raw)
	if err != nil {
		return nil, fmt.Errorf("postgres: known git push commits: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, fmt.Errorf("postgres: scan git push commit: %w", err)
		}
		known[s] = true
	}
	return known, rows.Err()
}

// RecordGitPushes stores the rows and the events and moves the ref's head
// (head.Ref "" leaves it) in one transaction, keeping a row that is already
// stored, except that a signed delivery replaces what a gap filled in from
// the feed for the same push. Every event is added.
func (r *Repository) RecordGitPushes(ctx context.Context, customerSlug string, rows []workspace.GitPush, events []workspace.GitPushEvent, head workspace.GitPushHead) error {
	return r.writeGitPushes(ctx, "record", func(tx *sql.Tx) error {
		if err := execGitPushRows(ctx, tx, customerSlug, rows,
			`INSERT INTO git_pushes (customer_slug, repo, ref, before_sha, after_sha, sha, default_branch,
			     pusher_id, pusher_login, source, delivery, received_at)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
			 ON CONFLICT (customer_slug, repo, ref, before_sha, after_sha, sha) DO UPDATE
			     SET pusher_id = EXCLUDED.pusher_id, pusher_login = EXCLUDED.pusher_login,
			         source = EXCLUDED.source, delivery = EXCLUDED.delivery
			   WHERE git_pushes.source = 'feed' AND EXCLUDED.source = 'webhook'`); err != nil {
			return err
		}
		for _, ev := range events {
			if err := insertGitPushEvent(ctx, tx, customerSlug, ev, sql.NullInt64{}); err != nil {
				return err
			}
		}
		if head.Ref == "" {
			return nil
		}
		_, err := tx.ExecContext(ctx,
			`INSERT INTO git_push_heads (customer_slug, repo, ref, before_sha, after_sha, delivery, pusher_id, updated_at)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, now())
			 ON CONFLICT (customer_slug, repo, ref) DO UPDATE SET before_sha = EXCLUDED.before_sha,
			     after_sha = EXCLUDED.after_sha, delivery = EXCLUDED.delivery, pusher_id = EXCLUDED.pusher_id, updated_at = now()`,
			customerSlug, head.Repo, head.Ref, head.Before, head.After, head.Delivery,
			sql.NullInt64{Int64: head.PusherID, Valid: head.PusherID != 0})
		return err
	})
}

// UpgradeGitPushes replaces, with the signed rows, the rows a gap filled in
// from the feed for the same push that name no account or the same one; it
// adds none. The signed event is added unless the same account's signed
// event of its range is already read (a replay) or no row of its range is
// stored (pruned, or a gap filled in over a wider range), and supersedes the newest feed event
// of its range that names no account or the same one.
func (r *Repository) UpgradeGitPushes(ctx context.Context, customerSlug string, rows []workspace.GitPush, event workspace.GitPushEvent) error {
	return r.writeGitPushes(ctx, "upgrade", func(tx *sql.Tx) error {
		for _, p := range rows {
			if p.Source != workspace.GitPushFromWebhook {
				continue
			}
			if _, err := tx.ExecContext(ctx,
				`UPDATE git_pushes SET pusher_id = $7, pusher_login = $8, source = 'webhook', delivery = $9
				  WHERE customer_slug = $1 AND repo = $2 AND ref = $3 AND before_sha = $4 AND after_sha = $5
				    AND sha = $6 AND source = 'feed' AND (pusher_id IS NULL OR pusher_id = $7)`,
				customerSlug, p.Repo, p.Ref, p.Before, p.After, p.SHA, pusherID(p), p.PusherLogin, p.Delivery); err != nil {
				return err
			}
		}
		return upgradeGitPushEvent(ctx, tx, customerSlug, event)
	})
}

// upgradeGitPushEvent adds a late signed delivery's event, as
// UpgradeGitPushes says.
func upgradeGitPushEvent(ctx context.Context, tx *sql.Tx, customerSlug string, event workspace.GitPushEvent) error {
	if event.Source != workspace.GitPushFromWebhook {
		return nil
	}
	id := sql.NullInt64{Int64: event.PusherID, Valid: event.PusherID != 0}
	var replay, stored bool
	var feed sql.NullInt64
	err := tx.QueryRowContext(ctx,
		`WITH open AS (
			     SELECT e.* FROM git_push_events e
			      WHERE e.customer_slug = $1 AND e.repo = $2 AND e.ref = $3 AND e.before_sha = $4 AND e.after_sha = $5
			        AND NOT EXISTS (SELECT 1 FROM git_push_events s WHERE s.supersedes = e.id))
			 SELECT EXISTS (SELECT 1 FROM open WHERE source = 'webhook' AND pusher_id IS NOT DISTINCT FROM $6),
			        EXISTS (SELECT 1 FROM git_pushes p WHERE p.customer_slug = $1 AND p.repo = $2 AND p.ref = $3
			                   AND p.before_sha = $4 AND p.after_sha = $5),
			        (SELECT id FROM open WHERE source = 'feed' AND (pusher_id IS NULL OR pusher_id = $6)
			          ORDER BY id DESC LIMIT 1)`,
		customerSlug, event.Repo, event.Ref, event.Before, event.After, id).Scan(&replay, &stored, &feed)
	if err != nil {
		return err
	}
	if replay || (!stored && !feed.Valid) {
		return nil
	}
	return insertGitPushEvent(ctx, tx, customerSlug, event, feed)
}

// insertGitPushEvent adds one event to git_push_events, superseding the
// feed event supersedes names, if any.
func insertGitPushEvent(ctx context.Context, tx *sql.Tx, customerSlug string, ev workspace.GitPushEvent, supersedes sql.NullInt64) error {
	at := ev.ReceivedAt
	if at.IsZero() {
		at = time.Now()
	}
	id := sql.NullInt64{Int64: ev.PusherID, Valid: ev.PusherID != 0}
	_, err := tx.ExecContext(ctx,
		`INSERT INTO git_push_events (customer_slug, repo, ref, before_sha, after_sha, default_branch,
		     pusher_id, pusher_login, source, delivery, received_at, supersedes)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`,
		customerSlug, ev.Repo, ev.Ref, ev.Before, ev.After, ev.DefaultBranch, id, ev.PusherLogin, ev.Source, ev.Delivery, at, supersedes)
	return err
}

// writeGitPushes runs write in one transaction.
func (r *Repository) writeGitPushes(ctx context.Context, what string, write func(*sql.Tx) error) error {
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("postgres: %s git pushes: %w", what, err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := write(tx); err != nil {
		return fmt.Errorf("postgres: %s git pushes: %w", what, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("postgres: %s git pushes: %w", what, err)
	}
	return nil
}

// pusherID is NULL for a pusher nobody named.
func pusherID(p workspace.GitPush) sql.NullInt64 {
	if p.PusherID == 0 {
		return sql.NullInt64{}
	}
	return sql.NullInt64{Int64: p.PusherID, Valid: true}
}

// execGitPushRows runs query once per row, with the row's twelve columns as
// $1..$12 in git_pushes' order.
func execGitPushRows(ctx context.Context, tx *sql.Tx, customerSlug string, rows []workspace.GitPush, query string) error {
	if len(rows) == 0 {
		return nil
	}
	stmt, err := tx.PrepareContext(ctx, query)
	if err != nil {
		return err
	}
	defer func() { _ = stmt.Close() }()
	for _, p := range rows {
		at := p.ReceivedAt
		if at.IsZero() {
			at = time.Now()
		}
		if _, err := stmt.ExecContext(ctx, customerSlug, p.Repo, p.Ref, p.Before, p.After, p.SHA, p.DefaultBranch,
			pusherID(p), p.PusherLogin, p.Source, p.Delivery, at); err != nil {
			return err
		}
	}
	return nil
}

// GitPushers names who pushed each commit: its push to the default branch
// first, a signed delivery before a feed entry, one that names the account
// before one that does not, the earliest.
func (r *Repository) GitPushers(ctx context.Context, customerSlug string, commits []workspace.GitCommitRef) (map[workspace.GitCommitRef]workspace.GitPusher, error) {
	out := map[workspace.GitCommitRef]workspace.GitPusher{}
	if len(commits) == 0 {
		return out, nil
	}
	repos := make([]string, len(commits))
	shas := make([]string, len(commits))
	for i, c := range commits {
		repos[i], shas[i] = c.Repo, c.SHA
	}
	rawRepos, err := jsonText(repos)
	if err != nil {
		return nil, err
	}
	rawSHAs, err := jsonText(shas)
	if err != nil {
		return nil, err
	}
	rows, err := r.DB.QueryContext(ctx,
		`SELECT DISTINCT ON (p.repo, p.sha) p.repo, p.sha, p.pusher_login, p.source,
		        p.default_branch AND p.source = 'webhook'
		   FROM git_pushes p
		   JOIN (SELECT r.value AS repo, s.value AS sha
		           FROM jsonb_array_elements_text($2::jsonb) WITH ORDINALITY r(value, n)
		           JOIN jsonb_array_elements_text($3::jsonb) WITH ORDINALITY s(value, n) USING (n)) q
		     ON q.repo = p.repo AND q.sha = p.sha
		  WHERE p.customer_slug = $1 AND p.sha <> ''
		  ORDER BY p.repo, p.sha, p.default_branch DESC, (p.source = 'webhook') DESC, (p.pusher_login <> '') DESC, p.id`,
		customerSlug, rawRepos, rawSHAs)
	if err != nil {
		return nil, fmt.Errorf("postgres: git pushers: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var ref workspace.GitCommitRef
		var p workspace.GitPusher
		if err := rows.Scan(&ref.Repo, &ref.SHA, &p.Login, &p.Source, &p.Final); err != nil {
			return nil, fmt.Errorf("postgres: scan git pusher: %w", err)
		}
		out[ref] = p
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: git pushers: %w", err)
	}
	if err := r.gitPushesOf(ctx, customerSlug, rawRepos, rawSHAs, out); err != nil {
		return nil, err
	}
	return out, nil
}

// gitPushesOf sets on each commit of out every push of it: the events whose
// range has a row of the commit, not superseded, oldest first, at most
// gitPushesListed (the newest; one more is read to tell that there were
// more).
func (r *Repository) gitPushesOf(ctx context.Context, customerSlug, rawRepos, rawSHAs string, out map[workspace.GitCommitRef]workspace.GitPusher) error {
	rows, err := r.DB.QueryContext(ctx,
		`SELECT repo, sha, pusher_login, source, ref, received_at FROM (
		     SELECT x.*, row_number() OVER (PARTITION BY x.repo, x.sha ORDER BY x.received_at DESC, x.id DESC) AS n
		       FROM (SELECT DISTINCT p.repo, p.sha, e.id, e.pusher_login, e.source, e.ref, e.received_at
		               FROM git_pushes p
		               JOIN (SELECT r.value AS repo, s.value AS sha
		                       FROM jsonb_array_elements_text($2::jsonb) WITH ORDINALITY r(value, n)
		                       JOIN jsonb_array_elements_text($3::jsonb) WITH ORDINALITY s(value, n) USING (n)) q
		                 ON q.repo = p.repo AND q.sha = p.sha
		               JOIN git_push_events e
		                 ON e.customer_slug = p.customer_slug AND e.repo = p.repo AND e.ref = p.ref
		                AND e.before_sha = p.before_sha AND e.after_sha = p.after_sha
		              WHERE p.customer_slug = $1 AND p.sha <> ''
		                AND NOT EXISTS (SELECT 1 FROM git_push_events s WHERE s.supersedes = e.id)) x
		 ) y
		  WHERE n <= $4
		  ORDER BY repo, sha, received_at, id`,
		customerSlug, rawRepos, rawSHAs, workspace.GitPushesListed+1)
	if err != nil {
		return fmt.Errorf("postgres: git pushes of commits: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var ref workspace.GitCommitRef
		var ps workspace.GitPushRecord
		if err := rows.Scan(&ref.Repo, &ref.SHA, &ps.Login, &ps.Source, &ps.Ref, &ps.ReceivedAt); err != nil {
			return fmt.Errorf("postgres: scan git push: %w", err)
		}
		p, ok := out[ref]
		if !ok {
			continue
		}
		p.Pushes = append(p.Pushes, ps)
		out[ref] = p
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("postgres: git pushes of commits: %w", err)
	}
	for ref, p := range out {
		if len(p.Pushes) > workspace.GitPushesListed {
			// The oldest is the one past the bound.
			p.Pushes, p.PushesTruncated = p.Pushes[1:], true
			out[ref] = p
		}
	}
	return nil
}

// GetGitPushWebhook returns repo's webhook record, nil when none.
func (r *Repository) GetGitPushWebhook(ctx context.Context, customerSlug, repo string) (*workspace.GitPushWebhook, error) {
	w := workspace.GitPushWebhook{Repo: repo}
	var stored string
	err := r.DB.QueryRowContext(ctx,
		`SELECT hook_id, url, secret FROM git_push_webhooks WHERE customer_slug = $1 AND repo = $2`,
		customerSlug, repo).Scan(&w.HookID, &w.URL, &stored)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("postgres: get push webhook: %w", err)
	}
	plain, err := r.decryptCredentials(stored)
	if err != nil {
		return nil, fmt.Errorf("postgres: decrypt push webhook secret: %w", err)
	}
	w.Secret = string(plain)
	return &w, nil
}

// SetGitPushWebhook stores or replaces repo's webhook record.
func (r *Repository) SetGitPushWebhook(ctx context.Context, customerSlug string, w workspace.GitPushWebhook) error {
	enc, err := r.encryptCredentials([]byte(w.Secret))
	if err != nil {
		return fmt.Errorf("postgres: encrypt push webhook secret: %w", err)
	}
	_, err = r.DB.ExecContext(ctx,
		`INSERT INTO git_push_webhooks (customer_slug, repo, hook_id, url, secret) VALUES ($1, $2, $3, $4, $5)
		 ON CONFLICT (customer_slug, repo) DO UPDATE SET hook_id = EXCLUDED.hook_id, url = EXCLUDED.url,
		     secret = EXCLUDED.secret, created_at = now()`,
		customerSlug, w.Repo, w.HookID, w.URL, enc)
	if err != nil {
		return fmt.Errorf("postgres: set push webhook: %w", err)
	}
	return nil
}

// pruneGitPushes deletes the pushes' rows and events older than before, in
// batches, each in a transaction that may delete (fairtier.audit_prune,
// migrations 000035 and 000036). The ref's head is in git_push_heads, which
// is not pruned.
func (r *Repository) pruneGitPushes(ctx context.Context, before time.Time) (int64, error) {
	var total int64
	// The events first: a row an event of its range still needs (a push
	// repeated after the row's own) stays until that event goes.
	for _, sel := range []struct{ table, sel string }{
		{"git_push_events", `SELECT id FROM git_push_events WHERE received_at < $1 ORDER BY received_at LIMIT `},
		{"git_pushes", `SELECT p.id FROM git_pushes p WHERE p.received_at < $1
		    AND NOT EXISTS (SELECT 1 FROM git_push_events e WHERE e.customer_slug = p.customer_slug AND e.repo = p.repo
		                       AND e.ref = p.ref AND e.before_sha = p.before_sha AND e.after_sha = p.after_sha)
		  ORDER BY p.received_at LIMIT `},
	} {
		table := sel.table
		for {
			n, err := r.pruneBatch(ctx, table, sel.sel+fmt.Sprint(auditPruneBatch), before)
			total += n
			if err != nil {
				return total, err
			}
			if n < auditPruneBatch {
				break
			}
		}
	}
	return total, nil
}
