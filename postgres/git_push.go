package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// The pushes the box's Gitea reported and its push webhooks (migration
// 000034, workspace/git_push.go).

// LastGitPushAfter is the after of the newest push stored for repo's ref.
func (r *Repository) LastGitPushAfter(ctx context.Context, customerSlug, repo, ref string) (string, bool, error) {
	var after string
	err := r.DB.QueryRowContext(ctx,
		`SELECT after_sha FROM git_pushes WHERE customer_slug = $1 AND repo = $2 AND ref = $3
		 ORDER BY id DESC LIMIT 1`, customerSlug, repo, ref).Scan(&after)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("postgres: last git push: %w", err)
	}
	return after, true, nil
}

// HasGitPush reports whether the push (ref, before, after) is stored.
func (r *Repository) HasGitPush(ctx context.Context, customerSlug, repo, ref, before, after string) (bool, error) {
	var found bool
	err := r.DB.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM git_pushes WHERE customer_slug = $1 AND repo = $2 AND ref = $3
		   AND before_sha = $4 AND after_sha = $5 AND source = 'webhook')`,
		customerSlug, repo, ref, before, after).Scan(&found)
	if err != nil {
		return false, fmt.Errorf("postgres: has git push: %w", err)
	}
	return found, nil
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

// RecordGitPushes stores the rows in one transaction, keeping a row that is
// already stored, except that a signed delivery replaces what a gap filled
// in from the feed for the same push.
func (r *Repository) RecordGitPushes(ctx context.Context, customerSlug string, rows []workspace.GitPush) error {
	if len(rows) == 0 {
		return nil
	}
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("postgres: record git pushes: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.PrepareContext(ctx,
		`INSERT INTO git_pushes (customer_slug, repo, ref, before_sha, after_sha, sha, default_branch,
		     pusher_id, pusher_login, source, delivery, received_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		 ON CONFLICT (customer_slug, repo, ref, before_sha, after_sha, sha) DO UPDATE
		     SET pusher_id = EXCLUDED.pusher_id, pusher_login = EXCLUDED.pusher_login,
		         source = EXCLUDED.source, delivery = EXCLUDED.delivery
		   WHERE git_pushes.source = 'feed' AND EXCLUDED.source = 'webhook'`)
	if err != nil {
		return fmt.Errorf("postgres: record git pushes: %w", err)
	}
	defer func() { _ = stmt.Close() }()
	for _, p := range rows {
		var pusherID sql.NullInt64
		if p.PusherID != 0 {
			pusherID = sql.NullInt64{Int64: p.PusherID, Valid: true}
		}
		at := p.ReceivedAt
		if at.IsZero() {
			at = time.Now()
		}
		if _, err := stmt.ExecContext(ctx, customerSlug, p.Repo, p.Ref, p.Before, p.After, p.SHA, p.DefaultBranch,
			pusherID, p.PusherLogin, p.Source, p.Delivery, at); err != nil {
			return fmt.Errorf("postgres: record git push: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("postgres: record git pushes: %w", err)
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
	return out, rows.Err()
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

// pruneGitPushes deletes the pushes older than before, in batches, except
// each ref's newest, which the next delivery's gap check compares with.
func (r *Repository) pruneGitPushes(ctx context.Context, before time.Time) (int64, error) {
	var total int64
	for {
		res, err := r.DB.ExecContext(ctx,
			`DELETE FROM git_pushes WHERE id IN (
			   SELECT p.id FROM git_pushes p
			    WHERE p.received_at < $1
			      AND p.id <> (SELECT max(id) FROM git_pushes l
			                    WHERE l.customer_slug = p.customer_slug AND l.repo = p.repo AND l.ref = p.ref)
			    LIMIT $2)`, before, auditPruneBatch)
		if err != nil {
			return total, fmt.Errorf("postgres: prune git pushes: %w", err)
		}
		n, _ := res.RowsAffected()
		total += n
		if n < auditPruneBatch {
			return total, nil
		}
	}
}
