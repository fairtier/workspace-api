package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/fairtier/workspace-api/workspace"
)

// Push mirror records (migration 000026): what SetPushMirror set on a repo,
// beside the mirror itself, which lives in the box's Gitea. Never the
// password, only its fingerprint.

// GetPushMirrorRecord returns the repo's record, nil when it has none.
func (r *Repository) GetPushMirrorRecord(ctx context.Context, customerSlug, repo string) (*workspace.PushMirrorRecord, error) {
	var rec workspace.PushMirrorRecord
	err := r.DB.QueryRowContext(ctx,
		`SELECT remote_url, remote_username, password_fingerprint, version
		 FROM push_mirrors WHERE customer_slug = $1 AND repo = $2`, customerSlug, repo,
	).Scan(&rec.RemoteURL, &rec.RemoteUsername, &rec.PasswordFingerprint, &rec.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("postgres: get push mirror record: %w", err)
	}
	return &rec, nil
}

// SetPushMirrorRecord stores the repo's record and returns its version; with
// pre set, only over the record at that version (0: none).
func (r *Repository) SetPushMirrorRecord(ctx context.Context, customerSlug, repo string, rec workspace.PushMirrorRecord, pre workspace.Precondition) (int64, error) {
	args := []any{customerSlug, repo, rec.RemoteURL, rec.RemoteUsername, rec.PasswordFingerprint}
	var query string
	switch {
	case pre.Set() && pre.Version() == 0:
		query = `INSERT INTO push_mirrors (customer_slug, repo, remote_url, remote_username, password_fingerprint)
			 VALUES ($1, $2, $3, $4, $5)
			 ON CONFLICT (customer_slug, repo) DO NOTHING
			 RETURNING version`
	case pre.Set():
		query = `UPDATE push_mirrors SET remote_url = $3, remote_username = $4, password_fingerprint = $5, updated_at = now()
			 WHERE customer_slug = $1 AND repo = $2 AND version = $6
			 RETURNING version`
		args = append(args, pre.Version())
	default:
		query = `INSERT INTO push_mirrors (customer_slug, repo, remote_url, remote_username, password_fingerprint)
			 VALUES ($1, $2, $3, $4, $5)
			 ON CONFLICT (customer_slug, repo) DO UPDATE SET remote_url = EXCLUDED.remote_url,
			     remote_username = EXCLUDED.remote_username,
			     password_fingerprint = EXCLUDED.password_fingerprint, updated_at = now()
			 RETURNING version`
	}
	var version int64
	err := r.DB.QueryRowContext(ctx, query, args...).Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		if err := r.pushMirrorWriteRefused(ctx, customerSlug, repo, pre); err != nil {
			return 0, err
		}
		return 0, &workspace.ErrVersionConflict{Kind: "push_mirror"}
	}
	if err != nil {
		return 0, fmt.Errorf("postgres: set push mirror record: %w", err)
	}
	return version, nil
}

// DeletePushMirrorRecord drops the repo's record; with pre set, only the
// record at that version.
func (r *Repository) DeletePushMirrorRecord(ctx context.Context, customerSlug, repo string, pre workspace.Precondition) error {
	if pre.Set() && pre.Version() == 0 {
		return r.pushMirrorWriteRefused(ctx, customerSlug, repo, pre)
	}
	res, err := r.DB.ExecContext(ctx,
		`DELETE FROM push_mirrors WHERE customer_slug = $1 AND repo = $2 AND (NOT $3 OR version = $4)`,
		customerSlug, repo, pre.Set(), pre.Version())
	if err != nil {
		return fmt.Errorf("postgres: delete push mirror record: %w", err)
	}
	if n, err := res.RowsAffected(); err == nil && n == 0 && pre.Set() {
		return r.pushMirrorWriteRefused(ctx, customerSlug, repo, pre)
	}
	return nil
}

// pushMirrorWriteRefused explains a conditional write that matched no row:
// a conflict with the record there, or with none (version 0).
func (r *Repository) pushMirrorWriteRefused(ctx context.Context, slug, repo string, pre workspace.Precondition) error {
	var v int64
	err := r.DB.QueryRowContext(ctx,
		`SELECT version FROM push_mirrors WHERE customer_slug = $1 AND repo = $2`, slug, repo).Scan(&v)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("postgres: read push mirror version: %w", err)
	}
	if err := pre.Check("push_mirror", v); err != nil {
		return err
	}
	if v == 0 && pre.Version() == 0 {
		// Expected none, none is there: a delete has nothing to do.
		return nil
	}
	// The row came and went between the write and this read.
	return &workspace.ErrVersionConflict{Kind: "push_mirror", Current: v}
}
