package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/fairtier/workspace-api/workspace"
)

// The failure webhook (migration 000028). The address is encrypted with the
// repository's Encryptor; the version moves only when the address changes
// (the ciphertext of an unchanged address is kept, since encryption is
// randomised).

// GetAlertWebhook returns the workspace's webhook, or
// workspace.ErrAlertWebhookNotFound.
func (r *Repository) GetAlertWebhook(ctx context.Context, customerSlug string) (*workspace.AlertWebhook, error) {
	var w workspace.AlertWebhook
	var stored string
	err := r.DB.QueryRowContext(ctx,
		`SELECT customer_slug, url, updated_at, updated_by, version FROM alert_webhooks WHERE customer_slug = $1`,
		customerSlug,
	).Scan(&w.CustomerSlug, &stored, &w.UpdatedAt, &w.UpdatedBy, &w.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, workspace.ErrAlertWebhookNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("postgres: get alert webhook: %w", err)
	}
	plain, err := r.decryptCredentials(stored)
	if err != nil {
		return nil, fmt.Errorf("postgres: decrypt alert webhook: %w", err)
	}
	w.URL = string(plain)
	return &w, nil
}

// SetAlertWebhook stores or replaces the webhook and returns its version;
// with pre set, only over the webhook at that version (0: none).
func (r *Repository) SetAlertWebhook(ctx context.Context, w *workspace.AlertWebhook, pre workspace.Precondition) (int64, error) {
	enc, err := r.encryptAlertWebhookURL(ctx, w)
	if err != nil {
		return 0, fmt.Errorf("postgres: encrypt alert webhook: %w", err)
	}
	args := []any{w.CustomerSlug, enc, w.UpdatedBy}
	var query string
	switch {
	case pre.Set() && pre.Version() == 0:
		query = `INSERT INTO alert_webhooks (customer_slug, url, updated_by) VALUES ($1, $2, $3)
			 ON CONFLICT (customer_slug) DO NOTHING
			 RETURNING version`
	case pre.Set():
		query = `UPDATE alert_webhooks SET url = $2, updated_by = $3, updated_at = now()
			 WHERE customer_slug = $1 AND version = $4
			 RETURNING version`
		args = append(args, pre.Version())
	default:
		query = `INSERT INTO alert_webhooks (customer_slug, url, updated_by) VALUES ($1, $2, $3)
			 ON CONFLICT (customer_slug) DO UPDATE SET url = EXCLUDED.url,
			     updated_by = EXCLUDED.updated_by, updated_at = now()
			 RETURNING version`
	}
	var version int64
	err = r.DB.QueryRowContext(ctx, query, args...).Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		if err := r.alertWebhookWriteRefused(ctx, w.CustomerSlug, pre); err != nil {
			return 0, err
		}
		return 0, &workspace.ErrVersionConflict{Kind: "alert_webhook"}
	}
	if err != nil {
		return 0, fmt.Errorf("postgres: set alert webhook: %w", err)
	}
	return version, nil
}

// encryptAlertWebhookURL encrypts the address, reusing the stored
// ciphertext when it decrypts to the same address.
func (r *Repository) encryptAlertWebhookURL(ctx context.Context, w *workspace.AlertWebhook) (string, error) {
	var stored string
	err := r.DB.QueryRowContext(ctx,
		`SELECT url FROM alert_webhooks WHERE customer_slug = $1`, w.CustomerSlug).Scan(&stored)
	if err == nil {
		if old, derr := r.decryptCredentials(stored); derr == nil && string(old) == w.URL {
			return stored, nil
		}
	}
	return r.encryptCredentials([]byte(w.URL))
}

// DeleteAlertWebhook drops the webhook; with pre set, only the webhook at
// that version.
func (r *Repository) DeleteAlertWebhook(ctx context.Context, customerSlug string, pre workspace.Precondition) error {
	if pre.Set() && pre.Version() == 0 {
		return r.alertWebhookWriteRefused(ctx, customerSlug, pre)
	}
	res, err := r.DB.ExecContext(ctx,
		`DELETE FROM alert_webhooks WHERE customer_slug = $1 AND (NOT $2 OR version = $3)`,
		customerSlug, pre.Set(), pre.Version())
	if err != nil {
		return fmt.Errorf("postgres: delete alert webhook: %w", err)
	}
	if n, err := res.RowsAffected(); err == nil && n == 0 && pre.Set() {
		return r.alertWebhookWriteRefused(ctx, customerSlug, pre)
	}
	return nil
}

// alertWebhookWriteRefused explains a conditional write that matched no
// row: a conflict with the webhook there, or with none (version 0).
func (r *Repository) alertWebhookWriteRefused(ctx context.Context, slug string, pre workspace.Precondition) error {
	var v int64
	err := r.DB.QueryRowContext(ctx,
		`SELECT version FROM alert_webhooks WHERE customer_slug = $1`, slug).Scan(&v)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("postgres: read alert webhook version: %w", err)
	}
	if err := pre.Check("alert_webhook", v); err != nil {
		return err
	}
	if v == 0 && pre.Version() == 0 {
		// Expected none, none is there: a delete has nothing to do.
		return nil
	}
	return &workspace.ErrVersionConflict{Kind: "alert_webhook", Current: v}
}
