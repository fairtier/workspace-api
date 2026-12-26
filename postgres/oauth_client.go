package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/fairtier/workspace-api/workspace"
)

// UpsertOAuthClient stores or replaces a customer's own OAuth application. The
// secret is encrypted with the repository's Encryptor; the version moves only
// when the client id or the secret changes (the ciphertext of an unchanged
// secret is kept, since encryption is randomised).
func (r *Repository) UpsertOAuthClient(ctx context.Context, c *workspace.OAuthClient, pre workspace.Precondition) (int64, error) {
	encSecret, err := r.encryptOAuthSecret(ctx, c)
	if err != nil {
		return 0, fmt.Errorf("postgres: encrypt oauth client secret: %w", err)
	}
	args := []any{c.CustomerSlug, c.Provider, c.ClientID, encSecret, c.UpdatedBy}
	var query string
	switch {
	case pre.Set() && pre.Version() == 0:
		query = `INSERT INTO customer_oauth_clients (customer_slug, provider, client_id, client_secret, updated_at, updated_by)
		 VALUES ($1, $2, $3, $4, now(), $5)
		 ON CONFLICT (customer_slug, provider) DO NOTHING
		 RETURNING version`
	case pre.Set():
		query = `UPDATE customer_oauth_clients SET client_id = $3, client_secret = $4, updated_at = now(), updated_by = $5
		 WHERE customer_slug = $1 AND provider = $2 AND version = $6
		 RETURNING version`
		args = append(args, pre.Version())
	default:
		query = `INSERT INTO customer_oauth_clients (customer_slug, provider, client_id, client_secret, updated_at, updated_by)
		 VALUES ($1, $2, $3, $4, now(), $5)
		 ON CONFLICT (customer_slug, provider)
		 DO UPDATE SET client_id = EXCLUDED.client_id, client_secret = EXCLUDED.client_secret,
		               updated_at = now(), updated_by = EXCLUDED.updated_by
		 RETURNING version`
	}
	var version int64
	err = r.DB.QueryRowContext(ctx, query, args...).Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		if err := r.oauthClientWriteRefused(ctx, c.CustomerSlug, c.Provider, pre); err != nil {
			return 0, err
		}
		// Refused, yet none is there now: a writer came and went between.
		return 0, &workspace.ErrVersionConflict{Kind: "oauth_client"}
	}
	if err != nil {
		return 0, fmt.Errorf("postgres: upsert oauth client: %w", err)
	}
	return version, nil
}

// encryptOAuthSecret encrypts the pair's secret, reusing the stored
// ciphertext when it decrypts to the same secret.
func (r *Repository) encryptOAuthSecret(ctx context.Context, c *workspace.OAuthClient) (string, error) {
	var stored string
	err := r.DB.QueryRowContext(ctx,
		`SELECT client_secret FROM customer_oauth_clients WHERE customer_slug = $1 AND provider = $2`,
		c.CustomerSlug, c.Provider).Scan(&stored)
	if err == nil {
		if old, derr := r.decryptCredentials(stored); derr == nil && string(old) == c.ClientSecret {
			return stored, nil
		}
	}
	return r.encryptCredentials([]byte(c.ClientSecret))
}

// oauthClientWriteRefused explains a conditional write of the pair that
// matched no row: a version conflict, a pair already there (pre 0) or none
// (ErrOAuthClientNotFound).
func (r *Repository) oauthClientWriteRefused(ctx context.Context, slug, provider string, pre workspace.Precondition) error {
	err := writeRefused(ctx, r.DB, "oauth_client", pre, workspace.ErrOAuthClientNotFound,
		`SELECT version FROM customer_oauth_clients WHERE customer_slug = $1 AND provider = $2`, slug, provider)
	if errors.Is(err, workspace.ErrOAuthClientNotFound) && pre.Set() {
		// None is there, which version 0 names: the write lost to a
		// concurrent delete, or an update named a pair that is gone.
		return pre.Check("oauth_client", 0)
	}
	return err
}

// GetOAuthClient returns the customer's OAuth application, or
// workspace.ErrOAuthClientNotFound when they have not connected one.
func (r *Repository) GetOAuthClient(ctx context.Context, customerSlug, provider string) (*workspace.OAuthClient, error) {
	var c workspace.OAuthClient
	var storedSecret string
	err := r.DB.QueryRowContext(ctx,
		`SELECT customer_slug, provider, client_id, client_secret, updated_at, updated_by, version
		 FROM customer_oauth_clients WHERE customer_slug = $1 AND provider = $2`,
		customerSlug, provider,
	).Scan(&c.CustomerSlug, &c.Provider, &c.ClientID, &storedSecret, &c.UpdatedAt, &c.UpdatedBy, &c.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, workspace.ErrOAuthClientNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("postgres: get oauth client: %w", err)
	}

	secret, err := r.decryptCredentials(storedSecret)
	if err != nil {
		return nil, fmt.Errorf("postgres: decrypt oauth client secret: %w", err)
	}
	c.ClientSecret = string(secret)
	return &c, nil
}

// DeleteOAuthClient removes a customer's OAuth application. None is not an
// error unless pre is set, which must name the stored pair's version (0:
// there is none).
func (r *Repository) DeleteOAuthClient(ctx context.Context, customerSlug, provider string, pre workspace.Precondition) error {
	if pre.Set() && pre.Version() == 0 {
		return r.oauthClientWriteRefused(ctx, customerSlug, provider, pre)
	}
	res, err := r.DB.ExecContext(ctx,
		`DELETE FROM customer_oauth_clients WHERE customer_slug = $1 AND provider = $2 AND (NOT $3 OR version = $4)`,
		customerSlug, provider, pre.Set(), pre.Version(),
	)
	if err != nil {
		return fmt.Errorf("postgres: delete oauth client: %w", err)
	}
	if n, err := res.RowsAffected(); err == nil && n == 0 && pre.Set() {
		return r.oauthClientWriteRefused(ctx, customerSlug, provider, pre)
	}
	return nil
}
