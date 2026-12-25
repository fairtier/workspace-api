package postgres

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// Scopes cross the driver as one space-separated string and are split back
// here (array_to_string / string_to_array), so the text[] column needs no
// driver-specific array codec under database/sql. Scope values never contain
// spaces — the service accepts exactly three literals.

const accessTokenColumns = `id, customer_slug, user_sub, name, token_prefix, token_hash,
	array_to_string(scopes, ' '), created_at, expires_at, last_used_at, revoked_at,
	COALESCE(revoked_reason, ''), owner_kind`

func (r *Repository) CreateAccessToken(ctx context.Context, t *workspace.AccessToken) error {
	err := r.DB.QueryRowContext(ctx,
		`INSERT INTO access_tokens (customer_slug, user_sub, name, token_prefix, token_hash, scopes, expires_at, owner_kind)
		 VALUES ($1, $2, $3, $4, $5, string_to_array($6, ' '), $7, $8)
		 RETURNING id, created_at`,
		t.CustomerSlug, string(t.UserSub), t.Name, t.Prefix, t.Hash, strings.Join(t.Scopes, " "), t.ExpiresAt,
		string(cmp.Or(t.OwnerKind, workspace.TokenOwnedByPerson)),
	).Scan(&t.ID, &t.CreatedAt)
	if err != nil {
		return fmt.Errorf("postgres: create access token: %w", err)
	}
	return nil
}

func (r *Repository) ListAccessTokens(ctx context.Context, customerSlug string, userSub core.UserID) ([]workspace.AccessToken, error) {
	return r.listAccessTokens(ctx,
		`SELECT `+accessTokenColumns+`
		 FROM access_tokens
		 WHERE customer_slug = $1 AND user_sub = $2 AND owner_kind = 'person'
		 ORDER BY created_at DESC`,
		customerSlug, string(userSub),
	)
}

func (r *Repository) ListWorkspaceAccessTokens(ctx context.Context, customerSlug string) ([]workspace.AccessToken, error) {
	return r.listAccessTokens(ctx,
		`SELECT `+accessTokenColumns+`
		 FROM access_tokens
		 WHERE customer_slug = $1
		 ORDER BY created_at DESC`,
		customerSlug,
	)
}

func (r *Repository) listAccessTokens(ctx context.Context, query string, args ...any) ([]workspace.AccessToken, error) {
	rows, err := r.DB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("postgres: list access tokens: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []workspace.AccessToken
	for rows.Next() {
		t, err := scanAccessToken(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: iterate access tokens: %w", err)
	}
	return out, nil
}

func (r *Repository) GetAccessTokenByHash(ctx context.Context, hash []byte) (*workspace.AccessToken, error) {
	row := r.DB.QueryRowContext(ctx,
		`SELECT `+accessTokenColumns+` FROM access_tokens WHERE token_hash = $1`, hash)
	t, err := scanAccessToken(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, workspace.ErrAccessTokenNotFound
	}
	return t, err
}

// The first revocation wins: revoking twice succeeds but rewrites neither its
// time nor its reason. Both SET expressions read the row's old values, so the
// CASE sees revoked_at as it was before this statement.
const revokeSet = `revoked_at = COALESCE(revoked_at, $1),
	revoked_reason = CASE WHEN revoked_at IS NULL THEN $2 ELSE revoked_reason END`

func (r *Repository) RevokeAccessToken(ctx context.Context, customerSlug string, userSub core.UserID, id string, at time.Time) error {
	return r.revokeOne(ctx,
		`UPDATE access_tokens SET `+revokeSet+`
		 WHERE id::text = $3 AND customer_slug = $4 AND user_sub = $5 AND owner_kind = 'person'`,
		at, string(workspace.RevokedByOwner), id, customerSlug, string(userSub),
	)
}

func (r *Repository) RevokeWorkspaceAccessToken(ctx context.Context, customerSlug, id string, at time.Time, reason workspace.RevokeReason) error {
	return r.revokeOne(ctx,
		`UPDATE access_tokens SET `+revokeSet+`
		 WHERE id::text = $3 AND customer_slug = $4`,
		at, string(reason), id, customerSlug,
	)
}

func (r *Repository) RevokeOwnerAccessTokens(ctx context.Context, customerSlug string, userSub core.UserID, at time.Time, reason workspace.RevokeReason) (int, error) {
	res, err := r.DB.ExecContext(ctx,
		`UPDATE access_tokens SET revoked_at = $1, revoked_reason = $2
		 WHERE customer_slug = $3 AND user_sub = $4 AND revoked_at IS NULL AND owner_kind = 'person'`,
		at, string(reason), customerSlug, string(userSub),
	)
	if err != nil {
		return 0, fmt.Errorf("postgres: revoke owner access tokens: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("postgres: rows affected: %w", err)
	}
	return int(n), nil
}

func (r *Repository) revokeOne(ctx context.Context, query string, args ...any) error {
	res, err := r.DB.ExecContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("postgres: revoke access token: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("postgres: rows affected: %w", err)
	}
	if n == 0 {
		return workspace.ErrAccessTokenNotFound
	}
	return nil
}

func (r *Repository) TouchAccessToken(ctx context.Context, id string, at time.Time) error {
	_, err := r.DB.ExecContext(ctx,
		`UPDATE access_tokens SET last_used_at = $2 WHERE id = $1 AND (last_used_at IS NULL OR last_used_at < $2)`,
		id, at)
	if err != nil {
		return fmt.Errorf("postgres: touch access token: %w", err)
	}
	return nil
}

func scanAccessToken(row rowScanner) (*workspace.AccessToken, error) {
	var (
		t       workspace.AccessToken
		userSub string
		scopes  string
		reason  string
		kind    string
	)
	err := row.Scan(&t.ID, &t.CustomerSlug, &userSub, &t.Name, &t.Prefix, &t.Hash,
		&scopes, &t.CreatedAt, &t.ExpiresAt, &t.LastUsedAt, &t.RevokedAt, &reason, &kind)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if err != nil {
		return nil, fmt.Errorf("postgres: scan access token: %w", err)
	}
	t.UserSub = core.UserID(userSub)
	t.OwnerKind = workspace.TokenOwnerKind(kind)
	t.Scopes = strings.Fields(scopes)
	if t.RevokedAt != nil {
		// Revoked before reasons were recorded: only the owner could.
		t.RevokedReason = cmp.Or(workspace.RevokeReason(reason), workspace.RevokedByOwner)
	}
	return &t, nil
}
