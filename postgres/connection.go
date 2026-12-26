package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/fairtier/workspace-api/workspace"
)

// CreateConnection inserts a workspace connection. Credentials are encrypted
// at rest (same Encryptor as pipeline credentials); config is not secret.
func (r *Repository) CreateConnection(ctx context.Context, c *workspace.Connection) error {
	encCreds, err := r.encryptCredentials(c.Credentials)
	if err != nil {
		return fmt.Errorf("postgres: encrypt connection credentials: %w", err)
	}
	config := c.Config
	if len(config) == 0 {
		config = json.RawMessage(`{}`)
	}
	if c.DisplayName == "" {
		c.DisplayName = c.Name
	}
	err = r.DB.QueryRowContext(ctx,
		`INSERT INTO connections (id, customer_slug, type, name, display_name, status, config, credentials)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		 RETURNING version`,
		c.ID, c.CustomerSlug, c.Type, c.Name, c.DisplayName, c.Status, []byte(config), encCreds,
	).Scan(&c.Version)
	if isUniqueViolation(err) {
		return workspace.ErrConnectionAlreadyExists
	}
	if err != nil {
		return fmt.Errorf("postgres: create connection: %w", err)
	}
	return nil
}

// ReauthorizeConnection replaces a connection's stored credentials in place
// and marks it active again — the reconnect path.
//
// The id is preserved, which is the entire point: pipelines reference a
// connection by id, so re-authorizing must reach every one of them without
// touching a single pipeline row. Creating a second connection instead would
// leave every existing pipeline pointing at the dead token.
func (r *Repository) ReauthorizeConnection(ctx context.Context, customerSlug, id string, credentials json.RawMessage, pre workspace.Precondition) (int64, error) {
	encCreds, err := r.encryptCredentials(credentials)
	if err != nil {
		return 0, fmt.Errorf("postgres: encrypt connection credentials: %w", err)
	}
	var version int64
	err = r.DB.QueryRowContext(ctx,
		`UPDATE connections SET credentials = $1, status = 'active', updated_at = now()
		 WHERE customer_slug = $2 AND id = $3 AND (NOT $4 OR version = $5)
		 RETURNING version`,
		encCreds, customerSlug, id, pre.Set(), pre.Version(),
	).Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, writeRefused(ctx, r.DB, "connection", pre, workspace.ErrConnectionNotFound,
			`SELECT version FROM connections WHERE customer_slug = $1 AND id = $2`, customerSlug, id)
	}
	if err != nil {
		return 0, fmt.Errorf("postgres: reauthorize connection: %w", err)
	}
	return version, nil
}

// UpdateConnectionDisplayName renames a connection's display name; its name
// stays (a trigger refuses a change, migration 000022). It returns the
// version the rename left the connection at, and refuses the rename
// (*workspace.ErrVersionConflict) when pre names one it is not at.
func (r *Repository) UpdateConnectionDisplayName(ctx context.Context, customerSlug, id, displayName string, pre workspace.Precondition) (int64, error) {
	var version int64
	err := r.DB.QueryRowContext(ctx,
		`UPDATE connections SET display_name = $3, updated_at = now()
		 WHERE customer_slug = $1 AND id = $2 AND (NOT $4 OR version = $5)
		 RETURNING version`,
		customerSlug, id, displayName, pre.Set(), pre.Version(),
	).Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, connectionWriteRefused(ctx, r.DB, customerSlug, id, pre)
	}
	if isUniqueViolation(err) {
		return 0, workspace.ErrConnectionAlreadyExists
	}
	if err != nil {
		return 0, fmt.Errorf("postgres: update connection display name: %w", err)
	}
	return version, nil
}

func connectionWriteRefused(ctx context.Context, q rowQueryer, customerSlug, id string, pre workspace.Precondition) error {
	return writeRefused(ctx, q, "connection", pre, workspace.ErrConnectionNotFound,
		`SELECT version FROM connections WHERE customer_slug = $1 AND id = $2`, customerSlug, id)
}

// connectionColumns is what scanConnection reads.
const connectionColumns = `id, customer_slug, type, name, display_name, status, config, credentials, created_at, updated_at, version`

// GetConnectionByName returns the workspace's connection of that name (its
// slug).
func (r *Repository) GetConnectionByName(ctx context.Context, customerSlug, name string) (*workspace.Connection, error) {
	return r.getConnection(ctx, `WHERE customer_slug = $1 AND name = $2`, customerSlug, name)
}

// GetConnection returns one connection, slug-scoped.
func (r *Repository) GetConnection(ctx context.Context, customerSlug, id string) (*workspace.Connection, error) {
	return r.getConnection(ctx, `WHERE customer_slug = $1 AND id = $2`, customerSlug, id)
}

func (r *Repository) getConnection(ctx context.Context, where string, args ...any) (*workspace.Connection, error) {
	row := r.DB.QueryRowContext(ctx, `SELECT `+connectionColumns+` FROM connections `+where, args...)
	c, err := scanConnection(row, r)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, workspace.ErrConnectionNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("postgres: get connection: %w", err)
	}
	return c, nil
}

// ListConnections returns the workspace's connections, newest first.
func (r *Repository) ListConnections(ctx context.Context, customerSlug string) ([]workspace.Connection, error) {
	rows, err := r.DB.QueryContext(ctx,
		`SELECT `+connectionColumns+`
		 FROM connections WHERE customer_slug = $1 ORDER BY created_at DESC`,
		customerSlug,
	)
	if err != nil {
		return nil, fmt.Errorf("postgres: list connections: %w", err)
	}
	defer rows.Close()

	var out []workspace.Connection
	for rows.Next() {
		c, err := scanConnection(rows, r)
		if err != nil {
			return nil, fmt.Errorf("postgres: list connections: %w", err)
		}
		out = append(out, *c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: list connections: %w", err)
	}
	return out, nil
}

// DeleteConnection removes a connection, slug-scoped, unless pre names a
// version it is not at (*workspace.ErrVersionConflict). Deleting a row that
// is not there is not an error.
func (r *Repository) DeleteConnection(ctx context.Context, customerSlug, id string, pre workspace.Precondition) error {
	return r.inTx(ctx, func(tx *sql.Tx) error {
		// The lock on the connection keeps a pipeline from taking it between
		// the check and the delete: a write that sets pipelines.connection_id
		// to it takes a key-share lock on that row. A write that keeps the
		// same value takes none (an unarchive), so the pipelines that hold it
		// are locked as well, below.
		var name string
		var version int64
		err := tx.QueryRowContext(ctx,
			`SELECT name, version FROM connections WHERE customer_slug = $1 AND id = $2 FOR UPDATE`,
			customerSlug, id,
		).Scan(&name, &version)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("postgres: lock connection: %w", err)
		}
		if err := pre.Check("connection", version); err != nil {
			return err
		}
		inUse, err := connectionHeldLive(ctx, tx, id)
		if err != nil {
			return err
		}
		if inUse {
			return workspace.ErrConnectionInUse
		}
		// An archived pipeline keeps the name (the slug its file names), as a
		// file naming a connection the workspace does not have does: it
		// attaches again once one of that name exists (migration 000021). The
		// FK clears the id.
		if _, err := tx.ExecContext(ctx,
			`UPDATE pipelines SET unresolved_connection = COALESCE(NULLIF(unresolved_connection, ''), $2) WHERE connection_id = $1`, id, name,
		); err != nil {
			return fmt.Errorf("postgres: keep connection name on archived pipelines: %w", err)
		}
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM connections WHERE customer_slug = $1 AND id = $2`, customerSlug, id,
		); err != nil {
			return fmt.Errorf("postgres: delete connection: %w", err)
		}
		return nil
	})
}

// connectionHeldLive locks every pipeline that references the connection
// and reports whether one of them is live. FOR UPDATE waits for a write in
// flight on such a row (an unarchive) and decides on what it committed.
func connectionHeldLive(ctx context.Context, tx *sql.Tx, id string) (bool, error) {
	rows, err := tx.QueryContext(ctx,
		`SELECT archived_at IS NULL FROM pipelines WHERE connection_id = $1 FOR UPDATE`, id)
	if err != nil {
		return false, fmt.Errorf("postgres: check connection use: %w", err)
	}
	defer func() { _ = rows.Close() }()
	live := false
	for rows.Next() {
		var l bool
		if err := rows.Scan(&l); err != nil {
			return false, fmt.Errorf("postgres: check connection use: %w", err)
		}
		live = live || l
	}
	return live, rows.Err()
}

// rowScanner is satisfied by both *sql.Row and *sql.Rows.
type rowScanner interface{ Scan(dest ...any) error }

func scanConnection(row rowScanner, r *Repository) (*workspace.Connection, error) {
	var c workspace.Connection
	var config []byte
	var storedCreds string
	if err := row.Scan(&c.ID, &c.CustomerSlug, &c.Type, &c.Name, &c.DisplayName, &c.Status,
		&config, &storedCreds, &c.CreatedAt, &c.UpdatedAt, &c.Version); err != nil {
		return nil, err
	}
	c.Config = json.RawMessage(config)
	creds, err := r.decryptCredentials(storedCreds)
	if err != nil {
		return nil, fmt.Errorf("decrypt connection credentials: %w", err)
	}
	c.Credentials = creds
	return &c, nil
}
