package postgres

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/fairtier/workspace-api/workspace"
)

// Resource versions (migration 000024). A trigger moves a row's version on
// every change, so the stores only read it, and a conditional write adds
// `AND (NOT $set OR version = $v)` to its WHERE: under READ COMMITTED a
// concurrent writer's committed change is re-checked against that condition
// before the row is written, so two writers holding the same version cannot
// both succeed.

// rowQueryer is what both *sql.DB and *sql.Tx offer for a single row.
type rowQueryer interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// writeRefused explains a conditional write that matched no row: the row is
// gone (notFound), or it is at another version than pre names
// (*workspace.ErrVersionConflict). current selects the row's version.
func writeRefused(ctx context.Context, q rowQueryer, kind string, pre workspace.Precondition, notFound error, current string, args ...any) error {
	var v int64
	err := q.QueryRowContext(ctx, current, args...).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return notFound
	}
	if err != nil {
		return fmt.Errorf("postgres: read %s version: %w", kind, err)
	}
	if err := pre.Check(kind, v); err != nil {
		return err
	}
	// The row is there at the version named: it matched no row for another
	// reason the caller's WHERE has (a race that ended before this read).
	return notFound
}

// pipelineWriteRefused is writeRefused for a pipeline row; filter is the
// write's own condition on archived_at.
func (r *Repository) pipelineWriteRefused(ctx context.Context, id workspace.PipelineID, pre workspace.Precondition, filter string) error {
	return writeRefused(ctx, r.DB, "pipeline", pre, workspace.ErrPipelineNotFound,
		`SELECT version FROM pipelines WHERE id = $1 AND `+filter, id)
}

// encryptUnchanged encrypts credentials for an update, reusing the stored
// ciphertext (selected by current) when it decrypts to the same plaintext.
// Encryption is randomised, so a write that keeps the credentials would
// otherwise change the column, and with it the version, for nothing. A
// stored value that cannot be read, or any read error, falls back to a fresh
// encryption: the version then moves, which is never wrong.
func (r *Repository) encryptUnchanged(ctx context.Context, current string, id any, plain json.RawMessage) (string, error) {
	var stored string
	if err := r.DB.QueryRowContext(ctx, current, id).Scan(&stored); err == nil {
		if old, err := r.decryptCredentials(stored); err == nil && bytes.Equal(old, plain) {
			return stored, nil
		}
	}
	return r.encryptCredentials(plain)
}
