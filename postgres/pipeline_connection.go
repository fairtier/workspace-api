package postgres

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"

	"github.com/fairtier/workspace-api/workspace"
)

// SyncPipelineConnections fills the connection_id (migration 000021) of every
// Google-backed pipeline that has none from the reference its stored
// credentials keep (oauth.connection_id), when the workspace has that
// connection, and reports how many it filled. Run at start, for rows a
// release before the column wrote: the migration adds the column empty,
// because the reference sat in encrypted credentials SQL cannot read.
//
// The column is the source of truth, so this only ever fills it: it never
// clears one, and never replaces one with the copy. A release that stops
// writing the copy leaves rows with a connection_id and no copy, and an
// earlier form of this sync, which set the column to whatever the copy said,
// detached every one of them. So that a rollback from here to such a
// release stays safe, a row whose column names a connection gets the copy
// written back when its credentials lack it or name another
// (restoreConnectionCopies): a row a release without the copy wrote, then
// left unsaved here, would otherwise be detached by that older sync. Filling
// from the copy is safe only while no release clears the column and leaves
// the copy behind: a detach clears both. A row whose credentials do not
// decrypt is logged and left as it is, so it cannot stop the service from
// starting.
func (r *Repository) SyncPipelineConnections(ctx context.Context, logger *slog.Logger) (int, error) {
	filled, err := r.fillPipelineConnections(ctx, logger)
	if err != nil {
		return filled, err
	}
	restored, err := r.restoreConnectionCopies(ctx, logger)
	return filled + restored, err
}

// restoreConnectionCopies writes the oauth.connection_id copy back into the
// stored credentials of every pipeline whose connection_id names a
// connection and whose credentials do not say so, and reports how many it
// wrote. What a read returns is unchanged (it takes the column's word
// already), so nothing renders or commits anew; the version moves, as on
// any change to the credentials. The write is conditional on the row as
// read, so a save in between wins.
func (r *Repository) restoreConnectionCopies(ctx context.Context, logger *slog.Logger) (int, error) {
	rows, err := r.DB.QueryContext(ctx,
		`SELECT id, source_type, source_credentials, connection_id
		   FROM pipelines
		  WHERE source_type IN ('google_sheets', 'duckdb') AND connection_id IS NOT NULL`)
	if err != nil {
		return 0, fmt.Errorf("postgres: list pipeline connection copies: %w", err)
	}
	var fixes []copyFix
	for rows.Next() {
		var id, sourceType, stored, conn string
		if err := rows.Scan(&id, &sourceType, &stored, &conn); err != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("postgres: scan pipeline connection copy: %w", err)
		}
		creds, err := r.decryptCredentials(stored)
		if err != nil {
			logger.WarnContext(ctx, "pipeline connection copy not restored: credentials do not decrypt", "pipeline", id, "error", err)
			continue
		}
		if workspace.CredentialsOwnGoogleOAuth(sourceType, creds) {
			// A column beside a credential of the pipeline's own: no
			// release writes that, and rewriting it would drop the token.
			logger.WarnContext(ctx, "pipeline connection copy not restored: its credentials carry their own Google sign-in", "pipeline", id)
			continue
		}
		want := workspace.CredentialsWithConnection(sourceType, creds, conn)
		if bytes.Equal(want, creds) {
			continue
		}
		enc, err := r.encryptCredentials(want)
		if err != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("postgres: encrypt credentials of pipeline %s: %w", id, err)
		}
		fixes = append(fixes, copyFix{id, stored, conn, enc})
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}
	return r.applyCopyFixes(ctx, fixes)
}

// copyFix is a row's stored credentials as read and as they should be.
type copyFix struct{ id, stored, conn, want string }

// applyCopyFixes writes each fix if the row is still as read, and reports
// how many it wrote.
func (r *Repository) applyCopyFixes(ctx context.Context, fixes []copyFix) (int, error) {
	changed := 0
	for _, f := range fixes {
		res, err := r.DB.ExecContext(ctx,
			`UPDATE pipelines SET source_credentials = $2
			  WHERE id = $1 AND connection_id = $3 AND source_credentials = $4`,
			f.id, f.want, f.conn, f.stored)
		if err != nil {
			return changed, fmt.Errorf("postgres: restore connection copy of pipeline %s: %w", f.id, err)
		}
		if n, _ := res.RowsAffected(); n > 0 {
			changed++
		}
	}
	return changed, nil
}

// fillPipelineConnections fills an empty connection_id from the copy
// (SyncPipelineConnections) and reports how many it filled.
func (r *Repository) fillPipelineConnections(ctx context.Context, logger *slog.Logger) (int, error) {
	rows, err := r.DB.QueryContext(ctx,
		`SELECT id, source_type, source_credentials, customer_slug
		   FROM pipelines
		  WHERE source_type IN ('google_sheets', 'duckdb') AND connection_id IS NULL`)
	if err != nil {
		return 0, fmt.Errorf("postgres: list pipeline connections: %w", err)
	}
	type fix struct{ id, slug, ref string }
	var fixes []fix
	for rows.Next() {
		var id, sourceType, stored, slug string
		if err := rows.Scan(&id, &sourceType, &stored, &slug); err != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("postgres: scan pipeline connection: %w", err)
		}
		creds, err := r.decryptCredentials(stored)
		if err != nil {
			logger.WarnContext(ctx, "pipeline connection not synced: credentials do not decrypt", "pipeline", id, "error", err)
			continue
		}
		if ref := workspace.CredentialConnectionRef(sourceType, creds); ref != "" {
			fixes = append(fixes, fix{id, slug, ref})
		}
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}
	changed := 0
	for _, f := range fixes {
		// Still empty: a save since the read set the column, and wins.
		res, err := r.DB.ExecContext(ctx,
			`UPDATE pipelines SET connection_id = `+connectionOf("$2", "$3")+`
			  WHERE id = $1 AND connection_id IS NULL AND `+connectionOf("$2", "$3")+` IS NOT NULL`,
			f.id, f.slug, f.ref)
		if err != nil {
			return changed, fmt.Errorf("postgres: set connection of pipeline %s: %w", f.id, err)
		}
		if n, _ := res.RowsAffected(); n > 0 {
			changed++
		}
	}
	return changed, nil
}
