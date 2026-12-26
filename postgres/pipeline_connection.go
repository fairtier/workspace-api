package postgres

import (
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
// clears one, and never replaces one with the copy. Since 0.67 no copy is
// written (StoredCredentials), so a row's connection is in its column alone;
// 0.66 wrote the copy back at start, which is why a rollback goes through it
// (README § "Rolling back across a migration"). Filling from a copy is safe
// only while no release clears the column and leaves a copy behind: a
// detach clears both. A row whose credentials do not decrypt is logged and
// left as it is, so it cannot stop the service from starting.
func (r *Repository) SyncPipelineConnections(ctx context.Context, logger *slog.Logger) (int, error) {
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
