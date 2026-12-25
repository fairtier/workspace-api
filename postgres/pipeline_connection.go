package postgres

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/fairtier/workspace-api/workspace"
)

// SyncPipelineConnections sets every Google-backed pipeline's connection_id
// (migration 000021) to the connection its stored credentials reference, when
// the workspace has it, and to NULL otherwise, and reports how many it
// changed. Run at start: the migration adds the column empty, because the
// reference sits in encrypted credentials SQL cannot read. Every write since
// keeps the two in step, so a later run changes nothing. A row whose
// credentials do not decrypt is logged and left as it is, so it cannot stop
// the service from starting; the paths that read it fail as before, and its
// connection_id stays as it was.
func (r *Repository) SyncPipelineConnections(ctx context.Context, logger *slog.Logger) (int, error) {
	rows, err := r.DB.QueryContext(ctx,
		`SELECT id, source_type, source_credentials, COALESCE(connection_id, ''), customer_slug
		   FROM pipelines
		  WHERE source_type IN ('google_sheets', 'duckdb')`)
	if err != nil {
		return 0, fmt.Errorf("postgres: list pipeline connections: %w", err)
	}
	type fix struct{ id, slug, ref string }
	var fixes []fix
	for rows.Next() {
		var id, sourceType, stored, current, slug string
		if err := rows.Scan(&id, &sourceType, &stored, &current, &slug); err != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("postgres: scan pipeline connection: %w", err)
		}
		creds, err := r.decryptCredentials(stored)
		if err != nil {
			logger.WarnContext(ctx, "pipeline connection not synced: credentials do not decrypt", "pipeline", id, "error", err)
			continue
		}
		if ref := workspace.CredentialConnectionRef(sourceType, creds); ref != current {
			fixes = append(fixes, fix{id, slug, ref})
		}
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}
	changed := 0
	for _, f := range fixes {
		res, err := r.DB.ExecContext(ctx,
			`UPDATE pipelines SET connection_id = `+connectionOf("$2", "$3")+`
			  WHERE id = $1 AND connection_id IS DISTINCT FROM `+connectionOf("$2", "$3"),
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
