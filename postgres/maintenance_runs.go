package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// RecordMaintenanceRun stores a maintenance run's report by its id and keeps
// the workspace's newest keep runs. A second report of the same run replaces
// the first, unless that id is another workspace's: then nothing is written.
func (r *Repository) RecordMaintenanceRun(ctx context.Context, slug string, run *workspace.MaintenanceRun, keep int) error {
	summary, err := json.Marshal(run)
	if err != nil {
		return fmt.Errorf("postgres: encode maintenance run: %w", err)
	}
	tables := run.Tables
	if tables == nil {
		tables = []workspace.MaintenanceTable{}
	}
	tablesJSON, err := json.Marshal(tables)
	if err != nil {
		return fmt.Errorf("postgres: encode maintenance tables: %w", err)
	}
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("postgres: record maintenance run: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx,
		`INSERT INTO maintenance_runs (id, customer_slug, status, started_at, completed_at, summary, tables)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)
		 ON CONFLICT (id) DO UPDATE SET
		     status = EXCLUDED.status, started_at = EXCLUDED.started_at,
		     completed_at = EXCLUDED.completed_at, received_at = now(),
		     summary = EXCLUDED.summary, tables = EXCLUDED.tables
		 WHERE maintenance_runs.customer_slug = EXCLUDED.customer_slug`,
		run.ID, slug, run.Status, run.StartedAt, nullTime(run.CompletedAt), summary, tablesJSON)
	if err != nil {
		return fmt.Errorf("postgres: record maintenance run: %w", err)
	}
	if n, err := res.RowsAffected(); err == nil && n == 0 {
		return fmt.Errorf("%w: run_id is taken", workspace.ErrInvalidMaintenanceRun)
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM maintenance_runs WHERE customer_slug = $1 AND id NOT IN (
		     SELECT id FROM maintenance_runs WHERE customer_slug = $1
		     ORDER BY started_at DESC, id DESC LIMIT $2)`,
		slug, keep); err != nil {
		return fmt.Errorf("postgres: prune maintenance runs: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("postgres: record maintenance run: %w", err)
	}
	return nil
}

// ListMaintenanceRuns returns the workspace's newest maintenance runs,
// newest first.
func (r *Repository) ListMaintenanceRuns(ctx context.Context, slug string, limit int) ([]workspace.MaintenanceRun, error) {
	rows, err := r.DB.QueryContext(ctx,
		`SELECT id, status, started_at, completed_at, received_at, summary, tables
		 FROM maintenance_runs WHERE customer_slug = $1
		 ORDER BY started_at DESC, id DESC LIMIT $2`,
		slug, limit)
	if err != nil {
		return nil, fmt.Errorf("postgres: list maintenance runs: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := []workspace.MaintenanceRun{}
	for rows.Next() {
		var (
			run             workspace.MaintenanceRun
			completed       sql.NullTime
			summary, tables []byte
		)
		if err := rows.Scan(&run.ID, &run.Status, &run.StartedAt, &completed, &run.ReceivedAt, &summary, &tables); err != nil {
			return nil, fmt.Errorf("postgres: scan maintenance run: %w", err)
		}
		// The columns are tagged out of the JSON, so decoding the summary
		// leaves them as scanned.
		if err := json.Unmarshal(summary, &run); err != nil {
			return nil, fmt.Errorf("postgres: decode maintenance run %s: %w", run.ID, err)
		}
		if err := json.Unmarshal(tables, &run.Tables); err != nil {
			return nil, fmt.Errorf("postgres: decode maintenance run %s tables: %w", run.ID, err)
		}
		if completed.Valid {
			run.CompletedAt = completed.Time
		}
		out = append(out, run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: list maintenance runs: %w", err)
	}
	return out, nil
}

func nullTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}
