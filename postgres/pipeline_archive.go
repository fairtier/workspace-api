package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// Pipeline archive (migration 000017). A user's delete archives the row: it
// stays, with its run history, and every read but GetPipelineIncludingArchived
// and ListArchivedPipelinesByCustomer passes over it.

// archivedRunMessage is what a run still pending when its pipeline was
// archived records: the worker is never served an archived pipeline, so the
// run would otherwise stay pending for good.
const archivedRunMessage = "not run: the pipeline was deleted before the worker started this run"

// ArchivePipeline archives a live pipeline at the given time. In one
// transaction it also does what deleting the row did to what refers to it:
// the pipeline's workflow steps go (workflow_steps CASCADE), transformations
// chained after it lose the trigger (SET NULL), and its render bookkeeping
// goes (the mirror no longer renders it, and a file that comes back is then
// untracked, which is how the import pass finds it). A pending run is failed;
// a running one is left to report. ErrPipelineNotFound when there is no live
// pipeline with that id.
func (r *Repository) ArchivePipeline(ctx context.Context, id workspace.PipelineID, at time.Time) error {
	return r.inTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx,
			`UPDATE pipelines SET archived_at = $2, updated_at = $2 WHERE id = $1 AND archived_at IS NULL`,
			id, at)
		if err != nil {
			return fmt.Errorf("postgres: archive pipeline: %w", err)
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return workspace.ErrPipelineNotFound
		}
		for _, q := range []struct {
			what, sql string
			args      []any
		}{
			{"fail pending runs", `UPDATE pipeline_runs SET status = 'failed', completed_at = $2, error_message = $3
			                        WHERE pipeline_id = $1 AND status = 'pending'`, []any{id, at, archivedRunMessage}},
			{"remove workflow steps", `DELETE FROM workflow_steps WHERE pipeline_id = $1`, []any{id}},
			{"clear transformation triggers", `UPDATE transformations SET trigger_after_pipeline_id = NULL
			                                    WHERE trigger_after_pipeline_id = $1`, []any{id}},
			{"drop definition render", `DELETE FROM pipeline_definition_renders WHERE pipeline_id = $1`, []any{id}},
			{"drop credential render", `DELETE FROM pipeline_credential_renders WHERE pipeline_id = $1`, []any{id}},
		} {
			if _, err := tx.ExecContext(ctx, q.sql, q.args...); err != nil {
				return fmt.Errorf("postgres: archive pipeline: %s: %w", q.what, err)
			}
		}
		return nil
	})
}

// UnarchivePipeline makes an archived pipeline live again with the
// definition in p: its name, display name and everything a save writes. Its
// id, dlt_name, creation time, run history and credential flags stay the
// row's. ErrPipelineNotFound when the row is not archived;
// ErrPipelineAlreadyExists when a live pipeline has its name or display name.
func (r *Repository) UnarchivePipeline(ctx context.Context, p *workspace.Pipeline) error {
	return r.inTx(ctx, func(tx *sql.Tx) error {
		return r.unarchive(ctx, tx, p)
	})
}

// MovePipeline gives a live pipeline the name (and definition) of the file it
// moved to: an archive and an un-archive in one transaction, so its id,
// history and load state go with it and nothing that refers to it is
// touched. Render bookkeeping stays at the old path until the next converge,
// which reads it to carry a box-managed credential file along.
func (r *Repository) MovePipeline(ctx context.Context, p *workspace.Pipeline) error {
	return r.inTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx,
			`UPDATE pipelines SET archived_at = now() WHERE id = $1 AND archived_at IS NULL`, p.ID)
		if err != nil {
			return fmt.Errorf("postgres: move pipeline: %w", err)
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return workspace.ErrPipelineNotFound
		}
		return r.unarchive(ctx, tx, p)
	})
}

func (r *Repository) unarchive(ctx context.Context, tx *sql.Tx, p *workspace.Pipeline) error {
	encCreds, err := r.encryptCredentials(emptyJSONObject(p.SourceCredentials))
	if err != nil {
		return fmt.Errorf("postgres: encrypt credentials: %w", err)
	}
	res, err := tx.ExecContext(ctx,
		`UPDATE pipelines
		    SET name = $2, display_name = $3, source_type = $4, source_config = $5, source_credentials = $6,
		        dataset_name = $7, schedule = $8, write_disposition = $9, merge_strategy = $10, enabled = $11,
		        updated_at = $12, archived_at = NULL
		  WHERE id = $1 AND archived_at IS NOT NULL`,
		p.ID, p.Name, p.DisplayName, p.SourceType, p.SourceConfig, encCreds,
		p.DatasetName, p.Schedule, p.WriteDisposition, p.MergeStrategy, p.Enabled, p.UpdatedAt,
	)
	if err != nil {
		if isUniqueViolation(err) {
			return workspace.ErrPipelineAlreadyExists
		}
		return fmt.Errorf("postgres: unarchive pipeline: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return workspace.ErrPipelineNotFound
	}
	p.ArchivedAt = nil
	return nil
}

// PurgePipeline deletes an archived pipeline for real, its run history with
// it, and frees its dlt_name. ErrPipelineNotFound when the row is not
// archived: a live pipeline is archived first.
func (r *Repository) PurgePipeline(ctx context.Context, id workspace.PipelineID) error {
	res, err := r.DB.ExecContext(ctx,
		`DELETE FROM pipelines WHERE id = $1 AND archived_at IS NOT NULL`, id)
	if err != nil {
		return fmt.Errorf("postgres: purge pipeline: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return workspace.ErrPipelineNotFound
	}
	return nil
}
