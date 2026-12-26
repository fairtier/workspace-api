package postgres

import (
	"context"
	"database/sql"
	"errors"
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

// ArchivePipeline archives a live pipeline at the given time, refusing it
// (*workspace.ErrVersionConflict) when pre names a version the row is not at
// once locked. In one
// transaction: a pipeline that a workflow step or a transformation's trigger
// still names is refused (*workspace.ErrInUse), a pending run is failed (a
// running one is left to report), and its render bookkeeping goes (the
// mirror no longer renders it, and a file that comes back is then untracked,
// which is how the import pass finds it). ErrPipelineNotFound when there is
// no live pipeline with that id.
//
// The row is locked FOR UPDATE before the references are read: a save adding
// a reference concurrently either committed before (and is seen) or waits
// for this archive and is then refused by references_live_pipeline
// (migration 000019).
func (r *Repository) ArchivePipeline(ctx context.Context, id workspace.PipelineID, at time.Time, pre workspace.Precondition) error {
	return r.inTx(ctx, func(tx *sql.Tx) error {
		if err := lockLivePipeline(ctx, tx, id, pre); err != nil {
			return err
		}
		dependants, err := pipelineDependants(ctx, tx, id)
		if err != nil {
			return err
		}
		if err := workspace.InUse(dependants); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE pipelines SET archived_at = $2, updated_at = $2 WHERE id = $1`, id, at); err != nil {
			return fmt.Errorf("postgres: archive pipeline: %w", err)
		}
		for _, q := range []struct {
			what, sql string
			args      []any
		}{
			{"fail pending runs", `UPDATE pipeline_runs SET status = 'failed', completed_at = $2, error_message = $3
			                        WHERE pipeline_id = $1 AND status = 'pending'`, []any{id, at, archivedRunMessage}},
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

// lockLivePipeline locks a live pipeline's row FOR UPDATE and checks pre
// against the version it is at once locked.
func lockLivePipeline(ctx context.Context, tx *sql.Tx, id workspace.PipelineID, pre workspace.Precondition) error {
	var version int64
	err := tx.QueryRowContext(ctx,
		`SELECT version FROM pipelines WHERE id = $1 AND archived_at IS NULL FOR UPDATE`, id).Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		return workspace.ErrPipelineNotFound
	}
	if err != nil {
		return fmt.Errorf("postgres: archive pipeline: %w", err)
	}
	return pre.Check("pipeline", version)
}

// PipelineDependants lists what still names a live pipeline, by the query
// ArchivePipeline refuses on.
func (r *Repository) PipelineDependants(ctx context.Context, id workspace.PipelineID) ([]workspace.Dependant, error) {
	return pipelineDependants(ctx, r.DB, id)
}

// pipelineDependants is what still names a pipeline: the workflows with a
// step that runs it and the transformations triggered after it, each once,
// sorted by kind and slug.
func pipelineDependants(ctx context.Context, q queryer, id workspace.PipelineID) ([]workspace.Dependant, error) {
	rows, err := q.QueryContext(ctx,
		`SELECT 'workflow', w.id::text, w.name, w.display_name FROM workflow_steps s JOIN workflows w ON w.id = s.workflow_id
		  WHERE s.pipeline_id = $1
		 UNION
		 SELECT 'transformation', t.id::text, t.name, t.display_name FROM transformations t
		  WHERE t.trigger_after_pipeline_id = $1
		 ORDER BY 1, 3, 2`, id)
	if err != nil {
		return nil, fmt.Errorf("postgres: read what uses pipeline %s: %w", id, err)
	}
	return scanDependants(rows)
}

// transformationDependants is what still names a transformation: the
// workflows with a step that runs it, each once, sorted by slug.
func transformationDependants(ctx context.Context, q queryer, id workspace.TransformationID) ([]workspace.Dependant, error) {
	rows, err := q.QueryContext(ctx,
		`SELECT DISTINCT 'workflow', w.id::text, w.name, w.display_name FROM workflow_steps s JOIN workflows w ON w.id = s.workflow_id
		  WHERE s.transformation_id = $1 ORDER BY 3, 2`, id)
	if err != nil {
		return nil, fmt.Errorf("postgres: read what uses transformation %s: %w", id, err)
	}
	return scanDependants(rows)
}

// scanDependants reads (kind, id, slug, display name) rows.
func scanDependants(rows *sql.Rows) ([]workspace.Dependant, error) {
	defer rows.Close()
	var out []workspace.Dependant
	for rows.Next() {
		var d workspace.Dependant
		if err := rows.Scan(&d.Kind, &d.ID, &d.Slug, &d.DisplayName); err != nil {
			return nil, fmt.Errorf("postgres: scan dependant: %w", err)
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: read dependants: %w", err)
	}
	return out, nil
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
// touched. Render bookkeeping is the caller's.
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
	encCreds, err := r.encryptCredentials(emptyJSONObject(workspace.StoredCredentials(p.SourceType, p.SourceCredentials)))
	if err != nil {
		return fmt.Errorf("postgres: encrypt credentials: %w", err)
	}
	err = tx.QueryRowContext(ctx,
		`UPDATE pipelines
		    SET name = $2, display_name = $3, source_type = $4, source_config = $5, source_credentials = $6,
		        dataset_name = $7, schedule = $8, write_disposition = $9, merge_strategy = $10, enabled = $11,
		        updated_at = $12, archived_at = NULL,
		        connection_id = `+connectionOf("pipelines.customer_slug", "$13")+`
		  WHERE id = $1 AND archived_at IS NOT NULL
		  RETURNING COALESCE(connection_id, ''), version`,
		p.ID, p.Name, p.DisplayName, p.SourceType, p.SourceConfig, encCreds,
		p.DatasetName, p.Schedule, p.WriteDisposition, p.MergeStrategy, p.Enabled, p.UpdatedAt,
		workspace.CredentialConnectionRef(p.SourceType, p.SourceCredentials),
	).Scan(&p.ConnectionID, &p.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return workspace.ErrPipelineNotFound
	}
	if err != nil {
		if isUniqueViolation(err) {
			return workspace.ErrPipelineAlreadyExists
		}
		if isConnectionGone(err) {
			return workspace.ErrConnectionGone
		}
		return fmt.Errorf("postgres: unarchive pipeline: %w", err)
	}
	p.ArchivedAt = nil
	return nil
}

// PurgePipeline deletes an archived pipeline for real, its run history with
// it, and frees its dlt_name. ErrPipelineNotFound when the row is not
// archived: a live pipeline is archived first. *workspace.ErrVersionConflict
// when pre names a version the row is not at.
func (r *Repository) PurgePipeline(ctx context.Context, id workspace.PipelineID, pre workspace.Precondition) error {
	res, err := r.DB.ExecContext(ctx,
		`DELETE FROM pipelines WHERE id = $1 AND archived_at IS NOT NULL AND (NOT $2 OR version = $3)`,
		id, pre.Set(), pre.Version())
	if err != nil {
		return fmt.Errorf("postgres: purge pipeline: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return r.pipelineWriteRefused(ctx, id, pre, `archived_at IS NOT NULL`)
	}
	return nil
}
