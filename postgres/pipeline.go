package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/fairtier/workspace-api/workspace"
)

func (r *Repository) encryptCredentials(creds json.RawMessage) (string, error) {
	if r.Encryptor == nil {
		return string(creds), nil
	}
	return r.Encryptor.Encrypt(creds)
}

func (r *Repository) decryptCredentials(stored string) (json.RawMessage, error) {
	if r.Encryptor == nil {
		return json.RawMessage(stored), nil
	}
	b, err := r.Encryptor.Decrypt(stored)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(b), nil
}

func (r *Repository) CreatePipeline(ctx context.Context, p *workspace.Pipeline) error {
	if p.DisplayName == "" {
		p.DisplayName = p.Name
	}
	encCreds, err := r.encryptCredentials(workspace.StoredCredentials(p.SourceType, p.SourceCredentials))
	if err != nil {
		return fmt.Errorf("postgres: encrypt credentials: %w", err)
	}

	err = r.DB.QueryRowContext(ctx,
		`INSERT INTO pipelines (customer_slug, name, display_name, source_type, source_config, source_credentials, dataset_name, schedule, write_disposition, merge_strategy, enabled, created_at, updated_at, dlt_name,
		                        credentials_external, destination_unverified, connection_id)
		 VALUES ($1, $2, $16, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, NULLIF($13, ''), $14, $15, `+connectionOf("$1", "$17")+`)
		 RETURNING id, dlt_name, COALESCE(connection_id, ''), COALESCE((SELECT c.name FROM connections c WHERE c.id = pipelines.connection_id), ''), version`,
		// The two flags are false for a new pipeline; a delete's compensation
		// re-creates the row it read, and must not reset them (an imported
		// definition would come back vouched for).
		p.CustomerSlug, p.Name, p.SourceType, p.SourceConfig, encCreds,
		p.DatasetName, p.Schedule, p.WriteDisposition, p.MergeStrategy, p.Enabled, p.CreatedAt, p.UpdatedAt,
		p.DltName, p.CredentialsExternal, p.DestinationUnverified, p.DisplayName,
		workspace.CredentialConnectionRef(p.SourceType, p.SourceCredentials),
	).Scan(&p.ID, &p.DltName, &p.ConnectionID, &p.ConnectionName, &p.Version)
	if err != nil {
		if isUniqueViolation(err) {
			return workspace.ErrPipelineAlreadyExists
		}
		if isConnectionGone(err) {
			return workspace.ErrConnectionGone
		}
		return fmt.Errorf("postgres: create pipeline: %w", err)
	}
	return nil
}

// GetPipeline returns a live pipeline by id; an archived one is
// ErrPipelineNotFound (GetPipelineIncludingArchived reads it).
func (r *Repository) GetPipeline(ctx context.Context, id workspace.PipelineID) (*workspace.Pipeline, error) {
	return r.getPipeline(ctx, `WHERE id = $1 AND archived_at IS NULL`, id)
}

// GetPipelineIncludingArchived returns a pipeline by id, live or archived.
func (r *Repository) GetPipelineIncludingArchived(ctx context.Context, id workspace.PipelineID) (*workspace.Pipeline, error) {
	return r.getPipeline(ctx, `WHERE id = $1`, id)
}

// GetPipelineByName returns a workspace's live pipeline by its name (slug).
// Archived rows may share the name; none of them is returned.
func (r *Repository) GetPipelineByName(ctx context.Context, customerSlug, name string) (*workspace.Pipeline, error) {
	return r.getPipeline(ctx, `WHERE customer_slug = $1 AND name = $2 AND archived_at IS NULL`, customerSlug, name)
}

// GetPipelineByDltName returns a workspace's pipeline by its dlt_name, live
// or archived: pipelines_customer_slug_dlt_name_key covers both.
func (r *Repository) GetPipelineByDltName(ctx context.Context, customerSlug, dltName string) (*workspace.Pipeline, error) {
	return r.getPipeline(ctx, `WHERE customer_slug = $1 AND dlt_name = $2`, customerSlug, dltName)
}

func (r *Repository) getPipeline(ctx context.Context, where string, args ...any) (*workspace.Pipeline, error) {
	var p workspace.Pipeline
	var storedCreds string
	var archivedAt sql.NullTime
	err := r.DB.QueryRowContext(ctx,
		`SELECT id, customer_slug, name, display_name, dlt_name, source_type, source_config, source_credentials, dataset_name, schedule, write_disposition, merge_strategy, enabled, credentials_external, credentials_external_sha, destination_unverified, unresolved_connection, COALESCE(connection_id, ''), COALESCE((SELECT c.name FROM connections c WHERE c.id = pipelines.connection_id), ''), created_at, updated_at, archived_at, version
		 FROM pipelines `+where,
		args...,
	).Scan(&p.ID, &p.CustomerSlug, &p.Name, &p.DisplayName, &p.DltName, &p.SourceType, &p.SourceConfig, &storedCreds,
		&p.DatasetName, &p.Schedule, &p.WriteDisposition, &p.MergeStrategy, &p.Enabled, &p.CredentialsExternal, &p.CredentialsExternalSHA, &p.DestinationUnverified, &p.UnresolvedConnection, &p.ConnectionID, &p.ConnectionName, &p.CreatedAt, &p.UpdatedAt, &archivedAt, &p.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, workspace.ErrPipelineNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("postgres: get pipeline: %w", err)
	}
	p.ArchivedAt = timePtr(archivedAt)

	p.SourceCredentials, err = r.readCredentials(storedCreds, p.SourceType, p.ConnectionID)
	if err != nil {
		return nil, fmt.Errorf("postgres: decrypt credentials: %w", err)
	}
	return &p, nil
}

// readCredentials decrypts a pipeline's stored credentials and gives them
// the connection its connection_id column names, the one source of which
// connection a pipeline uses (workspace.CredentialsWithConnection): the
// copy the credentials keep is not read.
func (r *Repository) readCredentials(stored, sourceType, connectionID string) (json.RawMessage, error) {
	creds, err := r.decryptCredentials(stored)
	if err != nil {
		return nil, err
	}
	return workspace.CredentialsWithConnection(sourceType, creds, connectionID), nil
}

// ListPipelinesByCustomer returns a workspace's live pipelines, oldest first.
func (r *Repository) ListPipelinesByCustomer(ctx context.Context, customerSlug string) ([]workspace.Pipeline, error) {
	return r.listPipelines(ctx, `p.archived_at IS NULL ORDER BY p.created_at`, customerSlug)
}

// ListArchivedPipelinesByCustomer returns a workspace's archived pipelines,
// the most recently archived first.
func (r *Repository) ListArchivedPipelinesByCustomer(ctx context.Context, customerSlug string) ([]workspace.Pipeline, error) {
	return r.listPipelines(ctx, `p.archived_at IS NOT NULL ORDER BY p.archived_at DESC, p.created_at`, customerSlug)
}

func (r *Repository) listPipelines(ctx context.Context, filter, customerSlug string) ([]workspace.Pipeline, error) {
	// LEFT JOIN LATERAL the most recent run (any status) per pipeline so the
	// list view can show real last-run status/time without N+1 GetPipeline calls.
	rows, err := r.DB.QueryContext(ctx,
		`SELECT p.id, p.customer_slug, p.name, p.display_name, p.dlt_name, p.source_type, p.source_config, p.dataset_name,
		        p.schedule, p.write_disposition, p.merge_strategy, p.enabled, p.credentials_external, p.credentials_external_sha, p.unresolved_connection, COALESCE(p.connection_id, ''), COALESCE((SELECT c.name FROM connections c WHERE c.id = p.connection_id), ''), p.created_at, p.updated_at, p.version,
		        p.archived_at, lr.last_run_time, lr.last_run_status, lr.id, lr.warnings
		 FROM pipelines p
		 LEFT JOIN LATERAL (
		     SELECT COALESCE(started_at, created_at) AS last_run_time, status AS last_run_status, id::text AS id, warnings
		     FROM pipeline_runs
		     WHERE pipeline_id = p.id
		     ORDER BY created_at DESC
		     LIMIT 1
		 ) lr ON true
		 WHERE p.customer_slug = $1 AND `+filter,
		customerSlug,
	)
	if err != nil {
		return nil, fmt.Errorf("postgres: list pipelines: %w", err)
	}
	defer rows.Close()

	var pipelines []workspace.Pipeline
	for rows.Next() {
		var p workspace.Pipeline
		var archivedAt, lastRunTime sql.NullTime
		var lastRunStatus, lastRunID sql.NullString
		var lastRunWarnings []byte
		if err := rows.Scan(&p.ID, &p.CustomerSlug, &p.Name, &p.DisplayName, &p.DltName, &p.SourceType, &p.SourceConfig,
			&p.DatasetName, &p.Schedule, &p.WriteDisposition, &p.MergeStrategy, &p.Enabled, &p.CredentialsExternal, &p.CredentialsExternalSHA, &p.UnresolvedConnection, &p.ConnectionID, &p.ConnectionName, &p.CreatedAt, &p.UpdatedAt, &p.Version,
			&archivedAt, &lastRunTime, &lastRunStatus, &lastRunID, &lastRunWarnings); err != nil {
			return nil, fmt.Errorf("postgres: scan pipeline: %w", err)
		}
		p.ArchivedAt = timePtr(archivedAt)
		p.LastRunTime = timePtr(lastRunTime)
		p.LastRunStatus = lastRunStatus.String
		if lastRunID.Valid {
			p.LastRunWarnings = parseRunWarnings(lastRunID.String, lastRunWarnings)
		}
		pipelines = append(pipelines, p)
	}
	return pipelines, rows.Err()
}

// ListPipelineCredentialsByCustomer returns decrypted source credentials,
// with the connection their connection_id names (readCredentials), keyed by
// pipeline id — the pipeline mirror's read path for rendering
// pipelines/<name>.credentials.age (pipelines-as-files Phase 3).
// Deliberately separate from ListPipelinesByCustomer, which never selects
// credentials (Console list path).
func (r *Repository) ListPipelineCredentialsByCustomer(ctx context.Context, customerSlug string) (map[workspace.PipelineID]json.RawMessage, error) {
	rows, err := r.DB.QueryContext(ctx,
		`SELECT id, source_type, source_credentials, COALESCE(connection_id, '') FROM pipelines WHERE customer_slug = $1 AND archived_at IS NULL`,
		customerSlug,
	)
	if err != nil {
		return nil, fmt.Errorf("postgres: list pipeline credentials: %w", err)
	}
	defer rows.Close()

	out := make(map[workspace.PipelineID]json.RawMessage)
	for rows.Next() {
		var id workspace.PipelineID
		var sourceType, stored, connectionID string
		if err := rows.Scan(&id, &sourceType, &stored, &connectionID); err != nil {
			return nil, fmt.Errorf("postgres: scan pipeline credentials: %w", err)
		}
		creds, err := r.readCredentials(stored, sourceType, connectionID)
		if err != nil {
			return nil, fmt.Errorf("postgres: decrypt credentials for %s: %w", id, err)
		}
		out[id] = creds
	}
	return out, rows.Err()
}

func (r *Repository) UpdatePipeline(ctx context.Context, p *workspace.Pipeline) error {
	encCreds, err := r.encryptUnchanged(ctx, `SELECT source_credentials FROM pipelines WHERE id = $1`, p.ID, workspace.StoredCredentials(p.SourceType, p.SourceCredentials))
	if err != nil {
		return fmt.Errorf("postgres: encrypt credentials: %w", err)
	}

	err = r.DB.QueryRowContext(ctx,
		`UPDATE pipelines SET display_name = $1, source_type = $2, source_config = $3, source_credentials = $4, dataset_name = $5, schedule = $6, write_disposition = $7, merge_strategy = $8, enabled = $9, updated_at = $10,
		     destination_unverified = destination_unverified AND NOT $12,
		     connection_id = `+connectionOf("pipelines.customer_slug", "$13")+`
		 WHERE id = $11 AND archived_at IS NULL AND (NOT $14 OR version = $15)
		 RETURNING COALESCE(connection_id, ''), COALESCE((SELECT c.name FROM connections c WHERE c.id = pipelines.connection_id), ''), version,
		           credentials_external, credentials_external_sha`,
		p.DisplayName, p.SourceType, p.SourceConfig, encCreds,
		p.DatasetName, p.Schedule, p.WriteDisposition, p.MergeStrategy, p.Enabled, p.UpdatedAt, p.ID, p.CredentialsEntered,
		workspace.CredentialConnectionRef(p.SourceType, p.SourceCredentials),
		p.IfVersion.Set(), p.IfVersion.Version(),
	).Scan(&p.ConnectionID, &p.ConnectionName, &p.Version, &p.CredentialsExternal, &p.CredentialsExternalSHA)
	if errors.Is(err, sql.ErrNoRows) {
		return r.pipelineWriteRefused(ctx, p.ID, p.IfVersion, `archived_at IS NULL`)
	}
	if err != nil {
		if isUniqueViolation(err) {
			return workspace.ErrPipelineAlreadyExists
		}
		if isConnectionGone(err) {
			return workspace.ErrConnectionGone
		}
		return fmt.Errorf("postgres: update pipeline: %w", err)
	}
	return nil
}

// SetPipelineEnabled sets only a live pipeline's enabled flag, unless pre
// names a version it is not at (*workspace.ErrVersionConflict).
func (r *Repository) SetPipelineEnabled(ctx context.Context, id workspace.PipelineID, enabled bool, at time.Time, pre workspace.Precondition) (int64, error) {
	var version int64
	err := r.DB.QueryRowContext(ctx,
		`UPDATE pipelines SET enabled = $1, updated_at = $2 WHERE id = $3 AND archived_at IS NULL AND (NOT $4 OR version = $5) RETURNING version`,
		enabled, at, id, pre.Set(), pre.Version()).Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, r.pipelineWriteRefused(ctx, id, pre, `archived_at IS NULL`)
	}
	if err != nil {
		return 0, fmt.Errorf("postgres: set pipeline enabled: %w", err)
	}
	return version, nil
}

// connectionOf is the SQL for the pipelines.connection_id a write stores:
// the connection the credentials reference (ref, a parameter), when the
// pipeline's workspace (slug, a column or parameter) has it, else NULL. A
// reference to a connection deleted since, or another workspace's, is no
// reference.
func connectionOf(slug, ref string) string {
	return `(SELECT c.id FROM connections c WHERE c.id = NULLIF(` + ref + `, '') AND c.customer_slug = ` + slug + `)`
}

// DeletePipeline deletes a pipeline row for real, live or archived, and its
// run history with it (FK cascade). Only a create's compensation and a purge
// use it; a user's delete archives (ArchivePipeline).
func (r *Repository) DeletePipeline(ctx context.Context, id workspace.PipelineID) error {
	res, err := r.DB.ExecContext(ctx,
		`DELETE FROM pipelines WHERE id = $1`, id,
	)
	if err != nil {
		return fmt.Errorf("postgres: delete pipeline: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return workspace.ErrPipelineNotFound
	}
	return nil
}

// GetEnabledPipelines returns the pipelines the worker should act on for a
// customer: every enabled pipeline, plus any *disabled* pipeline that has a
// pending (manually-triggered) run — so "Run now" on a paused pipeline still
// executes once (TriggerNow/PendingRunID are set), while a paused pipeline
// with no pending run stays dormant.
//
// Runs stuck in "running" (box worker crashed/evicted mid-load) are reaped by
// the periodic FailStuckRunningRuns sweep (see workspace.StuckRunSweeper), not
// here.
func (r *Repository) GetEnabledPipelines(ctx context.Context, customerSlug string) ([]workspace.Pipeline, error) {
	rows, err := r.DB.QueryContext(ctx,
		`SELECT p.id, p.customer_slug, p.name, p.display_name, p.source_type, p.source_config,
		        p.source_credentials, p.dataset_name, p.schedule, p.write_disposition,
		        p.merge_strategy, p.enabled, p.destination_unverified, p.created_at, p.updated_at,
		        COALESCE(pr.id::text, '') AS pending_run_id,
		        lr.last_run_at, COALESCE(p.dlt_name, ''), COALESCE(p.connection_id, '')
		 FROM pipelines p
		 LEFT JOIN LATERAL (
		     SELECT r.id FROM pipeline_runs r
		     WHERE r.pipeline_id = p.id AND r.status = 'pending'
		     ORDER BY r.created_at ASC
		     LIMIT 1
		 ) pr ON true
		 LEFT JOIN LATERAL (
		     SELECT r.created_at AS last_run_at FROM pipeline_runs r
		     WHERE r.pipeline_id = p.id AND r.status = 'success'
		     ORDER BY r.created_at DESC
		     LIMIT 1
		 ) lr ON true
		 WHERE p.customer_slug = $1 AND p.archived_at IS NULL AND (p.enabled = true OR pr.id IS NOT NULL)
		 ORDER BY p.created_at`,
		customerSlug,
	)
	if err != nil {
		return nil, fmt.Errorf("postgres: get enabled pipelines: %w", err)
	}
	defer rows.Close()

	var pipelines []workspace.Pipeline
	for rows.Next() {
		var p workspace.Pipeline
		var storedCreds string
		var pendingRunID string
		var lastRunAt sql.NullTime
		if err := rows.Scan(&p.ID, &p.CustomerSlug, &p.Name, &p.DisplayName, &p.SourceType, &p.SourceConfig, &storedCreds,
			&p.DatasetName, &p.Schedule, &p.WriteDisposition, &p.MergeStrategy, &p.Enabled, &p.DestinationUnverified, &p.CreatedAt, &p.UpdatedAt,
			&pendingRunID, &lastRunAt, &p.DltName, &p.ConnectionID); err != nil {
			return nil, fmt.Errorf("postgres: scan enabled pipeline: %w", err)
		}
		p.SourceCredentials, err = r.readCredentials(storedCreds, p.SourceType, p.ConnectionID)
		if err != nil {
			return nil, fmt.Errorf("postgres: decrypt credentials for pipeline %s: %w", p.ID, err)
		}
		p.PendingRunID = pendingRunID
		p.TriggerNow = pendingRunID != ""
		if lastRunAt.Valid {
			p.LastRunAt = &lastRunAt.Time
		}
		pipelines = append(pipelines, p)
	}
	return pipelines, rows.Err()
}

func (r *Repository) CreatePipelineRun(ctx context.Context, run *workspace.PipelineRun) error {
	if run.CreatedAt.IsZero() {
		run.CreatedAt = time.Now()
	}
	warnings, err := runWarningsJSON(run.Warnings)
	if err != nil {
		return err
	}
	// A caller-supplied id is honoured so one run keeps one identity wherever
	// it is recorded. On a box the dlt-worker writes the run row itself and
	// then reports the same id back here; letting the column default mint a
	// second uuid would show the customer two rows for one run.
	//
	// A pending run is queued only for a live pipeline: the row lock it takes
	// orders it against ArchivePipeline, which fails the pending runs it
	// finds, so a trigger racing a delete can't leave one pending for good.
	// A worker's report of a run it had started is recorded whatever the
	// pipeline's state.
	err = r.DB.QueryRowContext(ctx,
		`INSERT INTO pipeline_runs (id, pipeline_id, status, started_at, completed_at, rows_loaded, error_message, created_at, warnings)
		 SELECT COALESCE($1::uuid, gen_random_uuid()), $2, $3, $4, $5, $6, $7, $8, $9
		 WHERE $3 <> 'pending'
		    OR EXISTS (SELECT 1 FROM pipelines WHERE id = $2 AND archived_at IS NULL FOR SHARE)
		 RETURNING id`,
		nullUUID(run.ID), run.PipelineID, run.Status, run.StartedAt, run.CompletedAt, run.RowsLoaded, run.ErrorMessage, run.CreatedAt,
		warnings,
	).Scan(&run.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return workspace.ErrPipelineNotFound
	}
	if err != nil {
		return fmt.Errorf("postgres: create pipeline run: %w", err)
	}
	return nil
}

// GetActiveRun returns the run a manual trigger should answer with instead of
// queueing another: the oldest "pending" run, else the oldest "running" one,
// or (nil, nil) when the pipeline is idle. Used to keep manual triggers
// idempotent.
func (r *Repository) GetActiveRun(ctx context.Context, pipelineID workspace.PipelineID) (*workspace.PipelineRun, error) {
	var run workspace.PipelineRun
	var startedAt, completedAt sql.NullTime
	var warnings []byte
	err := r.DB.QueryRowContext(ctx,
		`SELECT id, pipeline_id, status, started_at, completed_at, rows_loaded, error_message, created_at, warnings
		 FROM pipeline_runs
		 WHERE pipeline_id = $1 AND status IN ('pending', 'running')
		 ORDER BY (status = 'pending') DESC, created_at ASC
		 LIMIT 1`,
		pipelineID,
	).Scan(&run.ID, &run.PipelineID, &run.Status, &startedAt, &completedAt, &run.RowsLoaded, &run.ErrorMessage, &run.CreatedAt, &warnings)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("postgres: get active run: %w", err)
	}
	run.Warnings = parseRunWarnings(run.ID, warnings)
	if startedAt.Valid {
		run.StartedAt = &startedAt.Time
	}
	if completedAt.Valid {
		run.CompletedAt = &completedAt.Time
	}
	return &run, nil
}

// UpdatePipelineRun records a report against a run row that already exists,
// typically one the box dlt-worker wrote itself first. The report's warnings
// replace the row's: a report is the run's whole account so far.
func (r *Repository) UpdatePipelineRun(ctx context.Context, run *workspace.PipelineRun) error {
	warnings, err := runWarningsJSON(run.Warnings)
	if err != nil {
		return err
	}
	res, err := r.DB.ExecContext(ctx,
		`UPDATE pipeline_runs
		 SET status = $1, started_at = COALESCE($2, started_at),
		     completed_at = COALESCE($3, completed_at),
		     rows_loaded = $4, error_message = $5, warnings = $8
		 WHERE id = $6 AND pipeline_id = $7
		   AND NOT (`+finishedRun+` AND $1 IN ('pending', 'running'))`,
		run.Status, run.StartedAt, run.CompletedAt, run.RowsLoaded, run.ErrorMessage, run.ID, run.PipelineID, warnings,
	)
	if err != nil {
		return fmt.Errorf("postgres: update pipeline run: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return r.unchangedRun(ctx, "pipeline_runs", "pipeline_id", run.ID, string(run.PipelineID), workspace.ErrPipelineRunNotFound)
	}
	return nil
}

// finishedRun is the condition, on a run row's own status, that the run has
// finished. A report that would move such a row back to pending or running
// is a late progress report and changes nothing (workspace.ErrRunFinished).
// The condition sits in the UPDATE's own WHERE, so Postgres checks it again
// on the row a concurrent report committed: a "running" report racing the
// final one cannot land on top of it.
// "cancelled" (migration 000031) is a final state too: a step's run that a
// workflow cancel stopped, and a cancelled workflow run.
const finishedRun = `status IN ('success', 'failed', 'cancelled')`

// unchangedRun says why a run report's UPDATE changed no row: the row is
// there (so the report was a late one of a finished run) or it is not.
func (r *Repository) unchangedRun(ctx context.Context, table, owner, runID, ownerID string, notFound error) error {
	var exists bool
	err := r.DB.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM `+table+` WHERE id = $1 AND `+owner+` = $2)`, runID, ownerID,
	).Scan(&exists)
	if err != nil {
		return fmt.Errorf("postgres: read %s row: %w", table, err)
	}
	if exists {
		return workspace.ErrRunFinished
	}
	return notFound
}

// FailStuckRunningRuns marks pipeline runs orphaned in "running" past
// olderThan as "failed". A run is "running" only between the box dlt-worker
// reporting it started (which sets started_at) and reporting a terminal result;
// a worker killed mid-load never reports terminal, so the row — and the
// Console's last_run_status badge — sticks on "running" forever. Staleness is
// measured from the later of started_at and created_at (GREATEST skips a NULL,
// so a row whose started_at was never stamped falls back to created_at). Not
// started_at alone: the dlt-worker stamps every pipeline of one poll tick with
// the tick's start and runs them one after another, so a pipeline queued
// behind a long one carries a started_at hours older than its own work — but
// the row it inserts when it really begins gets a fresh created_at. The cutoff is computed in Go so the interval
// never has to round-trip through the driver as a Postgres interval literal.
// A non-empty customerSlug scopes the sweep to that workspace's pipelines
// (pipeline_runs carries no slug of its own, so the scope goes through the
// pipelines join); empty sweeps all workspaces.
// A run whose cancel was requested (cancel_requested_at, migration 000033:
// its workflow run's cancel went unheeded) ends "cancelled" with
// workspace.StuckRunCancelledMessage instead, which nobody announces.
// Returns the runs it ended. See workspace.StuckRunSweeper.
func (r *Repository) FailStuckRunningRuns(ctx context.Context, customerSlug string, olderThan time.Duration) ([]workspace.PipelineRun, error) {
	cutoff := time.Now().Add(-olderThan)
	rows, err := r.DB.QueryContext(ctx,
		`UPDATE pipeline_runs r
		    SET status = CASE WHEN r.cancel_requested_at IS NULL THEN 'failed' ELSE 'cancelled' END,
		        completed_at = now(),
		        error_message = CASE WHEN r.cancel_requested_at IS NULL
		            THEN 'failed by stuck-run sweep: no terminal report within timeout (box worker likely OOM-killed or evicted mid-load)'
		            ELSE $3 END
		   FROM pipelines p
		  WHERE p.id = r.pipeline_id
		    AND r.status = 'running'
		    AND GREATEST(r.started_at, r.created_at) < $1
		    AND ($2 = '' OR p.customer_slug = $2)
		RETURNING r.id, r.pipeline_id, r.status, r.started_at, r.completed_at, r.rows_loaded, r.error_message, r.created_at`,
		cutoff, customerSlug, workspace.StuckRunCancelledMessage,
	)
	if err != nil {
		return nil, fmt.Errorf("postgres: fail stuck running runs: %w", err)
	}
	defer rows.Close()

	var runs []workspace.PipelineRun
	for rows.Next() {
		var run workspace.PipelineRun
		var startedAt, completedAt sql.NullTime
		if err := rows.Scan(&run.ID, &run.PipelineID, &run.Status, &startedAt, &completedAt,
			&run.RowsLoaded, &run.ErrorMessage, &run.CreatedAt); err != nil {
			return nil, fmt.Errorf("postgres: scan stuck pipeline run: %w", err)
		}
		if startedAt.Valid {
			run.StartedAt = &startedAt.Time
		}
		if completedAt.Valid {
			run.CompletedAt = &completedAt.Time
		}
		runs = append(runs, run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: fail stuck running runs: %w", err)
	}
	return runs, nil
}

// ClaimPipelineRunFailure stamps a failed run's failure_announced_at
// (migration 000029) if nothing has yet, and reports whether this call did:
// the one caller that gets true announces the failure. The row lock the
// UPDATE takes orders concurrent claims, so exactly one wins. A run that is
// not (or no longer) failed is not claimed.
func (r *Repository) ClaimPipelineRunFailure(ctx context.Context, runID string) (bool, error) {
	return r.claimRunOutcome(ctx, claimPipelineFailure, runID)
}

// ClaimPipelineRunSuccess is ClaimPipelineRunFailure for a run's success
// (success_announced_at, migration 000030).
func (r *Repository) ClaimPipelineRunSuccess(ctx context.Context, runID string) (bool, error) {
	return r.claimRunOutcome(ctx, claimPipelineSuccess, runID)
}

// The run outcomes announced once per run, each its own column
// (migrations 000029, 000030): the claim's statement and its error's name.
type runOutcomeClaim struct{ sql, what string }

var (
	claimPipelineFailure = runOutcomeClaim{
		`UPDATE pipeline_runs SET failure_announced_at = now()
		  WHERE id = $1 AND status = 'failed' AND failure_announced_at IS NULL`,
		"pipeline run failure",
	}
	claimPipelineSuccess = runOutcomeClaim{
		`UPDATE pipeline_runs SET success_announced_at = now()
		  WHERE id = $1 AND status = 'success' AND success_announced_at IS NULL`,
		"pipeline run success",
	}
	claimTransformationFailure = runOutcomeClaim{
		`UPDATE transformation_runs SET failure_announced_at = now()
		  WHERE id = $1 AND status = 'failed' AND failure_announced_at IS NULL`,
		"transformation run failure",
	}
	claimTransformationSuccess = runOutcomeClaim{
		`UPDATE transformation_runs SET success_announced_at = now()
		  WHERE id = $1 AND status = 'success' AND success_announced_at IS NULL`,
		"transformation run success",
	}
	claimWorkflowFailure = runOutcomeClaim{
		`UPDATE workflow_runs SET failure_announced_at = now()
		  WHERE id = $1 AND status = 'failed' AND failure_announced_at IS NULL
		    AND cancel_requested_at IS NULL`,
		"workflow run failure",
	}
)

// claimRunOutcome runs one conditional UPDATE and reports whether it stamped
// the row: true for exactly one caller per run and outcome.
func (r *Repository) claimRunOutcome(ctx context.Context, c runOutcomeClaim, runID string) (bool, error) {
	res, err := r.DB.ExecContext(ctx, c.sql, runID)
	if err != nil {
		return false, fmt.Errorf("postgres: claim %s: %w", c.what, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("postgres: claim %s: %w", c.what, err)
	}
	return n == 1, nil
}

// pipelineRunColumns are the columns scanPipelineRuns reads.
const pipelineRunColumns = `id, pipeline_id, status, started_at, completed_at, rows_loaded, error_message, created_at, warnings`

func (r *Repository) ListRecentRuns(ctx context.Context, pipelineID workspace.PipelineID, limit int) ([]workspace.PipelineRun, error) {
	rows, err := r.DB.QueryContext(ctx,
		`SELECT `+pipelineRunColumns+`
		 FROM pipeline_runs WHERE pipeline_id = $1 ORDER BY created_at DESC LIMIT $2`,
		pipelineID, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("postgres: list recent runs: %w", err)
	}
	return scanPipelineRuns(rows)
}

// GetPipelineRun returns one pipeline run by id, whatever its pipeline (an
// archived one's too); workspace.ErrPipelineRunNotFound when there is none.
func (r *Repository) GetPipelineRun(ctx context.Context, id string) (*workspace.PipelineRun, error) {
	rows, err := r.DB.QueryContext(ctx, `SELECT `+pipelineRunColumns+` FROM pipeline_runs WHERE id = $1`, id)
	if err != nil {
		return nil, fmt.Errorf("postgres: get pipeline run: %w", err)
	}
	runs, err := scanPipelineRuns(rows)
	if err != nil {
		return nil, err
	}
	if len(runs) == 0 {
		return nil, workspace.ErrPipelineRunNotFound
	}
	return &runs[0], nil
}

// scanPipelineRuns reads pipelineRunColumns rows and closes them.
func scanPipelineRuns(rows *sql.Rows) ([]workspace.PipelineRun, error) {
	defer rows.Close()
	var runs []workspace.PipelineRun
	for rows.Next() {
		var r workspace.PipelineRun
		var startedAt, completedAt sql.NullTime
		var warnings []byte
		if err := rows.Scan(&r.ID, &r.PipelineID, &r.Status, &startedAt, &completedAt, &r.RowsLoaded, &r.ErrorMessage, &r.CreatedAt, &warnings); err != nil {
			return nil, fmt.Errorf("postgres: scan pipeline run: %w", err)
		}
		r.Warnings = parseRunWarnings(r.ID, warnings)
		if startedAt.Valid {
			r.StartedAt = &startedAt.Time
		}
		if completedAt.Valid {
			r.CompletedAt = &completedAt.Time
		}
		runs = append(runs, r)
	}
	return runs, rows.Err()
}

// runWarningsJSON is the warnings column's value for a run: never NULL, an
// empty array for none.
func runWarningsJSON(ws []workspace.RunWarning) ([]byte, error) {
	if ws == nil {
		ws = []workspace.RunWarning{}
	}
	b, err := json.Marshal(ws)
	if err != nil {
		return nil, fmt.Errorf("postgres: encode run warnings: %w", err)
	}
	return b, nil
}

// parseRunWarnings reads the warnings column back; never nil, and never an
// error: the box dlt-worker writes the column itself, past the plane's
// normalisation, and one odd entry must not fail reading the run. An entry
// without a string code is skipped and logged; a scalar param is read as its
// text, any other param dropped.
func parseRunWarnings(runID string, b []byte) []workspace.RunWarning {
	ws := []workspace.RunWarning{}
	var entries []json.RawMessage
	if err := json.Unmarshal(b, &entries); err != nil {
		if len(b) > 0 {
			slog.Warn("postgres: run warnings are not a JSON array, read as none", "run_id", runID, "error", err)
		}
		return ws
	}
	for i, e := range entries {
		w, ok := decodeRunWarning(e)
		if !ok {
			slog.Warn("postgres: skipped a run warning that cannot be read", "run_id", runID, "index", i)
			continue
		}
		ws = append(ws, w)
	}
	return ws
}

func decodeRunWarning(raw json.RawMessage) (workspace.RunWarning, bool) {
	var e struct {
		Code    string                     `json:"code"`
		Message string                     `json:"message"`
		Params  map[string]json.RawMessage `json:"params"`
	}
	// A wrong type in message or params fails the whole decode; read the
	// code alone then, so the warning still shows.
	if err := json.Unmarshal(raw, &e); err != nil {
		var codeOnly struct {
			Code string `json:"code"`
		}
		if json.Unmarshal(raw, &codeOnly) != nil {
			return workspace.RunWarning{}, false
		}
		e.Code, e.Message, e.Params = codeOnly.Code, "", nil
	}
	if e.Code == "" {
		return workspace.RunWarning{}, false
	}
	w := workspace.RunWarning{Code: e.Code, Message: e.Message}
	for k, v := range e.Params {
		if text, ok := scalarText(v); ok {
			if w.Params == nil {
				w.Params = map[string]string{}
			}
			w.Params[k] = text
		}
	}
	return w, true
}

// scalarText is a JSON scalar as text: a string's value, a number or bool as
// written, null as "". Objects and arrays have none.
func scalarText(v json.RawMessage) (string, bool) {
	var s string
	if json.Unmarshal(v, &s) == nil {
		return s, true
	}
	t := strings.TrimSpace(string(v))
	if t == "" || t[0] == '{' || t[0] == '[' {
		return "", false
	}
	if t == "null" {
		return "", true
	}
	return t, true
}

// isConnectionGone reports whether err is the foreign key on
// pipelines.connection_id refusing a write (23503): the connection the
// write's subquery found (connectionOf) was deleted before the write
// committed. The delete holds the connection's row lock until it commits, and
// the key check waits for it.
func isConnectionGone(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == pgerrcode.ForeignKeyViolation &&
		pgErr.ConstraintName == "pipelines_connection_id_fkey"
}

// isUniqueViolation checks if a PostgreSQL error is a unique constraint violation (23505).
func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == pgerrcode.UniqueViolation
}
