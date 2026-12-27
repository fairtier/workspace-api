package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

func (r *Repository) CreateTransformation(ctx context.Context, t *workspace.Transformation) error {
	if t.DisplayName == "" {
		t.DisplayName = t.Name
	}
	encCreds, err := r.encryptCredentials(t.GitCredentials)
	if err != nil {
		return fmt.Errorf("postgres: encrypt credentials: %w", err)
	}

	schemas, err := marshalSchemas(t.Schemas)
	if err != nil {
		return err
	}

	err = r.DB.QueryRowContext(ctx,
		`INSERT INTO transformations (customer_slug, name, display_name, repo_url, repo_ref, git_credentials, schedule, trigger_after_pipeline_id, dbt_selector, enabled, created_at, updated_at, schemas)
		 VALUES ($1, $2, $13, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		 RETURNING id, version`,
		t.CustomerSlug, t.Name, t.RepoURL, t.RepoRef, encCreds,
		t.Schedule, nullUUID(string(t.TriggerAfterPipelineID)), t.DBTSelector, t.Enabled, t.CreatedAt, t.UpdatedAt, schemas,
		t.DisplayName,
	).Scan(&t.ID, &t.Version)
	if err != nil {
		if isUniqueViolation(err) {
			return workspace.ErrTransformationAlreadyExists
		}
		return fmt.Errorf("postgres: create transformation: %w", err)
	}
	return nil
}

func (r *Repository) GetTransformation(ctx context.Context, id workspace.TransformationID) (*workspace.Transformation, error) {
	return r.getTransformation(ctx, `WHERE t.id = $1`, id)
}

// GetTransformationByName returns a workspace's transformation by its name
// (slug).
func (r *Repository) GetTransformationByName(ctx context.Context, customerSlug, name string) (*workspace.Transformation, error) {
	return r.getTransformation(ctx, `WHERE t.customer_slug = $1 AND t.name = $2`, customerSlug, name)
}

func (r *Repository) getTransformation(ctx context.Context, where string, args ...any) (*workspace.Transformation, error) {
	var t workspace.Transformation
	var storedCreds string
	var triggerPipeline sql.NullString
	var schemas []byte
	err := r.DB.QueryRowContext(ctx,
		`SELECT t.id, t.customer_slug, t.name, t.display_name, t.repo_url, t.repo_ref, t.git_credentials, t.schedule,
		        t.trigger_after_pipeline_id, COALESCE(tp.name, ''), t.dbt_selector, t.enabled, t.created_at, t.updated_at, t.schemas, t.version
		 FROM transformations t
		 LEFT JOIN pipelines tp ON tp.id = t.trigger_after_pipeline_id `+where,
		args...,
	).Scan(&t.ID, &t.CustomerSlug, &t.Name, &t.DisplayName, &t.RepoURL, &t.RepoRef, &storedCreds,
		&t.Schedule, &triggerPipeline, &t.TriggerAfterPipelineName, &t.DBTSelector, &t.Enabled, &t.CreatedAt, &t.UpdatedAt, &schemas, &t.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, workspace.ErrTransformationNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("postgres: get transformation: %w", err)
	}

	t.TriggerAfterPipelineID = workspace.PipelineID(triggerPipeline.String)
	if t.Schemas, err = unmarshalSchemas(schemas); err != nil {
		return nil, err
	}
	t.GitCredentials, err = r.decryptCredentials(storedCreds)
	if err != nil {
		return nil, fmt.Errorf("postgres: decrypt credentials: %w", err)
	}
	return &t, nil
}

func (r *Repository) ListTransformationsByCustomer(ctx context.Context, customerSlug string) ([]workspace.Transformation, error) {
	// LEFT JOIN LATERAL the most recent run (any status) per transformation so
	// the list view can show real last-run status/time without N+1 lookups.
	rows, err := r.DB.QueryContext(ctx,
		`SELECT t.id, t.customer_slug, t.name, t.display_name, t.repo_url, t.repo_ref, t.schedule,
		        t.trigger_after_pipeline_id, COALESCE(tp.name, ''), t.dbt_selector, t.enabled, t.created_at, t.updated_at,
		        lr.last_run_time, lr.last_run_status, t.schemas, t.version
		 FROM transformations t
		 LEFT JOIN pipelines tp ON tp.id = t.trigger_after_pipeline_id
		 LEFT JOIN LATERAL (
		     SELECT COALESCE(started_at, created_at) AS last_run_time, status AS last_run_status
		     FROM transformation_runs
		     WHERE transformation_id = t.id
		     ORDER BY created_at DESC
		     LIMIT 1
		 ) lr ON true
		 WHERE t.customer_slug = $1 ORDER BY t.created_at`,
		customerSlug,
	)
	if err != nil {
		return nil, fmt.Errorf("postgres: list transformations: %w", err)
	}
	defer rows.Close()

	var transformations []workspace.Transformation
	for rows.Next() {
		var t workspace.Transformation
		var triggerPipeline sql.NullString
		var lastRunTime sql.NullTime
		var lastRunStatus sql.NullString
		var schemas []byte
		if err := rows.Scan(&t.ID, &t.CustomerSlug, &t.Name, &t.DisplayName, &t.RepoURL, &t.RepoRef, &t.Schedule,
			&triggerPipeline, &t.TriggerAfterPipelineName, &t.DBTSelector, &t.Enabled, &t.CreatedAt, &t.UpdatedAt,
			&lastRunTime, &lastRunStatus, &schemas, &t.Version); err != nil {
			return nil, fmt.Errorf("postgres: scan transformation: %w", err)
		}
		t.TriggerAfterPipelineID = workspace.PipelineID(triggerPipeline.String)
		var err error
		if t.Schemas, err = unmarshalSchemas(schemas); err != nil {
			return nil, err
		}
		if lastRunTime.Valid {
			lt := lastRunTime.Time
			t.LastRunTime = &lt
		}
		t.LastRunStatus = lastRunStatus.String
		transformations = append(transformations, t)
	}
	return transformations, rows.Err()
}

func (r *Repository) UpdateTransformation(ctx context.Context, t *workspace.Transformation) error {
	encCreds, err := r.encryptUnchanged(ctx, `SELECT git_credentials FROM transformations WHERE id = $1`, t.ID, t.GitCredentials)
	if err != nil {
		return fmt.Errorf("postgres: encrypt credentials: %w", err)
	}

	schemas, err := marshalSchemas(t.Schemas)
	if err != nil {
		return err
	}

	err = r.DB.QueryRowContext(ctx,
		`UPDATE transformations SET display_name = $1, repo_url = $2, repo_ref = $3, git_credentials = $4, schedule = $5, trigger_after_pipeline_id = $6, dbt_selector = $7, enabled = $8, updated_at = $9, schemas = $10
		 WHERE id = $11 AND (NOT $12 OR version = $13)
		 RETURNING version`,
		t.DisplayName, t.RepoURL, t.RepoRef, encCreds,
		t.Schedule, nullUUID(string(t.TriggerAfterPipelineID)), t.DBTSelector, t.Enabled, t.UpdatedAt, schemas, t.ID,
		t.IfVersion.Set(), t.IfVersion.Version(),
	).Scan(&t.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return writeRefused(ctx, r.DB, "transformation", t.IfVersion, workspace.ErrTransformationNotFound,
			`SELECT version FROM transformations WHERE id = $1`, t.ID)
	}
	if err != nil {
		if isUniqueViolation(err) {
			return workspace.ErrTransformationAlreadyExists
		}
		return fmt.Errorf("postgres: update transformation: %w", err)
	}
	return nil
}

// SetTransformationEnabled sets only the enabled flag, unless pre names a
// version the transformation is not at (*workspace.ErrVersionConflict).
func (r *Repository) SetTransformationEnabled(ctx context.Context, id workspace.TransformationID, enabled bool, at time.Time, pre workspace.Precondition) (int64, error) {
	var version int64
	err := r.DB.QueryRowContext(ctx,
		`UPDATE transformations SET enabled = $1, updated_at = $2 WHERE id = $3 AND (NOT $4 OR version = $5) RETURNING version`,
		enabled, at, id, pre.Set(), pre.Version()).Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, writeRefused(ctx, r.DB, "transformation", pre, workspace.ErrTransformationNotFound,
			`SELECT version FROM transformations WHERE id = $1`, id)
	}
	if err != nil {
		return 0, fmt.Errorf("postgres: set transformation enabled: %w", err)
	}
	return version, nil
}

// DeleteTransformation deletes a transformation, its run history with it,
// unless pre names a version the row is not at once locked
// (*workspace.ErrVersionConflict). A
// transformation a workflow step still runs is refused (*workspace.ErrInUse):
// the row is locked FOR UPDATE before the steps are read, so a step added
// concurrently is either seen or fails its foreign key once the row is gone.
func (r *Repository) DeleteTransformation(ctx context.Context, id workspace.TransformationID, pre workspace.Precondition) error {
	return r.inTx(ctx, func(tx *sql.Tx) error {
		var version int64
		err := tx.QueryRowContext(ctx,
			`SELECT version FROM transformations WHERE id = $1 FOR UPDATE`, id).Scan(&version)
		if errors.Is(err, sql.ErrNoRows) {
			return workspace.ErrTransformationNotFound
		}
		if err != nil {
			return fmt.Errorf("postgres: delete transformation: %w", err)
		}
		if err := pre.Check("transformation", version); err != nil {
			return err
		}
		dependants, err := transformationDependants(ctx, tx, id)
		if err != nil {
			return err
		}
		if err := workspace.InUse(dependants); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM transformations WHERE id = $1`, id); err != nil {
			return fmt.Errorf("postgres: delete transformation: %w", err)
		}
		return nil
	})
}

// TransformationDependants lists what still names a transformation, by the
// query DeleteTransformation refuses on.
func (r *Repository) TransformationDependants(ctx context.Context, id workspace.TransformationID) ([]workspace.Dependant, error) {
	return transformationDependants(ctx, r.DB, id)
}

func (r *Repository) GetEnabledTransformations(ctx context.Context, customerSlug string) ([]workspace.Transformation, error) {
	rows, err := r.DB.QueryContext(ctx,
		`SELECT t.id, t.customer_slug, t.name, t.display_name, t.repo_url, t.repo_ref, t.git_credentials,
		        t.schedule, t.trigger_after_pipeline_id, t.dbt_selector, t.enabled, t.created_at, t.updated_at,
		        COALESCE(pr.id::text, '') AS pending_run_id,
		        lr.last_run_at, COALESCE(tp.name, '')
		 FROM transformations t
		 LEFT JOIN pipelines tp ON tp.id = t.trigger_after_pipeline_id
		 LEFT JOIN LATERAL (
		     SELECT r.id FROM transformation_runs r
		     WHERE r.transformation_id = t.id AND r.status = 'pending'
		     ORDER BY r.created_at ASC
		     LIMIT 1
		 ) pr ON true
		 LEFT JOIN LATERAL (
		     SELECT r.created_at AS last_run_at FROM transformation_runs r
		     WHERE r.transformation_id = t.id AND r.status = 'success'
		     ORDER BY r.created_at DESC
		     LIMIT 1
		 ) lr ON true
		 -- Deliberately stricter than GetEnabledPipelines, which also serves a
		 -- disabled pipeline that has a pending run: for a transformation,
		 -- disabled means it never runs — by schedule, by chain, or by
		 -- trigger. The worker matches (main._should_run).
		 WHERE t.customer_slug = $1 AND t.enabled = true
		 ORDER BY t.created_at`,
		customerSlug,
	)
	if err != nil {
		return nil, fmt.Errorf("postgres: get enabled transformations: %w", err)
	}
	defer rows.Close()

	var transformations []workspace.Transformation
	for rows.Next() {
		var t workspace.Transformation
		var storedCreds string
		var triggerPipeline sql.NullString
		var pendingRunID string
		var lastRunAt sql.NullTime
		if err := rows.Scan(&t.ID, &t.CustomerSlug, &t.Name, &t.DisplayName, &t.RepoURL, &t.RepoRef, &storedCreds,
			&t.Schedule, &triggerPipeline, &t.DBTSelector, &t.Enabled, &t.CreatedAt, &t.UpdatedAt,
			&pendingRunID, &lastRunAt, &t.TriggerAfterPipelineName); err != nil {
			return nil, fmt.Errorf("postgres: scan enabled transformation: %w", err)
		}
		t.TriggerAfterPipelineID = workspace.PipelineID(triggerPipeline.String)
		t.GitCredentials, err = r.decryptCredentials(storedCreds)
		if err != nil {
			return nil, fmt.Errorf("postgres: decrypt credentials for transformation %s: %w", t.ID, err)
		}
		t.PendingRunID = pendingRunID
		t.TriggerNow = pendingRunID != ""
		if lastRunAt.Valid {
			t.LastRunAt = &lastRunAt.Time
		}
		transformations = append(transformations, t)
	}
	return transformations, rows.Err()
}

func (r *Repository) CreateTransformationRun(ctx context.Context, run *workspace.TransformationRun) error {
	if run.CreatedAt.IsZero() {
		run.CreatedAt = time.Now()
	}
	// Caller-supplied id honoured for the same reason as pipeline runs: the
	// box worker records the run locally and reports that id back.
	err := r.DB.QueryRowContext(ctx,
		`INSERT INTO transformation_runs (id, transformation_id, status, started_at, completed_at, commit_sha, models_total, models_failed, tests_total, tests_failed, model_results, error_message, created_at)
		 VALUES (COALESCE($1::uuid, gen_random_uuid()), $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		 RETURNING id`,
		nullUUID(run.ID), run.TransformationID, run.Status, run.StartedAt, run.CompletedAt, run.CommitSHA,
		run.ModelsTotal, run.ModelsFailed, run.TestsTotal, run.TestsFailed,
		jsonArrayOrEmpty(run.ModelResults), run.ErrorMessage, run.CreatedAt,
	).Scan(&run.ID)
	if err != nil {
		return fmt.Errorf("postgres: create transformation run: %w", err)
	}
	return nil
}

func (r *Repository) UpdateTransformationRun(ctx context.Context, run *workspace.TransformationRun) error {
	res, err := r.DB.ExecContext(ctx,
		`UPDATE transformation_runs
		 SET status = $1, started_at = COALESCE($2, started_at),
		     completed_at = COALESCE($3, completed_at),
		     commit_sha = $4, models_total = $5, models_failed = $6,
		     tests_total = $7, tests_failed = $8, model_results = $9,
		     error_message = $10
		 WHERE id = $11 AND transformation_id = $12
		   AND NOT (`+finishedRun+` AND $1 IN ('pending', 'running'))`,
		run.Status, run.StartedAt, run.CompletedAt, run.CommitSHA,
		run.ModelsTotal, run.ModelsFailed, run.TestsTotal, run.TestsFailed,
		jsonArrayOrEmpty(run.ModelResults), run.ErrorMessage, run.ID, run.TransformationID,
	)
	if err != nil {
		return fmt.Errorf("postgres: update transformation run: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return r.unchangedRun(ctx, "transformation_runs", "transformation_id", run.ID, string(run.TransformationID), workspace.ErrTransformationRunNotFound)
	}
	return nil
}

// transformationRunColumns are the columns scanTransformationRuns reads.
const transformationRunColumns = `id, transformation_id, status, started_at, completed_at, commit_sha, models_total, models_failed, tests_total, tests_failed, model_results, error_message, created_at`

func (r *Repository) ListRecentTransformationRuns(ctx context.Context, id workspace.TransformationID, limit int) ([]workspace.TransformationRun, error) {
	rows, err := r.DB.QueryContext(ctx,
		`SELECT `+transformationRunColumns+`
		 FROM transformation_runs WHERE transformation_id = $1 ORDER BY created_at DESC LIMIT $2`,
		id, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("postgres: list recent transformation runs: %w", err)
	}
	return scanTransformationRuns(rows)
}

// GetTransformationRun returns one transformation run by id;
// workspace.ErrTransformationRunNotFound when there is none.
func (r *Repository) GetTransformationRun(ctx context.Context, id string) (*workspace.TransformationRun, error) {
	rows, err := r.DB.QueryContext(ctx, `SELECT `+transformationRunColumns+` FROM transformation_runs WHERE id = $1`, id)
	if err != nil {
		return nil, fmt.Errorf("postgres: get transformation run: %w", err)
	}
	runs, err := scanTransformationRuns(rows)
	if err != nil {
		return nil, err
	}
	if len(runs) == 0 {
		return nil, workspace.ErrTransformationRunNotFound
	}
	return &runs[0], nil
}

// scanTransformationRuns reads transformationRunColumns rows and closes them.
func scanTransformationRuns(rows *sql.Rows) ([]workspace.TransformationRun, error) {
	defer rows.Close()
	var runs []workspace.TransformationRun
	for rows.Next() {
		var run workspace.TransformationRun
		var startedAt, completedAt sql.NullTime
		var modelResults []byte
		if err := rows.Scan(&run.ID, &run.TransformationID, &run.Status, &startedAt, &completedAt,
			&run.CommitSHA, &run.ModelsTotal, &run.ModelsFailed, &run.TestsTotal, &run.TestsFailed,
			&modelResults, &run.ErrorMessage, &run.CreatedAt); err != nil {
			return nil, fmt.Errorf("postgres: scan transformation run: %w", err)
		}
		if startedAt.Valid {
			run.StartedAt = &startedAt.Time
		}
		if completedAt.Valid {
			run.CompletedAt = &completedAt.Time
		}
		run.ModelResults = modelResults
		runs = append(runs, run)
	}
	return runs, rows.Err()
}

// FailStuckTransformationRuns marks transformation runs orphaned in
// "running" past olderThan as "failed" and returns them. Staleness is
// measured from the later of started_at and created_at, as for pipeline runs
// (FailStuckRunningRuns): a run Run-now queued hours before the worker got
// to it carries an old created_at, but the worker stamps started_at when it
// really begins. A non-empty customerSlug scopes the sweep to that
// workspace's transformations (transformation_runs carries no slug of its
// own, so the scope goes through the join). A run whose cancel was requested
// (migration 000033) ends "cancelled" with workspace.StuckRunCancelledMessage,
// as for pipeline runs. See workspace.TransformationStuckRunSweeper.
func (r *Repository) FailStuckTransformationRuns(ctx context.Context, customerSlug string, olderThan time.Duration, message string) ([]workspace.TransformationRun, error) {
	cutoff := time.Now().Add(-olderThan)
	rows, err := r.DB.QueryContext(ctx,
		`UPDATE transformation_runs r
		    SET status = CASE WHEN r.cancel_requested_at IS NULL THEN 'failed' ELSE 'cancelled' END,
		        completed_at = now(),
		        error_message = CASE WHEN r.cancel_requested_at IS NULL THEN $3 ELSE $4 END
		   FROM transformations t
		  WHERE t.id = r.transformation_id
		    AND r.status = 'running'
		    AND GREATEST(r.started_at, r.created_at) < $1
		    AND ($2 = '' OR t.customer_slug = $2)
		RETURNING r.id, r.transformation_id, r.status, r.started_at, r.completed_at, r.commit_sha,
		          r.models_total, r.models_failed, r.tests_total, r.tests_failed, r.model_results,
		          r.error_message, r.created_at`,
		cutoff, customerSlug, message, workspace.StuckRunCancelledMessage,
	)
	if err != nil {
		return nil, fmt.Errorf("postgres: fail stuck transformation runs: %w", err)
	}
	defer rows.Close()

	var runs []workspace.TransformationRun
	for rows.Next() {
		var run workspace.TransformationRun
		var startedAt, completedAt sql.NullTime
		var modelResults []byte
		if err := rows.Scan(&run.ID, &run.TransformationID, &run.Status, &startedAt, &completedAt,
			&run.CommitSHA, &run.ModelsTotal, &run.ModelsFailed, &run.TestsTotal, &run.TestsFailed,
			&modelResults, &run.ErrorMessage, &run.CreatedAt); err != nil {
			return nil, fmt.Errorf("postgres: scan stuck transformation run: %w", err)
		}
		if startedAt.Valid {
			run.StartedAt = &startedAt.Time
		}
		if completedAt.Valid {
			run.CompletedAt = &completedAt.Time
		}
		run.ModelResults = modelResults
		runs = append(runs, run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: fail stuck transformation runs: %w", err)
	}
	return runs, nil
}

// ClaimTransformationRunFailure is ClaimPipelineRunFailure for
// transformation runs.
func (r *Repository) ClaimTransformationRunFailure(ctx context.Context, runID string) (bool, error) {
	return r.claimRunOutcome(ctx, claimTransformationFailure, runID)
}

// ClaimTransformationRunSuccess is ClaimPipelineRunSuccess for
// transformation runs.
func (r *Repository) ClaimTransformationRunSuccess(ctx context.Context, runID string) (bool, error) {
	return r.claimRunOutcome(ctx, claimTransformationSuccess, runID)
}

// GetPendingTransformationRun returns the oldest run still in "pending", or
// (nil, nil) when none is queued.
func (r *Repository) GetPendingTransformationRun(ctx context.Context, id workspace.TransformationID) (*workspace.TransformationRun, error) {
	var run workspace.TransformationRun
	var startedAt, completedAt sql.NullTime
	var modelResults []byte
	err := r.DB.QueryRowContext(ctx,
		`SELECT id, transformation_id, status, started_at, completed_at, commit_sha, models_total, models_failed, tests_total, tests_failed, model_results, error_message, created_at
		 FROM transformation_runs WHERE transformation_id = $1 AND status = 'pending' ORDER BY created_at ASC LIMIT 1`,
		id,
	).Scan(&run.ID, &run.TransformationID, &run.Status, &startedAt, &completedAt,
		&run.CommitSHA, &run.ModelsTotal, &run.ModelsFailed, &run.TestsTotal, &run.TestsFailed,
		&modelResults, &run.ErrorMessage, &run.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("postgres: get pending transformation run: %w", err)
	}
	if startedAt.Valid {
		run.StartedAt = &startedAt.Time
	}
	if completedAt.Valid {
		run.CompletedAt = &completedAt.Time
	}
	run.ModelResults = modelResults
	return &run, nil
}

// nullUUID maps an empty string to SQL NULL so it can be inserted into a
// nullable UUID column.
func nullUUID(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// jsonArrayOrEmpty returns the raw JSON bytes, defaulting to "[]" so the
// JSONB column never receives an empty string.
func jsonArrayOrEmpty(raw []byte) []byte {
	if len(raw) == 0 {
		return []byte("[]")
	}
	return raw
}

// marshalSchemas stores a transformation's schemas as a JSON array; nil is
// stored as [] so the column never holds null.
func marshalSchemas(schemas []string) ([]byte, error) {
	if schemas == nil {
		schemas = []string{}
	}
	b, err := json.Marshal(schemas)
	if err != nil {
		return nil, fmt.Errorf("postgres: marshal schemas: %w", err)
	}
	return b, nil
}

func unmarshalSchemas(b []byte) ([]string, error) {
	var schemas []string
	if len(b) == 0 {
		return nil, nil
	}
	if err := json.Unmarshal(b, &schemas); err != nil {
		return nil, fmt.Errorf("postgres: unmarshal schemas: %w", err)
	}
	if len(schemas) == 0 {
		return nil, nil
	}
	return schemas, nil
}

// ReserveTransformationNamespace records a namespace as made for
// transformations (workspace.TransformationNamespaceStore), replacing the id
// of a name recorded already.
func (r *Repository) ReserveTransformationNamespace(ctx context.Context, customerSlug, name, namespaceID string) error {
	_, err := r.DB.ExecContext(ctx,
		`INSERT INTO transformation_namespaces (customer_slug, name, namespace_id) VALUES ($1, lower($2), $3)
		 ON CONFLICT (customer_slug, name) DO UPDATE SET namespace_id = EXCLUDED.namespace_id`,
		customerSlug, name, namespaceID,
	)
	if err != nil {
		return fmt.Errorf("postgres: reserve transformation namespace: %w", err)
	}
	return nil
}

// TransformationImportClosed reports whether the import of namespaces dbt
// made itself has closed for good for a workspace.
func (r *Repository) TransformationImportClosed(ctx context.Context, customerSlug string) (bool, error) {
	var closed bool
	err := r.DB.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM transformation_import_closed WHERE customer_slug = $1)`,
		customerSlug,
	).Scan(&closed)
	if err != nil {
		return false, fmt.Errorf("postgres: read transformation import state: %w", err)
	}
	return closed, nil
}

// CloseTransformationImport closes that import for good.
func (r *Repository) CloseTransformationImport(ctx context.Context, customerSlug string) error {
	_, err := r.DB.ExecContext(ctx,
		`INSERT INTO transformation_import_closed (customer_slug) VALUES ($1) ON CONFLICT DO NOTHING`,
		customerSlug,
	)
	if err != nil {
		return fmt.Errorf("postgres: close transformation import: %w", err)
	}
	return nil
}

// ReservedTransformationNamespaces returns a workspace's recorded namespaces,
// name -> id.
func (r *Repository) ReservedTransformationNamespaces(ctx context.Context, customerSlug string) (map[string]string, error) {
	rows, err := r.DB.QueryContext(ctx,
		`SELECT name, namespace_id FROM transformation_namespaces WHERE customer_slug = $1`,
		customerSlug,
	)
	if err != nil {
		return nil, fmt.Errorf("postgres: list transformation namespaces: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := make(map[string]string)
	for rows.Next() {
		var name, id string
		if err := rows.Scan(&name, &id); err != nil {
			return nil, fmt.Errorf("postgres: scan transformation namespace: %w", err)
		}
		out[name] = id
	}
	return out, rows.Err()
}
