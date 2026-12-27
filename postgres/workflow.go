package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// queryer is what both *sql.DB and *sql.Tx offer, so step loading works
// inside and outside a transaction.
type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func (r *Repository) CreateWorkflow(ctx context.Context, w *workspace.Workflow) error {
	if w.DisplayName == "" {
		w.DisplayName = w.Name
	}
	return r.inTx(ctx, func(tx *sql.Tx) error {
		err := tx.QueryRowContext(ctx,
			`INSERT INTO workflows (customer_slug, name, display_name, description, schedule, enabled, created_at, updated_at)
			 VALUES ($1, $2, $8, $3, $4, $5, $6, $7)
			 RETURNING id`,
			w.CustomerSlug, w.Name, w.Description, w.Schedule, w.Enabled, w.CreatedAt, w.UpdatedAt, w.DisplayName,
		).Scan(&w.ID)
		if err != nil {
			if isUniqueViolation(err) {
				return workspace.ErrWorkflowAlreadyExists
			}
			return fmt.Errorf("postgres: create workflow: %w", err)
		}
		if err := insertWorkflowSteps(ctx, tx, w.ID, w.Steps); err != nil {
			return err
		}
		return readWorkflowVersion(ctx, tx, w)
	})
}

// readWorkflowVersion reads the version a write in tx left the workflow at:
// its steps move it after the row is written.
func readWorkflowVersion(ctx context.Context, tx *sql.Tx, w *workspace.Workflow) error {
	if err := tx.QueryRowContext(ctx, `SELECT version FROM workflows WHERE id = $1`, w.ID).Scan(&w.Version); err != nil {
		return fmt.Errorf("postgres: read workflow version: %w", err)
	}
	return nil
}

// replaceChangedSteps writes w's steps unless they are the ones stored.
func replaceChangedSteps(ctx context.Context, tx *sql.Tx, w *workspace.Workflow) error {
	stored, err := loadWorkflowSteps(ctx, tx, []string{string(w.ID)})
	if err != nil {
		return err
	}
	if sameSteps(stored[w.ID], w.Steps) {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM workflow_steps WHERE workflow_id = $1`, w.ID); err != nil {
		return fmt.Errorf("postgres: clear workflow steps: %w", err)
	}
	return insertWorkflowSteps(ctx, tx, w.ID, w.Steps)
}

// sameSteps reports whether a workflow's stored steps are the ones to write.
func sameSteps(stored, steps []workspace.WorkflowStep) bool {
	if len(stored) != len(steps) {
		return false
	}
	for i := range steps {
		a, b := stored[i], steps[i]
		if a.Position != b.Position || a.Kind != b.Kind || a.PipelineID != b.PipelineID || a.TransformationID != b.TransformationID {
			return false
		}
		if a.Retries != b.Retries || a.RetryDelaySeconds != b.RetryDelaySeconds || a.StepOnFailure() != b.StepOnFailure() {
			return false
		}
	}
	return true
}

// UpdateWorkflow replaces a workflow's definition, steps included, unless
// w.IfVersion names a version it is not at (*workspace.ErrVersionConflict).
// Steps the workflow already has are left as they are, so a save that
// changes nothing leaves the version where it was.
func (r *Repository) UpdateWorkflow(ctx context.Context, w *workspace.Workflow) error {
	return r.inTx(ctx, func(tx *sql.Tx) error {
		var version int64
		err := tx.QueryRowContext(ctx,
			`UPDATE workflows SET display_name = $1, description = $2, schedule = $3, enabled = $4, updated_at = $5
			 WHERE id = $6 AND (NOT $7 OR version = $8)
			 RETURNING version`,
			w.DisplayName, w.Description, w.Schedule, w.Enabled, w.UpdatedAt, w.ID, w.IfVersion.Set(), w.IfVersion.Version(),
		).Scan(&version)
		if errors.Is(err, sql.ErrNoRows) {
			return writeRefused(ctx, tx, "workflow", w.IfVersion, workspace.ErrWorkflowNotFound,
				`SELECT version FROM workflows WHERE id = $1`, w.ID)
		}
		if err != nil {
			if isUniqueViolation(err) {
				return workspace.ErrWorkflowAlreadyExists
			}
			return fmt.Errorf("postgres: update workflow: %w", err)
		}
		if err := replaceChangedSteps(ctx, tx, w); err != nil {
			return err
		}
		return readWorkflowVersion(ctx, tx, w)
	})
}

// SetWorkflowEnabled sets only the enabled flag, unless pre names a version
// the workflow is not at (*workspace.ErrVersionConflict).
func (r *Repository) SetWorkflowEnabled(ctx context.Context, id workspace.WorkflowID, enabled bool, at time.Time, pre workspace.Precondition) (int64, error) {
	var version int64
	err := r.DB.QueryRowContext(ctx,
		`UPDATE workflows SET enabled = $1, updated_at = $2 WHERE id = $3 AND (NOT $4 OR version = $5) RETURNING version`,
		enabled, at, id, pre.Set(), pre.Version()).Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, writeRefused(ctx, r.DB, "workflow", pre, workspace.ErrWorkflowNotFound,
			`SELECT version FROM workflows WHERE id = $1`, id)
	}
	if err != nil {
		return 0, fmt.Errorf("postgres: set workflow enabled: %w", err)
	}
	return version, nil
}

func insertWorkflowSteps(ctx context.Context, tx *sql.Tx, id workspace.WorkflowID, steps []workspace.WorkflowStep) error {
	for _, s := range steps {
		_, err := tx.ExecContext(ctx,
			`INSERT INTO workflow_steps (workflow_id, position, kind, pipeline_id, transformation_id,
			     retries, retry_delay_seconds, on_failure)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
			id, s.Position, string(s.Kind), nullUUID(string(s.PipelineID)), nullUUID(string(s.TransformationID)),
			s.Retries, s.RetryDelaySeconds, s.StepOnFailure(),
		)
		if err != nil {
			return fmt.Errorf("postgres: insert workflow step %d: %w", s.Position, err)
		}
	}
	return nil
}

// DeleteWorkflow deletes a workflow, unless pre names a version it is not at
// (*workspace.ErrVersionConflict).
func (r *Repository) DeleteWorkflow(ctx context.Context, id workspace.WorkflowID, pre workspace.Precondition) error {
	res, err := r.DB.ExecContext(ctx, `DELETE FROM workflows WHERE id = $1 AND (NOT $2 OR version = $3)`,
		id, pre.Set(), pre.Version())
	if err != nil {
		return fmt.Errorf("postgres: delete workflow: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return writeRefused(ctx, r.DB, "workflow", pre, workspace.ErrWorkflowNotFound,
			`SELECT version FROM workflows WHERE id = $1`, id)
	}
	return nil
}

func (r *Repository) GetWorkflow(ctx context.Context, id workspace.WorkflowID) (*workspace.Workflow, error) {
	return r.getWorkflow(ctx, `WHERE id = $1`, id)
}

// GetWorkflowByName returns a workspace's workflow by its name (slug).
func (r *Repository) GetWorkflowByName(ctx context.Context, customerSlug, name string) (*workspace.Workflow, error) {
	return r.getWorkflow(ctx, `WHERE customer_slug = $1 AND name = $2`, customerSlug, name)
}

func (r *Repository) getWorkflow(ctx context.Context, where string, args ...any) (*workspace.Workflow, error) {
	var w workspace.Workflow
	err := r.DB.QueryRowContext(ctx,
		`SELECT id, customer_slug, name, display_name, description, schedule, enabled, created_at, updated_at, version
		 FROM workflows `+where, args...,
	).Scan(&w.ID, &w.CustomerSlug, &w.Name, &w.DisplayName, &w.Description, &w.Schedule, &w.Enabled, &w.CreatedAt, &w.UpdatedAt, &w.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, workspace.ErrWorkflowNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("postgres: get workflow: %w", err)
	}
	steps, err := loadWorkflowSteps(ctx, r.DB, []string{string(w.ID)})
	if err != nil {
		return nil, err
	}
	w.Steps = steps[w.ID]
	return &w, nil
}

func (r *Repository) ListWorkflowsByCustomer(ctx context.Context, customerSlug string) ([]workspace.Workflow, error) {
	// The most recent run of any status, as ListTransformationsByCustomer,
	// and — when it failed — its first failed step (the service trims the
	// error to one summary line, workspace.ErrorSummary).
	return r.queryWorkflows(ctx,
		`SELECT w.id, w.customer_slug, w.name, w.display_name, w.description, w.schedule, w.enabled, w.created_at, w.updated_at, w.version,
		        '' AS pending_run_id, lr.last_run_at, lr.last_run_status,
		        CASE WHEN lr.last_run_status = 'failed' THEN COALESCE(NULLIF(fs.error_message, ''), lr.error_message) ELSE '' END,
		        CASE WHEN lr.last_run_status = 'failed' THEN fs.position END,
		        CASE WHEN lr.last_run_status = 'failed' THEN COALESCE(fs.name, '') ELSE '' END,
		        ws.step_warnings, COALESCE(lr.id::text, ''), lr.cancel_requested_at
		 FROM workflows w
		 LEFT JOIN LATERAL (
		     SELECT id, COALESCE(started_at, created_at) AS last_run_at, status AS last_run_status, error_message, cancel_requested_at
		     FROM workflow_runs
		     WHERE workflow_id = w.id
		     ORDER BY created_at DESC, id DESC
		     LIMIT 1
		 ) lr ON true
		 LEFT JOIN LATERAL (
		     SELECT position, name, error_message
		     FROM workflow_step_runs
		     WHERE workflow_run_id = lr.id AND status = 'failed'
		     ORDER BY position
		     LIMIT 1
		 ) fs ON true
		 -- The warnings of each step of that run whose pipeline run has any,
		 -- in step order, joined as attachStepRuns joins them.
		 LEFT JOIN LATERAL (
		     SELECT jsonb_agg(pr.warnings ORDER BY sr.position) AS step_warnings
		     FROM workflow_step_runs sr
		     JOIN pipeline_runs pr ON pr.id = sr.pipeline_run_id AND pr.pipeline_id = sr.ref_id
		     WHERE sr.workflow_run_id = lr.id AND pr.warnings <> '[]'::jsonb
		 ) ws ON true
		 WHERE w.customer_slug = $1
		 ORDER BY w.created_at`,
		customerSlug)
}

func (r *Repository) GetEnabledWorkflows(ctx context.Context, customerSlug string) ([]workspace.Workflow, error) {
	// Served: enabled workflows, plus a disabled one with a pending run (a
	// Run-now outranks enabled, as for pipelines). The last-run baseline
	// skips pending rows: a queued run has not started anything yet.
	return r.queryWorkflows(ctx,
		`SELECT w.id, w.customer_slug, w.name, w.display_name, w.description, w.schedule, w.enabled, w.created_at, w.updated_at, w.version,
		        COALESCE(pr.id::text, '') AS pending_run_id, lr.last_run_at, lr.last_run_status,
		        '', NULL::int, '', NULL::jsonb, '', NULL::timestamptz
		 FROM workflows w
		 LEFT JOIN LATERAL (
		     SELECT r.id FROM workflow_runs r
		     WHERE r.workflow_id = w.id AND r.status = 'pending'
		     ORDER BY r.created_at ASC
		     LIMIT 1
		 ) pr ON true
		 LEFT JOIN LATERAL (
		     SELECT COALESCE(r.started_at, r.created_at) AS last_run_at, r.status AS last_run_status
		     FROM workflow_runs r
		     WHERE r.workflow_id = w.id AND r.status <> 'pending'
		       -- A run cancelled before it started ran nothing: it is no
		       -- schedule baseline (a Run-now queued and cancelled at 01:59
		       -- must not hold back the 02:00 slot).
		       AND NOT (r.status = 'cancelled' AND r.started_at IS NULL)
		     ORDER BY COALESCE(r.started_at, r.created_at) DESC
		     LIMIT 1
		 ) lr ON true
		 WHERE w.customer_slug = $1 AND (w.enabled = true OR pr.id IS NOT NULL)
		 ORDER BY w.created_at`,
		customerSlug)
}

// queryWorkflows runs a workflow list query whose columns are the workflow
// row plus pending_run_id, last_run_at, last_run_status, the failure
// summary (error, failed step position, name), the last run's warned
// steps' warnings (a JSON array of warning arrays, or NULL) and the last
// run's id and cancel_requested_at, then attaches steps.
func (r *Repository) queryWorkflows(ctx context.Context, query string, args ...any) ([]workspace.Workflow, error) {
	rows, err := r.DB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("postgres: list workflows: %w", err)
	}
	defer rows.Close()

	var workflows []workspace.Workflow
	var ids []string
	for rows.Next() {
		w, err := scanWorkflowListRow(rows)
		if err != nil {
			return nil, err
		}
		workflows = append(workflows, w)
		ids = append(ids, string(w.ID))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: list workflows: %w", err)
	}
	if len(ids) == 0 {
		return workflows, nil
	}

	steps, err := loadWorkflowSteps(ctx, r.DB, ids)
	if err != nil {
		return nil, err
	}
	for i := range workflows {
		workflows[i].Steps = steps[workflows[i].ID]
	}
	return workflows, nil
}

func scanWorkflowListRow(rows *sql.Rows) (workspace.Workflow, error) {
	var w workspace.Workflow
	var lastRunAt sql.NullTime
	var lastRunStatus, lastRunError, failedStepName sql.NullString
	var failedStepPos sql.NullInt32
	var stepWarnings []byte
	var lastRunCancel sql.NullTime
	if err := rows.Scan(&w.ID, &w.CustomerSlug, &w.Name, &w.DisplayName, &w.Description, &w.Schedule, &w.Enabled,
		&w.CreatedAt, &w.UpdatedAt, &w.Version, &w.PendingRunID, &lastRunAt, &lastRunStatus,
		&lastRunError, &failedStepPos, &failedStepName, &stepWarnings, &w.LastRunID, &lastRunCancel); err != nil {
		return w, fmt.Errorf("postgres: scan workflow: %w", err)
	}
	if stepWarnings != nil {
		w.SetLastRunWarnings(parseStepWarnings(string(w.ID), stepWarnings))
	}
	w.LastRunError, w.LastFailedStepName = lastRunError.String, failedStepName.String
	if failedStepPos.Valid {
		pos := int(failedStepPos.Int32)
		w.LastFailedStepPosition = &pos
	}
	w.TriggerNow = w.PendingRunID != ""
	if lastRunAt.Valid {
		t := lastRunAt.Time
		w.LastRunAt = &t
	}
	w.LastRunStatus = lastRunStatus.String
	w.LastRunCancelRequestedAt = timePtr(lastRunCancel)
	return w, nil
}

// parseStepWarnings reads the list query's step_warnings, one warnings
// array per step, each as parseRunWarnings reads a run's.
func parseStepWarnings(workflowID string, b []byte) [][]workspace.RunWarning {
	var steps []json.RawMessage
	if err := json.Unmarshal(b, &steps); err != nil {
		slog.Warn("postgres: workflow step warnings are not a JSON array, read as none", "workflow_id", workflowID, "error", err)
		return nil
	}
	out := make([][]workspace.RunWarning, 0, len(steps))
	for _, s := range steps {
		// parseRunWarnings logs under run_id; the list has no run id at hand.
		out = append(out, parseRunWarnings("last run of workflow "+workflowID, s))
	}
	return out
}

// loadWorkflowSteps returns the steps of the given workflows keyed by id, in
// position order, with the referenced row's current name and enabled flag.
func loadWorkflowSteps(ctx context.Context, q queryer, ids []string) (map[workspace.WorkflowID][]workspace.WorkflowStep, error) {
	rows, err := q.QueryContext(ctx,
		`SELECT s.workflow_id, s.position, s.kind,
		        COALESCE(s.pipeline_id::text, ''), COALESCE(s.transformation_id::text, ''),
		        COALESCE(p.display_name, t.display_name, ''), COALESCE(p.enabled, t.enabled, false),
		        COALESCE(p.name, t.name, ''),
		        s.retries, s.retry_delay_seconds, s.on_failure
		 FROM workflow_steps s
		 LEFT JOIN pipelines p ON p.id = s.pipeline_id
		 LEFT JOIN transformations t ON t.id = s.transformation_id
		 WHERE s.workflow_id = ANY($1::uuid[])
		 ORDER BY s.workflow_id, s.position`,
		ids,
	)
	if err != nil {
		return nil, fmt.Errorf("postgres: load workflow steps: %w", err)
	}
	defer rows.Close()

	out := make(map[workspace.WorkflowID][]workspace.WorkflowStep, len(ids))
	for rows.Next() {
		var id workspace.WorkflowID
		var s workspace.WorkflowStep
		var kind, pipelineID, transformationID string
		if err := rows.Scan(&id, &s.Position, &kind, &pipelineID, &transformationID, &s.Name, &s.RefEnabled, &s.RefName,
			&s.Retries, &s.RetryDelaySeconds, &s.OnFailure); err != nil {
			return nil, fmt.Errorf("postgres: scan workflow step: %w", err)
		}
		s.Kind = workspace.WorkflowStepKind(kind)
		s.PipelineID = workspace.PipelineID(pipelineID)
		s.TransformationID = workspace.TransformationID(transformationID)
		out[id] = append(out[id], s)
	}
	return out, rows.Err()
}

// --- Runs ---

func (r *Repository) GetPendingWorkflowRun(ctx context.Context, id workspace.WorkflowID) (*workspace.WorkflowRun, error) {
	runs, err := r.queryWorkflowRuns(ctx,
		`SELECT id, workflow_id, status, trigger, started_at, completed_at, error_message, created_at, cancel_requested_at
		 FROM workflow_runs WHERE workflow_id = $1 AND status = 'pending'
		 ORDER BY created_at ASC LIMIT 1`, id)
	if err != nil || len(runs) == 0 {
		return nil, err
	}
	return &runs[0], nil
}

func (r *Repository) CreateWorkflowRun(ctx context.Context, run *workspace.WorkflowRun) error {
	if run.CreatedAt.IsZero() {
		run.CreatedAt = time.Now()
	}
	err := r.DB.QueryRowContext(ctx,
		`INSERT INTO workflow_runs (id, workflow_id, status, trigger, started_at, completed_at, error_message, created_at)
		 VALUES (COALESCE($1::uuid, gen_random_uuid()), $2, $3, COALESCE(NULLIF($4, ''), 'schedule'), $5, $6, $7, $8)
		 RETURNING id, trigger`,
		nullUUID(run.ID), run.WorkflowID, run.Status, run.Trigger, run.StartedAt, run.CompletedAt, run.ErrorMessage, run.CreatedAt,
	).Scan(&run.ID, &run.Trigger)
	if err != nil {
		return fmt.Errorf("postgres: create workflow run: %w", err)
	}
	return nil
}

func (r *Repository) UpsertWorkflowRun(ctx context.Context, run *workspace.WorkflowRun) error {
	return r.inTx(ctx, func(tx *sql.Tx) error {
		if err := upsertWorkflowRunRow(ctx, tx, run); err != nil {
			return err
		}
		return upsertWorkflowStepRuns(ctx, tx, run)
	})
}

func upsertWorkflowStepRuns(ctx context.Context, tx *sql.Tx, run *workspace.WorkflowRun) error {
	for i, sr := range run.StepRuns {
		if err := checkStepPipelineRun(ctx, tx, i, sr); err != nil {
			return err
		}
		if err := upsertWorkflowStepRun(ctx, tx, run.ID, sr); err != nil {
			return err
		}
	}
	return nil
}

// FailStuckWorkflowRun implements workspace.WorkflowRepository: the sweep's
// decision is taken on the run as it is under its row lock, and written in
// the same transaction. A report of the run (UpsertWorkflowRun's upsert
// locks the same row) either committed before the lock, and fail judges what
// it wrote, or waits for this transaction and then overwrites the failure
// with its real outcome, as a late report always has.
func (r *Repository) FailStuckWorkflowRun(ctx context.Context, runID string, fail func(run *workspace.WorkflowRun) bool) (*workspace.WorkflowRun, error) {
	var failed *workspace.WorkflowRun
	err := r.inTx(ctx, func(tx *sql.Tx) error {
		runs, err := queryWorkflowRuns(ctx, tx,
			`SELECT id, workflow_id, status, trigger, started_at, completed_at, error_message, created_at, cancel_requested_at
			 FROM workflow_runs WHERE id = $1 AND status = 'running'
			 FOR NO KEY UPDATE`, runID)
		if err != nil || len(runs) == 0 {
			return err
		}
		if err := attachStepRuns(ctx, tx, runs); err != nil {
			return err
		}
		run := &runs[0]
		wasRunning := runningSteps(run)
		if !fail(run) {
			return nil
		}
		if err := writeSweptRun(ctx, tx, run, wasRunning); err != nil {
			return err
		}
		failed = run
		return nil
	})
	if err != nil {
		return nil, err
	}
	return failed, nil
}

// writeSweptRun writes the sweep's ending of run (still locked), its step
// runs, and for an unheeded cancel the cancel request of the steps' own runs.
func writeSweptRun(ctx context.Context, tx *sql.Tx, run *workspace.WorkflowRun, wasRunning map[int]bool) error {
	res, err := tx.ExecContext(ctx,
		`UPDATE workflow_runs SET status = $2, completed_at = $3, error_message = $4
		  WHERE id = $1 AND status = 'running'`,
		run.ID, run.Status, run.CompletedAt, run.ErrorMessage)
	if err != nil {
		return fmt.Errorf("postgres: fail stuck workflow run: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return fmt.Errorf("postgres: fail stuck workflow run: %d rows under the row lock (%v)", n, err)
	}
	if err := upsertWorkflowStepRuns(ctx, tx, run); err != nil {
		return err
	}
	return requestStepTargetRunCancels(ctx, tx, run, wasRunning)
}

// runningSteps are the positions of run's steps that are running.
func runningSteps(run *workspace.WorkflowRun) map[int]bool {
	out := map[int]bool{}
	for _, sr := range run.StepRuns {
		if sr.Status == workspace.RunStatusRunning {
			out[sr.Position] = true
		}
	}
	return out
}

// requestStepTargetRunCancels marks the runs of the steps in wasRunning
// that the sweep cancelled (requestStepTargetRunCancel).
func requestStepTargetRunCancels(ctx context.Context, tx *sql.Tx, run *workspace.WorkflowRun, wasRunning map[int]bool) error {
	for _, sr := range run.StepRuns {
		if wasRunning[sr.Position] && sr.Status == workspace.RunStatusCancelled {
			if err := requestStepTargetRunCancel(ctx, tx, sr); err != nil {
				return err
			}
		}
	}
	return nil
}

// requestStepTargetRunCancel stamps cancel_requested_at (migration 000033)
// on the pipeline or transformation run of a step the sweep cancelled (an
// unheeded cancel), in the sweep's transaction, and leaves it "running".
//
// The run is not ended here: the usual unheeded cancel is a worker that
// predates cancel and is still running the step, and a run ended now would
// leave its pipeline with no active run, so a Run now would queue a second
// load that the same worker runs after the first. Still running, the run
// stays the active one; the worker's final report records its real
// outcome, and if none comes the run's own stuck-run sweep ends it
// "cancelled", unannounced (FailStuckRunningRuns,
// FailStuckTransformationRuns), instead of failing and announcing it. Only a
// run still "running", of the step's own target: one that has finished
// keeps its outcome. The first stamp is kept.
func requestStepTargetRunCancel(ctx context.Context, tx *sql.Tx, sr workspace.WorkflowStepRun) error {
	var q, id string
	switch {
	case sr.Kind == workspace.StepKindPipeline && sr.PipelineRunID != "":
		q, id = `UPDATE pipeline_runs SET cancel_requested_at = COALESCE(cancel_requested_at, $3)
		          WHERE id = $1 AND pipeline_id = $2::uuid AND status = 'running'`, sr.PipelineRunID
	case sr.Kind == workspace.StepKindTransformation && sr.TransformationRunID != "":
		q, id = `UPDATE transformation_runs SET cancel_requested_at = COALESCE(cancel_requested_at, $3)
		          WHERE id = $1 AND transformation_id = $2::uuid AND status = 'running'`, sr.TransformationRunID
	default:
		return nil
	}
	if _, err := tx.ExecContext(ctx, q, id, sr.RefID, sr.CompletedAt); err != nil {
		return fmt.Errorf("postgres: request the cancel of step %d's run: %w", sr.Position, err)
	}
	return nil
}

// ClaimWorkflowRunFailure is ClaimPipelineRunFailure for workflow runs
// (workflow_runs.failure_announced_at, migration 000030).
func (r *Repository) ClaimWorkflowRunFailure(ctx context.Context, runID string) (bool, error) {
	return r.claimRunOutcome(ctx, claimWorkflowFailure, runID)
}

// CancelWorkflowRun implements workspace.WorkflowRepository: decided and
// written under the run's row lock, so a report that lands meanwhile is
// either seen (a run gone running is marked, not cancelled; one finished is
// refused) or waits and then meets the cancel: a running report of a
// cancelled run is dropped as late (finishedRun), and its answer carries the
// cancel.
func (r *Repository) CancelWorkflowRun(ctx context.Context, id workspace.WorkflowID, runID string, at time.Time, message string) (*workspace.WorkflowRun, error) {
	var out *workspace.WorkflowRun
	err := r.inTx(ctx, func(tx *sql.Tx) error {
		runs, err := queryWorkflowRuns(ctx, tx,
			`SELECT id, workflow_id, status, trigger, started_at, completed_at, error_message, created_at, cancel_requested_at
			 FROM workflow_runs WHERE id = $1 AND workflow_id = $2
			 FOR NO KEY UPDATE`, runID, id)
		if err != nil {
			return err
		}
		if len(runs) == 0 {
			return workspace.ErrWorkflowRunNotFound
		}
		run := &runs[0]
		switch {
		case workspace.RunFinished(run.Status):
			return workspace.ErrRunFinished
		case run.Status == workspace.RunStatusPending:
			_, err = tx.ExecContext(ctx,
				`UPDATE workflow_runs SET status = 'cancelled', completed_at = $2, error_message = $3, cancel_requested_at = $2
				  WHERE id = $1`, run.ID, at, message)
		case run.CancelRequestedAt == nil:
			_, err = tx.ExecContext(ctx,
				`UPDATE workflow_runs SET cancel_requested_at = $2 WHERE id = $1`, run.ID, at)
		}
		if err != nil {
			return fmt.Errorf("postgres: cancel workflow run: %w", err)
		}
		runs, err = queryWorkflowRuns(ctx, tx,
			`SELECT id, workflow_id, status, trigger, started_at, completed_at, error_message, created_at, cancel_requested_at
			 FROM workflow_runs WHERE id = $1`, runID)
		if err != nil {
			return err
		}
		if err := attachStepRuns(ctx, tx, runs); err != nil {
			return err
		}
		out = &runs[0]
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// WorkflowRunCancelRequested implements workspace.WorkflowRepository.
func (r *Repository) WorkflowRunCancelRequested(ctx context.Context, runID string) (bool, error) {
	var cancel bool
	err := r.DB.QueryRowContext(ctx,
		`SELECT status = 'cancelled' OR cancel_requested_at IS NOT NULL FROM workflow_runs WHERE id = $1`, runID,
	).Scan(&cancel)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("postgres: read workflow run cancel: %w", err)
	}
	return cancel, nil
}

// upsertWorkflowRunRow writes the run row. The conflict WHERE refuses to
// move a run id to another workflow (ErrWorkflowRunNotFound), to move a
// finished run back to pending or running (workspace.ErrRunFinished: a late
// progress report), and to move a cancelled run to any other status
// (ErrRunFinished too): a person stopped it, and the final report of a
// worker that did not hear of it (one that predates cancel, a run cancelled
// while it was being picked up) or the server's own failure of a stranded
// run must not turn it into a failure that is then announced. Both are checked on the row as the conflict finds it, so
// a final report that inserts the row first, concurrently, is not undone.
func upsertWorkflowRunRow(ctx context.Context, tx *sql.Tx, run *workspace.WorkflowRun) error {
	var id string
	err := tx.QueryRowContext(ctx,
		`INSERT INTO workflow_runs (id, workflow_id, status, trigger, started_at, completed_at, error_message, created_at)
		 VALUES ($1, $2, $3, COALESCE(NULLIF($4, ''), 'schedule'), $5, $6, $7, now())
		 ON CONFLICT (id) DO UPDATE SET
		     status = EXCLUDED.status,
		     trigger = CASE WHEN $4 = '' THEN workflow_runs.trigger ELSE EXCLUDED.trigger END,
		     started_at = COALESCE(EXCLUDED.started_at, workflow_runs.started_at),
		     completed_at = EXCLUDED.completed_at,
		     error_message = EXCLUDED.error_message
		 WHERE workflow_runs.workflow_id = EXCLUDED.workflow_id
		   AND NOT (workflow_runs.`+finishedRun+` AND EXCLUDED.status IN ('pending', 'running'))
		   AND NOT (workflow_runs.status = 'cancelled' AND EXCLUDED.status <> 'cancelled')
		 RETURNING id`,
		run.ID, run.WorkflowID, run.Status, run.Trigger, run.StartedAt, run.CompletedAt, run.ErrorMessage,
	).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		// The conflict's row lock is held: the row is as the WHERE saw it.
		var sameWorkflow bool
		if err := tx.QueryRowContext(ctx,
			`SELECT workflow_id = $2 FROM workflow_runs WHERE id = $1`, run.ID, run.WorkflowID,
		).Scan(&sameWorkflow); err != nil {
			return fmt.Errorf("postgres: upsert workflow run: %w", err)
		}
		if sameWorkflow {
			return workspace.ErrRunFinished
		}
		return workspace.ErrWorkflowRunNotFound
	}
	if err != nil {
		return fmt.Errorf("postgres: upsert workflow run: %w", err)
	}
	return nil
}

// checkStepPipelineRun refuses a pipeline step's pipeline_run_id that is a
// run of another pipeline: the step would show that run's warnings and link
// it as its own. A run with no row yet passes; the worker may report it
// after the step, and the reads' join checks the pipeline again.
func checkStepPipelineRun(ctx context.Context, tx *sql.Tx, i int, sr workspace.WorkflowStepRun) error {
	if sr.Kind != workspace.StepKindPipeline || sr.PipelineRunID == "" {
		return nil
	}
	var foreign bool
	err := tx.QueryRowContext(ctx,
		`SELECT pipeline_id <> $2::uuid FROM pipeline_runs WHERE id = $1`,
		sr.PipelineRunID, sr.RefID,
	).Scan(&foreign)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("postgres: check workflow step run %d pipeline run: %w", sr.Position, err)
	}
	if foreign {
		return &workspace.ErrInvalidWorkflow{
			Field: fmt.Sprintf("step_runs[%d].pipeline_run_id", i),
			Msg:   "pipeline_run_id is a run of another pipeline than the step's",
		}
	}
	return nil
}

func upsertWorkflowStepRun(ctx context.Context, tx *sql.Tx, runID string, sr workspace.WorkflowStepRun) error {
	_, err := tx.ExecContext(ctx,
		`INSERT INTO workflow_step_runs (workflow_run_id, position, kind, ref_id, name, status,
		     pipeline_run_id, transformation_run_id, started_at, completed_at, error_message, attempt, max_attempts)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		 ON CONFLICT (workflow_run_id, position) DO UPDATE SET
		     kind = EXCLUDED.kind,
		     ref_id = EXCLUDED.ref_id,
		     name = EXCLUDED.name,
		     status = EXCLUDED.status,
		     pipeline_run_id = COALESCE(EXCLUDED.pipeline_run_id, workflow_step_runs.pipeline_run_id),
		     transformation_run_id = COALESCE(EXCLUDED.transformation_run_id, workflow_step_runs.transformation_run_id),
		     started_at = COALESCE(EXCLUDED.started_at, workflow_step_runs.started_at),
		     completed_at = EXCLUDED.completed_at,
		     error_message = EXCLUDED.error_message,
		     -- 0 is "not said": a report that leaves it out keeps the stored attempt.
		     attempt = CASE WHEN EXCLUDED.attempt = 0 THEN workflow_step_runs.attempt ELSE EXCLUDED.attempt END,
		     -- A snapshot: the first allowance recorded is the run's, whatever
		     -- a later report (or an edit of the step) says.
		     max_attempts = CASE WHEN workflow_step_runs.max_attempts = 0 THEN EXCLUDED.max_attempts ELSE workflow_step_runs.max_attempts END`,
		runID, sr.Position, string(sr.Kind), sr.RefID, sr.Name, sr.Status,
		nullUUID(sr.PipelineRunID), nullUUID(sr.TransformationRunID), sr.StartedAt, sr.CompletedAt, sr.ErrorMessage, sr.Attempt, sr.MaxAttempts,
	)
	if err != nil {
		return fmt.Errorf("postgres: upsert workflow step run %d: %w", sr.Position, err)
	}
	return nil
}

func (r *Repository) ListWorkflowRuns(ctx context.Context, id workspace.WorkflowID, limit int, after *workspace.WorkflowRunCursor) ([]workspace.WorkflowRun, error) {
	var afterAt *time.Time
	var afterID any
	if after != nil {
		afterAt, afterID = &after.CreatedAt, after.ID
	}
	runs, err := r.queryWorkflowRuns(ctx,
		`SELECT id, workflow_id, status, trigger, started_at, completed_at, error_message, created_at, cancel_requested_at
		 FROM workflow_runs
		 WHERE workflow_id = $1
		   AND ($2::timestamptz IS NULL OR (created_at, id) < ($2::timestamptz, $3::uuid))
		 ORDER BY created_at DESC, id DESC
		 LIMIT $4`,
		id, afterAt, afterID, limit)
	if err != nil || len(runs) == 0 {
		return runs, err
	}
	return runs, r.attachStepRuns(ctx, runs)
}

// ListRunningWorkflowRuns returns the workspace's "running" runs with their
// step runs. Which of them are dead is the sweep's call
// (workspace.WorkflowStuckPolicy): it depends on the steps, not on the run's
// age.
func (r *Repository) ListRunningWorkflowRuns(ctx context.Context, customerSlug string) ([]workspace.WorkflowRun, error) {
	runs, err := r.queryWorkflowRuns(ctx,
		`SELECT r.id, r.workflow_id, r.status, r.trigger, r.started_at, r.completed_at, r.error_message, r.created_at, r.cancel_requested_at
		 FROM workflow_runs r
		 JOIN workflows w ON w.id = r.workflow_id
		 WHERE w.customer_slug = $1 AND r.status = 'running'
		 ORDER BY r.created_at`,
		customerSlug)
	if err != nil || len(runs) == 0 {
		return runs, err
	}
	return runs, r.attachStepRuns(ctx, runs)
}

func (r *Repository) queryWorkflowRuns(ctx context.Context, query string, args ...any) ([]workspace.WorkflowRun, error) {
	return queryWorkflowRuns(ctx, r.DB, query, args...)
}

func queryWorkflowRuns(ctx context.Context, q queryer, query string, args ...any) ([]workspace.WorkflowRun, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("postgres: list workflow runs: %w", err)
	}
	defer rows.Close()

	var runs []workspace.WorkflowRun
	for rows.Next() {
		var run workspace.WorkflowRun
		var startedAt, completedAt, cancelAt sql.NullTime
		if err := rows.Scan(&run.ID, &run.WorkflowID, &run.Status, &run.Trigger, &startedAt, &completedAt,
			&run.ErrorMessage, &run.CreatedAt, &cancelAt); err != nil {
			return nil, fmt.Errorf("postgres: scan workflow run: %w", err)
		}
		run.StartedAt = timePtr(startedAt)
		run.CompletedAt = timePtr(completedAt)
		run.CancelRequestedAt = timePtr(cancelAt)
		runs = append(runs, run)
	}
	return runs, rows.Err()
}

// attachStepRuns loads the step runs of runs in one query.
func (r *Repository) attachStepRuns(ctx context.Context, runs []workspace.WorkflowRun) error {
	return attachStepRuns(ctx, r.DB, runs)
}

func attachStepRuns(ctx context.Context, q queryer, runs []workspace.WorkflowRun) error {
	ids := make([]string, len(runs))
	index := make(map[string]int, len(runs))
	for i, run := range runs {
		ids[i] = run.ID
		index[run.ID] = i
	}
	rows, err := q.QueryContext(ctx,
		`SELECT sr.workflow_run_id, sr.position, sr.kind, sr.ref_id, sr.name, sr.status,
		        -- A recorded run of another pipeline is no run of this step
		        -- (checkStepPipelineRun): neither its id nor its warnings are
		        -- served. A pruned run keeps its id and reads as no warnings
		        -- (pipeline_run_id is no foreign key).
		        CASE WHEN pr.pipeline_id <> sr.ref_id THEN '' ELSE COALESCE(sr.pipeline_run_id::text, '') END,
		        COALESCE(sr.transformation_run_id::text, ''),
		        sr.started_at, sr.completed_at, sr.error_message,
		        CASE WHEN pr.pipeline_id = sr.ref_id THEN pr.warnings END,
		        sr.attempt, sr.max_attempts
		 FROM workflow_step_runs sr
		 LEFT JOIN pipeline_runs pr ON pr.id = sr.pipeline_run_id
		 WHERE sr.workflow_run_id = ANY($1::uuid[])
		 ORDER BY sr.workflow_run_id, sr.position`,
		ids,
	)
	if err != nil {
		return fmt.Errorf("postgres: load workflow step runs: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var runID, kind string
		var sr workspace.WorkflowStepRun
		var startedAt, completedAt sql.NullTime
		var warnings []byte
		if err := rows.Scan(&runID, &sr.Position, &kind, &sr.RefID, &sr.Name, &sr.Status,
			&sr.PipelineRunID, &sr.TransformationRunID, &startedAt, &completedAt, &sr.ErrorMessage, &warnings,
			&sr.Attempt, &sr.MaxAttempts); err != nil {
			return fmt.Errorf("postgres: scan workflow step run: %w", err)
		}
		if warnings != nil {
			sr.Warnings = parseRunWarnings(sr.PipelineRunID, warnings)
		}
		sr.Kind = workspace.WorkflowStepKind(kind)
		sr.StartedAt = timePtr(startedAt)
		sr.CompletedAt = timePtr(completedAt)
		i := index[runID]
		runs[i].StepRuns = append(runs[i].StepRuns, sr)
	}
	return rows.Err()
}

func timePtr(t sql.NullTime) *time.Time {
	if !t.Valid {
		return nil
	}
	v := t.Time
	return &v
}

// inTx runs fn in a transaction, committing on nil and rolling back
// otherwise.
func (r *Repository) inTx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("postgres: begin: %w", err)
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("postgres: commit: %w", err)
	}
	return nil
}
