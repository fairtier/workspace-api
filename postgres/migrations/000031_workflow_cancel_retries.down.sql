-- Back to before cancel and step failure policies. What a cancel recorded
-- is kept as the nearest outcome the older release knows, "failed", and
-- marked announced (000029/000030), so nothing announces it now: a person
-- stopped it. Run rows of pipelines and transformations are rewritten too,
-- although their status has no CHECK: an older release does not treat
-- "cancelled" as finished, so a late progress report could reopen one.
-- A run that is still being cancelled stays "running" for the older
-- worker to finish or the sweep to fail.
UPDATE workflow_runs
   SET status = 'failed',
       error_message = CASE WHEN error_message = '' THEN 'cancelled' ELSE error_message END,
       failure_announced_at = COALESCE(failure_announced_at, completed_at, now())
 WHERE status = 'cancelled';
UPDATE workflow_step_runs
   SET status = 'failed',
       error_message = CASE WHEN error_message = '' THEN 'cancelled' ELSE error_message END
 WHERE status = 'cancelled';
UPDATE pipeline_runs
   SET status = 'failed',
       error_message = CASE WHEN error_message = '' THEN 'cancelled' ELSE error_message END,
       failure_announced_at = COALESCE(failure_announced_at, completed_at, now())
 WHERE status = 'cancelled';
UPDATE transformation_runs
   SET status = 'failed',
       error_message = CASE WHEN error_message = '' THEN 'cancelled' ELSE error_message END,
       failure_announced_at = COALESCE(failure_announced_at, completed_at, now())
 WHERE status = 'cancelled';

ALTER TABLE workflow_steps
    DROP COLUMN IF EXISTS on_failure,
    DROP COLUMN IF EXISTS retry_delay_seconds,
    DROP COLUMN IF EXISTS retries;

ALTER TABLE workflow_step_runs DROP COLUMN IF EXISTS attempt;
ALTER TABLE workflow_step_runs DROP CONSTRAINT workflow_step_runs_status_check;
ALTER TABLE workflow_step_runs ADD CONSTRAINT workflow_step_runs_status_check
    CHECK (status IN ('pending', 'running', 'success', 'failed', 'skipped'));

ALTER TABLE workflow_runs DROP COLUMN IF EXISTS cancel_requested_at;
ALTER TABLE workflow_runs DROP CONSTRAINT workflow_runs_status_check;
ALTER TABLE workflow_runs ADD CONSTRAINT workflow_runs_status_check
    CHECK (status IN ('pending', 'running', 'success', 'failed'));
