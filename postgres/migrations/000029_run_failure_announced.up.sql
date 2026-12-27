-- A failed pipeline or transformation run is announced (the in-app
-- notification and the out-of-band alerts, workspace.FailureAlerter) once,
-- on its transition into failed, whichever path fails it first: the
-- worker's report, a repeated or late report, or the stuck-run sweep. The
-- announcing path claims the run by stamping this column in one conditional
-- UPDATE (ClaimPipelineRunFailure, ClaimTransformationRunFailure); a path
-- that finds it already stamped announces nothing. The box worker writes
-- run rows itself before it reports them, so the run's previous status
-- cannot say whether a failure was already announced; this column can.
ALTER TABLE pipeline_runs ADD COLUMN failure_announced_at TIMESTAMPTZ;
ALTER TABLE transformation_runs ADD COLUMN failure_announced_at TIMESTAMPTZ;

-- The runs that failed before this migration were announced by the version
-- that recorded them: a late report of one must not announce it again.
UPDATE pipeline_runs SET failure_announced_at = COALESCE(completed_at, created_at)
 WHERE status = 'failed';
UPDATE transformation_runs SET failure_announced_at = COALESCE(completed_at, created_at)
 WHERE status = 'failed';
