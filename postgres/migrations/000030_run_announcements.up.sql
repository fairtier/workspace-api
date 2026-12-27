-- Every announcement of a run's outcome is claimed once per run, as
-- 000029 started for pipeline and transformation failures:
--
--   * a workflow run's failure (workflow_runs.failure_announced_at): two
--     failed reports of one run arriving together, or the stuck-run sweep
--     and a late report, both read the previous status as "running" and
--     both announced. ClaimWorkflowRunFailure stamps it in one conditional
--     UPDATE, and only the caller that stamps it announces;
--   * a pipeline or transformation run's success (success_announced_at):
--     a success reported twice (a report resent because its answer was
--     lost) was announced twice. ClaimPipelineRunSuccess and
--     ClaimTransformationRunSuccess.
--
-- Each outcome has its own column, so a run the sweep failed (and
-- announced) whose real success then arrives still announces the success.
ALTER TABLE workflow_runs ADD COLUMN failure_announced_at TIMESTAMPTZ;
ALTER TABLE pipeline_runs ADD COLUMN success_announced_at TIMESTAMPTZ;
ALTER TABLE transformation_runs ADD COLUMN success_announced_at TIMESTAMPTZ;

-- The runs that reached the outcome before this migration were announced by
-- the version that recorded them: a late report of one must not announce it
-- again.
UPDATE workflow_runs SET failure_announced_at = COALESCE(completed_at, created_at)
 WHERE status = 'failed';
UPDATE pipeline_runs SET success_announced_at = COALESCE(completed_at, created_at)
 WHERE status = 'success';
UPDATE transformation_runs SET success_announced_at = COALESCE(completed_at, created_at)
 WHERE status = 'success';
