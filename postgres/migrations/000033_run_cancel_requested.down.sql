-- Back to 000032: an older release neither writes nor reads the stamp. Only
-- the request is lost, never an outcome: a run that carried it and is still
-- "running" is ended by the older release's stuck-run sweep as "failed"
-- (announced) if its worker never reports, as before 000033.
ALTER TABLE transformation_runs DROP COLUMN IF EXISTS cancel_requested_at;
ALTER TABLE pipeline_runs DROP COLUMN IF EXISTS cancel_requested_at;
