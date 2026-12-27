-- Bookkeeping only: without the column a failure may be announced again on
-- a repeated report, as before 000029.
ALTER TABLE transformation_runs DROP COLUMN IF EXISTS failure_announced_at;
ALTER TABLE pipeline_runs DROP COLUMN IF EXISTS failure_announced_at;
