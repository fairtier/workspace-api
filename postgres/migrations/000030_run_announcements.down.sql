-- Bookkeeping only: without the columns a workflow failure may be announced
-- twice by concurrent reports, and a repeated success report is announced
-- again, as before 000030.
ALTER TABLE transformation_runs DROP COLUMN IF EXISTS success_announced_at;
ALTER TABLE pipeline_runs DROP COLUMN IF EXISTS success_announced_at;
ALTER TABLE workflow_runs DROP COLUMN IF EXISTS failure_announced_at;
