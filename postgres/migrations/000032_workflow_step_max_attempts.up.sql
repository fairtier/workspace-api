-- The attempts a step was allowed in a run (its retries + 1 when the run
-- executed), kept with the step run as kind, ref_id and name are, so "attempt
-- 2 of 3" stays what the run did after the step's retries are edited. 0 for
-- the step runs recorded before this column (their allowance was never
-- recorded, and today's definition is no record of it).
ALTER TABLE workflow_step_runs
    ADD COLUMN max_attempts INTEGER NOT NULL DEFAULT 0 CHECK (max_attempts >= 0);
