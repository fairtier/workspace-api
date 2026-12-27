-- Back to 000031: an older release neither writes nor reads the allowance,
-- and nothing else depends on it. Only the snapshot is lost; every run and
-- step outcome stays.
ALTER TABLE workflow_step_runs DROP COLUMN IF EXISTS max_attempts;
