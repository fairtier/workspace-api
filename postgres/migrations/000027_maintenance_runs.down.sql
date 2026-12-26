-- Only the job's run reports: nothing else refers to them, and the job sends
-- a fresh one every night.
DROP TABLE IF EXISTS maintenance_runs;
