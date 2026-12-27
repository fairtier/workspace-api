-- A pipeline or transformation run a workflow step was running when the
-- stuck-run sweep ended an unheeded cancel of its workflow run (000031).
-- The usual cause is a worker that predates cancel and is still running the
-- step, so the run is not ended: it stays "running" (and so still the
-- pipeline's active run, which a Run now answers with instead of queueing a
-- second load) with this stamp. A final report from the worker records its
-- real outcome as before; if none comes, the run's own stuck-run sweep ends
-- it "cancelled", unannounced, instead of "failed" and announced. NULL: no
-- cancel was asked of the run.
ALTER TABLE pipeline_runs ADD COLUMN cancel_requested_at TIMESTAMPTZ;
ALTER TABLE transformation_runs ADD COLUMN cancel_requested_at TIMESTAMPTZ;
