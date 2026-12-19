-- warnings: what a pipeline run noticed without failing, as reported by the
-- worker (workspace.RunWarning): a JSON array of {"code", "message",
-- "params"}. Runs recorded before this column existed read as no warnings.
ALTER TABLE pipeline_runs
    ADD COLUMN warnings JSONB NOT NULL DEFAULT '[]';
