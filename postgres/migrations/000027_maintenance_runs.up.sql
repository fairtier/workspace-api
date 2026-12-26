-- The nightly iceberg-maintenance job's run reports
-- (machine.v1.MaintenanceReportService): one row per run, kept by its run id
-- so that a resent report replaces the first. Read by the machine status.
-- RecordMaintenanceRun keeps the newest 100 runs of a workspace.
CREATE TABLE IF NOT EXISTS maintenance_runs (
    id            UUID PRIMARY KEY,           -- made by the job when it starts
    customer_slug TEXT NOT NULL,
    status        TEXT NOT NULL,              -- success | partial | failed
    started_at    TIMESTAMPTZ NOT NULL,
    completed_at  TIMESTAMPTZ,
    received_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    summary       JSONB NOT NULL DEFAULT '{}', -- the run's counts, bounded in Go
    tables        JSONB NOT NULL DEFAULT '[]'  -- one entry per table, at most 1000
);

CREATE INDEX IF NOT EXISTS maintenance_runs_recent ON maintenance_runs (customer_slug, started_at DESC, id DESC);
