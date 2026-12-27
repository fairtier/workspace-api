-- Workflow Phase 2: cancel a run, and a failure policy per step.
--
-- Cancel. "cancelled" becomes a run outcome of a workflow run and of a step
-- run (the step that was running when the run was stopped). A cancel of a
-- running run is a request the worker acts on: cancel_requested_at records
-- it, ReportWorkflowRun answers cancel_requested while it is set, and the
-- stuck-run sweep cancels (rather than fails) a run whose worker never acts
-- on it. pipeline_runs and transformation_runs have no status CHECK: a step
-- run the worker killed is recorded there as "cancelled" with no change
-- here. A cancelled run is announced by nobody: no claim column.
ALTER TABLE workflow_runs DROP CONSTRAINT workflow_runs_status_check;
ALTER TABLE workflow_runs ADD CONSTRAINT workflow_runs_status_check
    CHECK (status IN ('pending', 'running', 'success', 'failed', 'cancelled'));
ALTER TABLE workflow_runs ADD COLUMN cancel_requested_at TIMESTAMPTZ;

ALTER TABLE workflow_step_runs DROP CONSTRAINT workflow_step_runs_status_check;
ALTER TABLE workflow_step_runs ADD CONSTRAINT workflow_step_runs_status_check
    CHECK (status IN ('pending', 'running', 'success', 'failed', 'skipped', 'cancelled'));
-- The attempt the step is on or ended on (1 = its first run); 0 for a step
-- not started and for every step run recorded before attempts were counted.
ALTER TABLE workflow_step_runs ADD COLUMN attempt INTEGER NOT NULL DEFAULT 0 CHECK (attempt >= 0);

-- The failure policy of a step: retries after a failed attempt, the delay
-- before the first retry (doubled before each further one), and whether a
-- step that still fails stops the run or lets the later steps run. The
-- defaults are what every step did before. Part of the workflow's state:
-- the workflow_steps trigger (000024) moves the workflow's version on any
-- change to them.
ALTER TABLE workflow_steps
    ADD COLUMN retries INTEGER NOT NULL DEFAULT 0 CHECK (retries BETWEEN 0 AND 5),
    ADD COLUMN retry_delay_seconds INTEGER NOT NULL DEFAULT 0 CHECK (retry_delay_seconds BETWEEN 0 AND 3600),
    ADD COLUMN on_failure TEXT NOT NULL DEFAULT 'stop' CHECK (on_failure IN ('stop', 'continue'));
