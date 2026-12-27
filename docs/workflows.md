# Workflows

A **workflow** is the simplest orchestration that is still useful: a named,
ordered, **linear** list of steps, each running an existing pipeline or
transformation, with one optional cron schedule. Steps run one after the
other; the first failure stops the run and every later step is recorded as
skipped, unless that step says to continue. A step can be retried before it
counts as failed ([step failure policy](#step-failure-policy)), and a person
can [cancel a run](#cancelling-a-run). There is deliberately no DAG, no
parallelism and no parameters.

The older chaining mechanism — `transformations.trigger_after_pipeline_id` —
is unchanged and independent of workflows.

Service: `workflow.v1.WorkflowService` ([`proto/workflow.proto`](../proto/workflow.proto)).
An agent can list, inspect, create, change and trigger workflows over the MCP
endpoint (no delete) — see [mcp.md](./mcp.md).

Like pipelines and transformations, every workflow is also a file in the
workspace's git repository, and edits made there are adopted back — see
[Workflows as files](#workflows-as-files).

## Model

| Table | Holds |
| --- | --- |
| `workflows` | `customer_slug`, `name` (the slug: a DNS label, unique per workspace, fixed at create, the file's stem), `display_name` (unique per workspace), `description`, `schedule` (`''` = manual only), `enabled`. |
| `workflow_steps` | `(workflow_id, position)`, `kind` (`pipeline` \| `transformation`), and exactly one of `pipeline_id` / `transformation_id` (FKs). A target appears at most once per workflow. The step's failure policy: `retries` (0–5), `retry_delay_seconds` (0–3600), `on_failure` (`stop` \| `continue`) (migration 000031). |
| `workflow_runs` | `status` (`pending` \| `running` \| `success` \| `failed` \| `cancelled`), `trigger` (`manual` \| `schedule`), timestamps, `error_message`, `cancel_requested_at` (a person's cancel, 000031). |
| `workflow_step_runs` | `(workflow_run_id, position)`, a snapshot of `kind` / `ref_id` / `name`, `status` (`pending` \| `running` \| `success` \| `failed` \| `skipped` \| `cancelled`), the `pipeline_run_id` or `transformation_run_id` the step produced (its latest attempt's), `attempt` (1-based; 0 on rows from before 000031), `max_attempts` (the attempts the step was allowed in this run, its `retries` + 1 then; 0 on rows from before 000032), timestamps, `error_message`. |

Run statuses use the same words as pipeline and transformation runs
(`success`, not `succeeded`), so one status vocabulary serves every run in the
Console.

Rules enforced on create/update: name required; 1–20 steps; each step's kind
is `pipeline` or `transformation` and its `ref_id` a UUID of that kind that
exists **in the same workspace** (a missing and a foreign target are
indistinguishable); no target twice; the schedule is empty or a five-field
cron expression (UTC) of values, ranges, lists, steps and month/day names;
a step's `retries` is 0–5, its `retry_delay_seconds` 0–3600 and its
`on_failure` empty (= `stop`), `stop` or `continue`.
`@daily`-style shortcuts are **refused** (the error names the five-field
equivalent): the worker's `croniter` would accept them, but the Console's
cron editor rejects them for every schedule — pipelines and transformations
included — and could not display one. Pipelines and transformations get no
server-side cron check at all.

Violations come back as `InvalidArgument` with one `FieldViolation` whose
`field` is the offending input: `name`, `steps` (none, or more than 20),
`steps[i].kind`, `steps[i].ref_id`, `steps[i].retries`,
`steps[i].retry_delay_seconds`, `steps[i].on_failure`, `schedule`,
`description`.

### Step failure policy

Three fields of a step, all optional on the wire (README § "Complete
operations": a request that leaves one out keeps the stored step's, matched
by the step's target, so a client that predates them never resets them; a
new step gets the default):

| Field | Default | Meaning |
| --- | --- | --- |
| `retries` | 0 | More attempts after a failed one, at most 5, before the step counts as failed. |
| `retry_delay_seconds` | 0 | Wait before the first retry, at most 3600; doubled before each further one (60 → 60, 120, 240 s). |
| `on_failure` | `stop` | `stop`: the later steps are skipped. `continue`: they run anyway. |

Each attempt is a fresh run of the target with its own run id; the step run
shows the latest attempt's id, its `attempt` number and `max_attempts`, the
allowance the run had: a snapshot, so editing a step's `retries` later does
not change what an earlier run says. The worker reports it with the step
(`WorkflowStepRunReport.max_attempts`); a worker that predates it leaves it
0 and the server takes it from the definition at that report. The first
non-zero value a step run gets is kept. A step whose target is
missing or disabled fails without being retried (no attempt can succeed). A
run in which a `continue` step failed still ends **`failed`** (the error
names the first failed step), so a failure is never reported as a success;
the later steps' outcomes are their own. A pipeline's own retries
(`PIPELINE_MAX_RETRIES`, inside one run) are separate and happen first.

### Cancelling a run

`CancelWorkflowRun{workflow_id, run_id}` (a person in the Console, a
`workspace:manage` access token over the API, or an agent through the MCP
tool `cancel_workflow_run`, which needs `workspace:write` as every MCP write
tool does; an agent may cancel because stopping a run starts no data flow)
stops a run that has not finished:

- **`pending`** (queued, not started): it becomes `cancelled` at once with
  "cancelled before it started", and is neither served nor a cron baseline.
- **`running`**: `cancel_requested_at` is set and the run stays `running`
  until the worker stops it. The worker learns of it from the answer to its
  next `ReportWorkflowRun` (`cancel_requested`), stops the step in flight
  (the pipeline or dbt process, or its Kubernetes Job), records that step
  `cancelled`, the later ones `skipped`, and reports the run `cancelled`.
  A second cancel changes nothing.
- **Finished** (`success`, `failed`, `cancelled`): `FailedPrecondition`.

`cancelled` is a finished status everywhere a finished status counts, and a
final one: no report but a `cancelled` one moves it (a worker that predates
cancel, or picked the run up as it was cancelled, may still run it and
report `success` or `failed`; that report is dropped and answered with
`cancel_requested`, and its pipeline and transformation runs stay recorded
on their own), the stuck-run sweep leaves it, and nobody is notified (a
person asked for it). A run being cancelled that the worker reports
`failed` before it heard of the cancel keeps that outcome, unannounced. A pipeline or transformation
run the cancelled step stopped is recorded as `cancelled` too. The audit
trail records each cancel (`workflow.cancel_run`).

`ListWorkflows` and `GetWorkflow` carry the latest run's `last_run_id` and
`last_run_cancel_requested_at` next to `last_run_status`, so a client can
offer Cancel on a workflow (and show that one is under way) without reading
its runs.

When the stuck-run sweep ends a cancel the worker did not act on (below),
the step that was running ends `cancelled`, but that step's own pipeline or
transformation run, if it is still `running`, is **not** ended: the sweep
stamps its `cancel_requested_at` (migration 000033) in the same transaction
and leaves it `running`. The usual unheeded cancel is a worker that predates
cancel and is still running that step; a run ended under it would leave the
pipeline with no active run, so a Run now would queue a second load that the
same worker runs after the first. Left `running`, it stays the pipeline's
active run (a Run now answers with it), and:

- a final report from the worker records the run's real outcome, as any
  report does;
- if none comes, the run's own stuck-run sweep (`PIPELINE_RUN_STUCK_TIMEOUT`
  / `TRANSFORMATION_RUN_STUCK_TIMEOUT`, the usual timeout) ends it
  `cancelled` with "cancelled: its workflow run was cancelled, and the worker
  neither stopped it nor reported a result …", announced to nobody, instead
  of `failed` and announced.

The stamp is not on the wire; `GetPipelineRun` / `GetTransformationRun` show
the run `running` until one of the two ends it. A sweep that fails a run
(no cancel asked) leaves the step's run alone, as before.

### Step run deep links

`pipeline.v1.GetPipelineRun{id}` and `transformation.v1.GetTransformationRun{id}`
read one run by its id, so a step run's `pipeline_run_id` /
`transformation_run_id` opens that exact run (a run of an archived pipeline
included). Another workspace's run, or no run, is `NotFound`. Over an access
token they are served to `workspace:manage` tokens, like the other run reads.

`CreateWorkflow` creates the workflow enabled unless the request sets the
optional `enabled` to false. `SetWorkflowEnabled{id, enabled}` flips the flag
without resending the definition (the Console toggle; MCP `update_workflow`
uses it when only `enabled` is given). `ListWorkflows` / `GetWorkflow` carry,
when the latest run failed, `last_run_error` (one line naming the cause, at
most 200 characters, the failed step's error before the run's; see
[one-line error summaries](#one-line-error-summaries)) and
`last_failed_step_position` / `last_failed_step_name` — so a list row can say
which step failed without a call of its own.

**Deleting a pipeline or a transformation that a step runs is refused**
(`FailedPrecondition`, "used by workflow nightly; remove it there first",
with a `pipeline.v1.InUse` detail naming each workflow by id, slug and
display name; `ListPipelineDependants` / `ListTransformationDependants`
answer the same beforehand), from the API and from git alike: a delete never leaves a dangling reference
(README § "Deleting a pipeline archives it"). The check runs inside the
delete's own transaction, with the target's row locked, so a step added
concurrently is either seen or refused; and a step may not name an archived
pipeline (migration `000019`). A file removed in git whose resource a step
still runs is kept and retried on every adopt pass, and the sweep adopts
workflow edits before it tries deletions, so a commit that removes the step
and the file together goes through in one sweep. Run history is unaffected
by any delete: step runs keep their own snapshot. A workflow with no steps
(written that way, or from before deletes were refused) is not served to the
worker, and `TriggerWorkflow` refuses it (`FailedPrecondition`). A run queued
*before* the last step disappeared is failed the next time configs are
served ("not run: every step of this workflow was removed …"), with the usual
notification, rather than staying `pending` forever.

Authorization mirrors `TransformationService` method for method: user RPCs
need an authenticated caller and act only on their workspace (another
workspace's workflow is `NotFound`); worker RPCs are served on the internal
port only, with a tenant-bound service token.

### One-line error summaries

`last_run_error`, the "workflow failed" notification body and MCP
`workspace_status`'s `last_error` show one line of an error that may run to
a traceback. It is `workspace.ErrorSummary`: the first non-empty line that is
not merely an introduction — lines ending in `:` (dlt's "Pipeline execution
failed at `step=extract` … with exception:", a traceback header, "The above
exception was the direct cause of the following exception:"), a bare
`<class '…'>` and indented traceback frames are skipped, so a chained Python
traceback yields its innermost exception. Redaction (MCP) runs before it, the
cut after it. The full text stays on the step run, and pipeline and
transformation run notifications keep carrying it in full (the Console's bell
scrolls a long body).

## Workflows as files

Every workflow is rendered to `workflows/<name>.yaml` in the box's
**`transformations`** repository, next to the `transformations/<name>.yaml`
execution configs. The path is the workflow's name (README § "Transformation
and workflow names"): a lowercase DNS label fixed at create. That repository and not `pipelines`, because it is the one
a person — and an agent, through `write_repo_file` — may edit: `pipelines`
is platform-rendered and not editable from the Console or MCP. The dbt project
around the directory is never touched; dbt reads only its own paths.

**`workflows/` at the root of the `transformations` repository is reserved.**
Every `workflows/*.yaml` in it is read as a workflow definition, including one
that was there before workflows existed — a dbt project brought in from
elsewhere that happens to use the name. Such a file is not ignored: it is
imported as a workflow if it parses as one, and refused with a notification if
it does not. Keep anything else out of that folder; dbt does not need it.

```yaml
# Rendered by the FairTier Console — a Console save overwrites this file.
# yaml-language-server: $schema=../.fairtier/schemas/workflow.schema.json
display_name: Nightly
description: Load orders and customers, then rebuild the marts.
schedule: 0 2 * * *
enabled: true
steps:
    - pipeline: orders
    - pipeline: customers
    - transformation: nightly-marts
```

| Key | Meaning |
| --- | --- |
| *(the path)* | `workflows/<name>.yaml`: the workflow's name, 1 to 63 of `a-z 0-9 -`, a letter or digit at both ends. A new file at a path that is no such name, or in a folder below `workflows/`, is refused (and never deleted). |
| `id`, `name` | Refused since 0.65.0 (step 8 of workspace as code): release B (0.60.0) stopped writing them, and the path is the identity. A file that carries one is refused with a notification saying to remove `id:` or rename `name:` to `display_name:`. |
| `display_name` | The display name, unique in the workspace. Absent: the name. |
| `description`, `schedule` | As in the API; `schedule` is a five-field UTC cron expression or absent (manual only). |
| `enabled` | Defaults to `true` when absent, as `CreateWorkflow` does. |
| `steps` | 1–20 entries in run order, each **exactly one** of `pipeline: <key>` or `transformation: <key>`, and optionally `retries`, `retry_delay_seconds`, `on_failure` ([step failure policy](#step-failure-policy)). A key the file leaves out is the default, not the stored value: the file is the whole definition. |

A step names its target by the target's **file slug**: the file name of
`pipelines/<slug>.yaml` or `transformations/<slug>.yaml` without `.yaml`
— the target's name, which never changes, so a step never goes stale. That is
the key a person can read off the repositories; ids stay in the API and the
database. An id is refused (since 0.65.0); the mirror writes names only:
each step's `ref_slug`, and a failure policy key only where it differs from
the default, so the file of a workflow that sets none reads in a release
before 000031 (whose strict reader refuses the keys). After a rollback
below 000031, a file that does carry one is refused, with a notification,
until the key is removed from it. The file's JSON Schema is
`schemas/workflow.schema.json` (README § "Definition file schemas"), and a
rendered file names it in its second line.

**What the adopt sweep does** (every `PIPELINE_ADOPT_SWEEP_INTERVAL`, after
the pipeline and transformation passes so a step resolves against what they
just imported):

- **An edit** to a rendered file is parsed strictly (an unknown key such as
  `pipline:` is an error, not a dropped step), its keys resolved, and the
  result checked by the **same validator as the API**: 1–20 steps, no target
  twice, every target in this workspace, five-field cron only. Valid → the
  workflow takes it ("Workflow updated from your repo"); anything else is
  **refused**: the row is left alone and one notification says why ("step 2
  names pipeline "ordrs", which does not exist in this workspace …"), once per
  commit.
- **A new file** creates the workflow named by its stem. A file that cannot
  be taken (a stem that is no name or another workflow's, or invalid content)
  is left in place and refused with a notification.
- **A moved or copied file** is a new file, since release B of workspace as
  code (0.60.0): the path is the identity, so a move creates a workflow under
  the new name and deletes the old one with its run history, and a copy
  creates a second one. A file that still carries an `id:` line is refused
  until the line goes (since 0.65.0).
  The import runs before the deletion, so while the old workflow still holds
  the file's display name the new one shows its name; the same sweep gives
  it the display name once the old one is deleted. The wait is kept on the
  new workflow's render row (`pending_display_name`, migration 000023), so a
  restart does not lose it, and a render meanwhile keeps the file asking for
  the display name. While the old workflow's deletion is held, both exist and
  both run on their schedule. A copy beside a file that stays (or a held
  file a Console save rendered back) has its display name taken for good: a
  notification says so once, the wait ends, and the next render writes the
  new workflow's name as its display name; give it another one in the file
  or the Console.
- **A removed file** deletes the workflow and its run history, as
  `DeleteWorkflow` does, with a notification — never when the repository
  lists no files at all (a reset or unreadable repo, not anyone's intent).
- **Two or more removed files in one sweep** delete nothing. Several
  workflows disappearing at once is far more often a bad merge, a reset
  branch or an agent's sweeping edit than a decision, and each deletion takes
  run history with it, so the sweep treats it like the empty repository: the
  workflows stay, and one notification ("Workflow files removed: nothing
  deleted") lists the missing files. A moved file's old path counts as
  removed, so two files moved in one commit are held too.
- **A held file stays held** until it is back at its path or its workflow is
  deleted in the Console. Restoring some of a held set does not let the rest
  go: if two files are held and one is restored, the other's workflow is still
  kept, sweep after sweep. A file removed while another is still held is held
  with it. The hold is stored on the file's render row
  (`workflow_definition_renders.deletion_held`), so a restart does not release
  it. To get out of it, restore the files from git history, or save any
  workflow in the Console, which writes every missing file back; to delete
  the workflows, delete them in the Console. Once nothing is held, removing a
  single file deletes its workflow again.

  The notification is raised when files are newly held and lists every file
  held at that moment; holds already stored, a restart included, raise
  nothing. It is not repeated for a set of held files already reported
  (in memory), until every hold is released: the same files going missing
  again later is then a new event and reported again. The threshold is two: a workspace with a single workflow
  has no protection, as its one removed file is always a single removal.

New files and deletions are adopted only where the repository is the source
of truth — the box, with `WORKSPACE_IMPORT_FROM_REPO` on (the default); with
it `off` only edits to rendered files are. That goes further than the
pipeline and transformation passes, which leave creation and deletion to the
Console: a workflow holds no credentials and no data, only references, so a
file in git is allowed to be the whole of it.

**The write side** mirrors `TransformationService`: create, update,
enable/disable and delete converge the repository on the request path, and a
failed commit fails the save with the row put back. Saving a pipeline or a
transformation re-renders the workflow files too (best-effort), because a
renamed target moves its key and a deleted one takes its step with it. A save
overwrites an out-of-band edit the sweep has not adopted yet and says so
("Workflow file changed outside the Console"); the overwritten version stays
in git history. A converge deletes only files that are provably a workflow's
own (its id, or for an id-less hand-written file its name, belongs to a
workflow this database has or just deleted), so a refused or not-yet-adopted
file is never collected.

**Loop safety.** Each mirror write and each adopted commit is recorded as the
file's blob sha (`workflow_definition_renders`), so the next pass sees nothing
foreign; re-rendering an adopted file into the canonical form is the mirror's
own write and raises no drift.

## Worker contract

The worker is sequential. Every poll tick it handles pipelines, then
workflows, then transformations:

1. `GetWorkflowConfigs{customer_slug}`. Each item carries the steps (position,
   kind, `ref_id`, current name, `ref_enabled`, `retries`,
   `retry_delay_seconds`, `on_failure`), `schedule`, `enabled`,
   `trigger_now` + `pending_run_id`, and `last_run_at` / `last_run_status`.
   **A disabled workflow is served only while it has a pending run** (a
   Run-now outranks `enabled`); without one it is not in the response at
   all, so `enabled` on a served item is `false` only next to
   `trigger_now`. **A workflow whose latest run is still `running` is left
   out** (not even a
   queued Run-now is offered), so a second run can never start beside it;
   it comes back once that run is reported finished or is failed as stuck.
   Withholding the item, rather than flagging it, needs no worker logic: a
   worker cannot start what it is not given.
2. **Is it due?** `trigger_now` → due, even when the workflow is disabled (the
   pipeline rule: disabling stops the schedule, not a run a person asked
   for). Otherwise, not `enabled` (an item the worker should not see, but
   check it anyway) or empty `schedule` → not due. Otherwise
   evaluate cron with `last_run_at` as the baseline — it is the start of the
   last run that left `pending`, whatever its outcome, so a failing workflow
   waits for its next slot instead of retrying every tick. Never run → due.
3. **Pick the run id**: `pending_run_id` when set, else a fresh UUID. Use the
   same id for every report of this run.
4. **Report start**: `ReportWorkflowRun{run_id, workflow_id, status:
   "running", trigger: "manual"|"schedule", started_at, step_runs: [every
   step as "pending"]}`. Reporting the pending id with any status other than
   `pending` is what clears `trigger_now` — the server needs no other
   acknowledgement.
5. **For each step in position order**:
   - Look the target up by `ref_id` in the configs the worker already has (or
     its definition checkout). If it is missing or disabled, the step fails
     without running ("pipeline is disabled" / "not found"). For a pipeline,
     the definition file's `enabled` wins over the database-derived
     `ref_enabled`, as for every other pipeline field in files mode.
   - A target that already ran **this tick** (as a standalone run, or as a
     step of an earlier workflow) is not run again: the step reuses that run's
     id and status.
   - Run it exactly as a standalone run of that pipeline/transformation —
     same isolation, same local-first recording, same `ReportPipelineRun` /
     `ReportTransformationRun`. The step's run id is the run id the worker
     records that run under; send it as `pipeline_run_id` /
     `transformation_run_id`. These are plain columns, not foreign keys, so
     the order in which the run row and the step report land does not matter.
     A step carries only its own kind's id, and a `pipeline_run_id` must be a
     run of the step's own pipeline: a recorded run of another pipeline is
     refused (`InvalidArgument`), and one recorded only later is still never
     read as the step's (the step serves neither its id nor its warnings).
     The reference worker records a step's run with the API only at the
     run's end, so such a refusal usually comes at the step's terminal
     report: the run stays `running` until the stuck-run sweep fails it.
   - Report the step `running` once that run has its id, and send the id
     with it (optional, but it makes the Console live, and a worker killed
     mid-step then leaves the step linked to its run: later reports that
     leave the id empty keep the stored one). The reference worker sends it
     after the run's local row is written and before the run executes; a
     step that fails or reuses a run without running goes straight to its
     outcome.
   - A failed attempt with `retries` left: wait the step's delay (doubled per
     retry), run the target again under a fresh run id and report the step
     `running` with the new id and `attempt`. A run reused from earlier in
     the tick counts as attempt 1. Send `max_attempts` (the step's
     `retries` + 1 in the config this run uses) in every step report.
   - Report the workflow run again with the step's terminal status.
   - While a step runs, re-send the current report every so often (the
     reference worker: `WORKFLOW_CANCEL_POLL_SECONDS`); an answer with
     `cancel_requested` means stop the step, report it `cancelled` and the
     later steps `skipped`, and report the run `cancelled`.
6. **Finish**: on a failed step whose `on_failure` is `stop`, mark every
   later step `skipped`; on `continue`, go on. Report the run `failed` with
   `completed_at` and an `error_message` when any step failed, otherwise
   `success`.

`ReportWorkflowRun` is an idempotent upsert: the run by `run_id`, step runs by
`(run_id, position)`. Repeating a report changes nothing; a later report
overwrites status, `completed_at` and `error_message`, keeps the stored
`started_at` / `trigger` / step run ids when the report leaves them empty, and
a run id that already belongs to another workflow is refused (`NotFound`).
A `pending` or `running` report of a run already `success`, `failed` or
`cancelled` (a progress report delivered after the final one) is dropped and
answered `OK` (with `cancel_requested` when the run was cancelled):
nothing of it is written, so a finished run never moves back, and a final
report always lands, also over the sweep's failure. Pipeline and
transformation run reports follow the same rule.
Send the full step list every time; positions not sent are left as they were;
a step's `attempt` 0 keeps the stored one. The answer's `cancel_requested` is
true while a cancel of the run is pending or after it was cancelled.
The in-app "workflow failed" notification fires once, on the transition into
`failed`; its body names the failed step and the summary line of its error.
A `cancelled` run raises none.

Error codes of `ReportWorkflowRun`, for the worker's retry decision:

| Code | Meaning | Retry? |
| --- | --- | --- |
| `InvalidArgument` | Malformed report (UUID, status, timestamp, position, step kind, a run id of the wrong kind or of another pipeline than the step's); a `FieldViolation` names it. | No — the same report fails the same way. |
| `NotFound` | Workflow deleted (mid-run) or another tenant's, or `run_id` belongs to another workflow. | No. |
| `Unauthenticated`, `PermissionDenied` | Token or wiring problem. | Not until an operator fixes it. |
| anything else (`Unavailable`, `DeadlineExceeded`, `Internal`, `Unknown`, transport errors) | Transient. | Yes, the same report. |

**Stuck runs.** A worker killed mid-workflow leaves its run `running`. The API
sweeps every `WORKFLOW_RUN_STUCK_SWEEP_INTERVAL` (default 5m) and judges each
`running` run by its **steps**, not by its age — a healthy workflow of many
long steps can run for days, and the worker reports every transition (the
run when it starts, each step as `running` with `started_at` when it begins,
and again when it ends):

- **A step `running` for too long.** The step's own age is compared with the
  longest run the worker allows one pipeline: every attempt to
  `PIPELINE_RUN_TIMEOUT_SECONDS`, `PIPELINE_MAX_RETRIES` retries with the
  doubling `PIPELINE_RETRY_BASE_DELAY` backoff, plus an hour's grace — the
  same derivation as the pipeline stuck-run sweep, read under the worker's
  own variable names (19h01m30s with the worker's defaults), times the
  step's attempts, plus every retry's wait. The attempts are the step run's
  own `max_attempts`, the allowance the run had, so editing the step's
  `retries` during a run changes neither way how long it may take; a step
  run without one (recorded before 000032 and not reported since) takes
  today's `retries` + 1. The retry delay has no snapshot and is today's
  (none, if the step no longer runs that target at that position).
  `WORKFLOW_RUN_STUCK_TIMEOUT` can lengthen it, never shorten it (a shorter
  value is raised, with a warning). A worker with no time limit
  (`PIPELINE_RUN_TIMEOUT_SECONDS=0`, or `PIPELINE_SUBPROCESS` off) turns this
  rule off: no age then proves a step dead.
- **No step running and nothing reported.** The worker moves straight from
  one step to the next, so a run with no step `running` whose last
  transition (the run's start, or any step's start or end) is older than
  15 minutes plus one sweep interval is dead.

- **A cancel the worker did not act on.** A run whose `cancel_requested_at`
  is older than the idle grace (a worker that predates cancel, or one that is
  gone) is ended as `cancelled`.

A swept run and its running step become `failed` (`cancelled` for a run
being cancelled), steps that never started `skipped`, and the failure
notification fires once (none for a cancelled one). The list of `running`
runs only picks candidates: each is judged again on the run and its steps as
they are under the run's row lock, and written in that transaction, so a
report that lands between the list and the write (a success, the next step
starting) is kept, never overwritten. A final worker report arriving after
the sweep still lands (status, completion time and error are overwritten),
so a run swept by mistake that then finishes ends up with its real outcome;
its progress reports in between are dropped (above).

## PoC shortcuts and known gaps

- **Files: the edges.** Workflows that existed before the mirror are written
  out at the next save of any workflow, pipeline or transformation (the
  transformation mirror's bootstrap rule).
  The once-per-commit guard for refused *new* files is in memory, so a restart
  reports them again. Agents should prefer the API tools — see
  [mcp.md](./mcp.md#authoring-a-workflow-tool-or-file).
- **Linear only.** No branching, fan-out, conditional steps or parameters.
- **A deleted target never removes a step.** Deleting a pipeline or a
  transformation that a step runs is refused (above), so there is no step
  removal to notify about.
- **Double runs.** A pipeline or transformation used as a step keeps its own
  `schedule` (and a transformation its `trigger_after_pipeline_id`), so it
  can run both on its own and as part of the workflow. The intended setup is
  to clear the step targets' own schedules (leave them enabled — a disabled
  target fails its step). Within one tick the worker reuses a target that
  already ran rather than running it twice; across ticks the server does not
  arbitrate.
- **Stuck-run sweep is liveness-by-report.** A worker that dies inside a
  long step is only noticed by this sweep once that step outlasts the
  worker's limits (about 19h by default). The reference worker closes it
  sooner when it can: where its `WORKSPACE_DB_URL` is this API's database,
  at startup it reports every workflow run still `running` as `failed`
  through `ReportWorkflowRun` (running step `failed`, the rest `skipped`),
  so the usual notification fires once and the sweep, which only looks at
  `running` runs, does not fail it again. Conversely, a "step running" report that is lost
  and not retried within the idle grace makes a live run look idle and it
  is swept, then corrected by the worker's final report.
- **Metrics**: `workspace.workflow.runs` and `workspace.workflow.run.duration`
  (by `workspace.run.status` and `workspace.run.trigger`) count runs that
  reached an outcome, and `workspace.workflow.runs.stuck_ended` (by status)
  those the sweep ended. A final report the worker sends again is counted
  again, as for pipeline runs.
- The step **name** in the definition is resolved live from the target; the
  step run keeps the name the worker reported.

## Follow-ups

- **Step target schedule info on `GetWorkflow`**, so the Console can warn
  about the double-run setup above.
