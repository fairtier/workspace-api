# MCP: operating a workspace from your own agent

`workspace-api` can serve the workspace over the
[Model Context Protocol](https://modelcontextprotocol.io), so a data engineer's
own agent — Claude Code, Cursor, any MCP client — can look at the lakehouse,
run read-only SQL, find out what is broken or stale, check on pipelines,
transformations and [workflows](./workflows.md), trigger runs, create and
change pipelines (credentials stay a person's to enter), build workflows, and
edit the dbt and Rill repositories.

It is a **proof of concept**, off by default. Read [the threat model](#threat-model)
before turning it on.

## What the agent gets

A workspace, as the tools describe it to the agent:

- **Pipelines** are declarative [dlt](https://dlthub.com) ingestion jobs. Each
  run loads a source into Apache Iceberg tables in the namespace named by the
  pipeline's dataset.
- **Tables** are queried with DuckDB SQL through the workspace's query engine.
- **Transformations** are dbt projects in the workspace's `transformations` git
  repository; a run builds models (more Iceberg tables).
- **Workflows** chain existing pipelines and transformations into one linear,
  scheduled run that stops at the first failed step — see
  [workflows.md](./workflows.md) for the model.
- **Dashboards** are Rill projects in the workspace's `rill` git repository.

| Tool | Scope | What it does |
| --- | --- | --- |
| `workspace_status` | read | One-call overview: every pipeline, transformation and workflow with enabled, schedule, last run status/time and one line of the failed run's error naming its cause (≤ 300 chars, redacted), a pipeline's `last_run_warnings` (the first five, each text ≤ 300 chars, redacted, and `last_run_warning_count`), plus an `attention` list (failed last runs; pipelines whose last run had warnings, by code and up to five resources each, "its tables may be incomplete"; workflows whose last run had steps with warnings, by step count and up to five codes (their items carry `last_run_warned_steps` and `last_run_warning_codes`); enabled schedules that never ran; enabled schedules of a form refused since they were saved (README § "One schedule rule": the worker does not fire them, the next save must fix them); and [the machine's own lines](#machine-status-read-never-act): no backup in 36 h, a failed backup or maintenance run, an Argo CD application not `Synced`/`Healthy`, memory under 10% available, disk over 90% full, a last maintenance run that failed or had failed operations, orphan bytes the sweep left behind that grew over the last three runs that counted them), the server's `now`, and `agent_sql`: what keeps `run_query` read-only right now (`engine`, `guard_only`, `refused` or `unknown`; see [read-only SQL](#read-only-sql)) and how long one statement may run (`statement_timeout_seconds`, [the statement time limit](#statement-time-limit)). |
| `list_tables` | read | Every table, as namespace + name. |
| `describe_table` | read | One table's columns and types. |
| `run_query` | read | One read-only SQL statement; at most 1000 rows / ~256 KB. See [read-only SQL](#read-only-sql). |
| `list_pipelines` | read | Pipelines with schedule, enabled flag, last run and its warnings (`last_run_warnings`). |
| `get_pipeline` | read | One pipeline's definition (source config with secrets redacted), its last run's warnings (`last_run_warnings`) and recent runs with errors and warnings; `used_by` (what still names it), `deletion_pending` and `deletion_refused`. |
| `list_transformations` | read | Transformations with schedule, trigger and last run. |
| `get_transformation` | read | One transformation and its recent runs: commit, model/test counts, errors; `used_by`, `deletion_pending` and `deletion_refused`. |
| `list_workflows` | read | Workflows with their steps, schedule, enabled flag and last run — when it failed, which step and the line of its error naming the cause; how many of its steps had warnings (`last_run_warned_steps`, with the first five `last_run_warning_codes`). |
| `get_workflow` | read | One workflow and its 10 most recent runs, each with step runs (status, error, the pipeline/transformation run produced and the attempt with `max_attempts`, the attempts the step was allowed in that run, a pipeline step's warnings) and, on a run a person or an agent cancelled, `cancel_requested_at`. |
| `list_workflow_runs` | read | A workflow's older runs, paginated (`page_size` ≤ 100, `page_token`). |
| `list_connections` | read | The connections pipelines use (a Google account today): id, name, slug, type, status, created_at and version. Never a credential, its fingerprint or the granting account's email (`name` is empty while the display name is that email, a connection's default; the slug, which pipeline files name, is shown as it is and a default one is derived from the email). |
| `list_warehouses` | read | The warehouses (catalogs) the tables live in: id, name, slug, storage `type` (`AWS`, `CLOUDFLARE_R2`, `S3_COMPAT`), `is_default` and version. Never a storage credential or its fingerprint. |
| `list_repo_files` | read | Files in `transformations` (including the rendered `transformations/*.yaml` and `workflows/*.yaml`), `rill` or `pipelines` (the definition files `pipelines/<name>.yaml`; never a credential file), nested paths included; with `proposal`, the files on that proposal's branch. |
| `read_repo_file` | read | One file's content and blob sha (files up to 256 KB); for a pipeline's definition file also its pipeline's id and version; with `proposal`, as on that proposal's branch. Credential files (`*.age`) are refused. |
| `get_repo_file_status` | read | Whether the workspace's Rill loaded a `rill` file (path + its blob sha; for a proposal's file, once a person merged it), with Rill's own messages and lines when it did not; waits up to 20 s. See [docs/dashboards.md](./dashboards.md). |
| `get_file_schema` | read | The JSON Schema of a pipeline, transformation or workflow file (`kind`), the one the workspace checks the file against; read it before `write_repo_file` writes a `transformations/*.yaml` or `workflows/*.yaml`. README § "Definition file schemas". |
| `list_notifications` | read | Recent notifications and the unread count: those every member sees, never the administrators' ones. |
| `list_changes` | read | Who changed what and when: the audit trail's changes, newest first (§ Audit). |
| `machine_status` | read | The machine the workspace runs on: its backups in the bucket (count, newest time and size), its nightly `box-backup` and `iceberg-maintenance` jobs (last start, last success, whether the last run failed), each Argo CD application's sync and health status, synced revision and conditions (≤ 300 chars, redacted), the revision the machine is pinned to, memory, memory/I-O pressure and disk, and the maintenance job's own reports of its newest five runs (status, counts, orphan files and bytes with the sweep's mode, the tables with a problem). A part it may not read says so (`unknown: "not permitted"`). See [machine status](#machine-status-read-never-act). |
| `trigger_pipeline` | write | Queue a run of an **enabled** pipeline now (a run already queued or running is returned instead); a disabled one is refused ([no new data flow](#no-new-data-flow-from-an-agent)). |
| `create_pipeline` | write | Create a pipeline, **disabled**, through the Console's own checks. Takes no credentials: a source that needs any is refused with what a person must enter in the Console. See [authoring a pipeline](#authoring-a-pipeline-credentials-stay-a-persons). |
| `update_pipeline` | write | Change name, source config, dataset, schedule, write disposition, merge strategy, or disable it; omitted fields are kept, and so are the stored credentials. It cannot enable a disabled pipeline. |
| `trigger_transformation` | write | Queue a run of an **enabled** transformation now; a disabled one is refused. |
| `trigger_workflow` | write | Queue a run of an **enabled** workflow now (an already-pending run is returned instead); a disabled one is refused. |
| `create_workflow` | write | Create a workflow, **disabled**, from steps that reference existing pipeline/transformation ids, each optionally with `retries` (0–5), `retry_delay_seconds` (0–3600) and `on_failure` (`stop` \| `continue`) ([step failure policy](./workflows.md#step-failure-policy)). |
| `update_workflow` | write | Change name, description, schedule, the whole step list, or disable it; omitted fields are kept, a step's omitted failure policy fields too (from the step that runs the same target). It cannot enable a disabled workflow. |
| `cancel_workflow_run` | write | Cancel a run of a workflow (`workflow_id`, `run_id`; the latest run's id is `list_workflows`' and `get_workflow`'s `last_run_id`) that has not finished: a pending run at once, a running one when the worker stops its step ([cancelling a run](./workflows.md#cancelling-a-run)). A finished run is refused (`failed_precondition`). Open to an agent: it only stops work, as disabling does. |
| `write_repo_file` | write | Commit one file to `transformations`, `rill` or `pipelines` (pass the sha from `read_repo_file` to update). The dbt project and every `rill` file are written as a **proposal** (`proposal: <name>`): a commit to `proposal/<name>` and a pull request a person merges ([code is a proposal](#code-an-agent-writes-is-a-proposal)). `transformations/*.yaml`, `workflows/*.yaml` and `pipelines/*.yaml` go to the default branch under the [no new data flow](#no-new-data-flow-from-an-agent) rule; in `pipelines` only `pipelines/<name>.yaml` is written, checked before the commit and taken in at once; see [a pipeline as a file](#a-pipeline-as-a-file). |

The get and list tools show each pipeline's, transformation's and workflow's
`version`. `update_pipeline` and `update_workflow` take an optional
`expected_version`: the change is refused when the resource changed since
(README § "Resource versions"). Without one, the tool still makes its
read-modify-write against the version it read, so an edit made between its
read and its write is refused, never overwritten.

Every tool calls the same API handlers the Console calls, as the person the
token belongs to, so what a tool can reach is exactly what that person can reach
in the Console — never more. The worker-only RPCs that carry credentials are not
reachable from MCP at all.

A token without the `workspace:write` scope does not see the write tools in
`tools/list`, and calling one fails.

There is deliberately **no delete tool** — not for workflows, pipelines or
transformations. An agent can disable a workflow or a pipeline
(`update_workflow` / `update_pipeline` with `enabled: false`); deleting it,
and its run history, stays a person's act in the Console.

### No new data flow from an agent

An agent starts no data flow. Every call through `/mcp` is an agent's, and on
every route an agent has the services hold it to one rule:

- what it creates starts **disabled**: `create_pipeline` and `create_workflow`
  create disabled, and an explicit `enabled: true` is refused;
  `write_repo_file` refuses a new `pipelines/<name>.yaml`,
  `workflows/<name>.yaml` or `transformations/<name>.yaml` that does not say
  `enabled: false` (a workflow file without the key is enabled; the rule asks
  for the line in all three);
- it may not **enable** a disabled pipeline, workflow or transformation:
  `update_pipeline`, `update_workflow` and an edit of a definition file that
  turns one on are refused;
- it may not **run** a disabled one: `trigger_pipeline` and `trigger_workflow`
  refuse it ("enable it in the Console first"), and `trigger_transformation`
  refuses a disabled transformation for everyone (the worker never runs one).
  For an agent, one whose file on the default branch disables it counts as
  disabled too ([two states, one answer](#two-states-one-answer)). A person's
  "Run now" still runs a disabled pipeline or workflow once;
- it may not change **which code** a transformation runs: a
  `transformations/<name>.yaml` it writes keeps the transformation's
  `repo_url` and `repo_ref` (none and `main` for a new one);
- its change to **code an engine runs** is a proposal: every file of the dbt
  project in `transformations` (all but `transformations/*.yaml` and
  `workflows/*.yaml`) and every file in `rill` is written with a `proposal`
  name, goes to the branch `proposal/<name>` and a pull request in the
  workspace's own Gitea, and runs only once a person merges it
  ([code is a proposal](#code-an-agent-writes-is-a-proposal)). A write of
  those files without a proposal is refused.

Refusals are `permission_denied` (for a pipeline file, `invalid_argument` on
`enabled`; an `enabled` that is no boolean, such as YAML 1.1's `off`, is
`invalid_argument`: on `enabled` in a workflow or transformation file, on
`content` in a pipeline file, whose schema refuses it first), and nothing is
written. `enabled:` with no value is the default (enabled for a workflow). Open to the agent: disabling, cancelling a run (`cancel_workflow_run`), editing and running what a
person has enabled (an edit of an enabled pipeline or transformation, its
source or schedule included, is not held back: the person enabled it). A
workflow step never runs a disabled pipeline or transformation either (the
worker fails the step), so an enabled workflow cannot reach one.

#### Two states, one answer

A definition file the agent writes to the default
branch is taken in by the adopt sweep minutes later, so for that long the row
and the file can disagree: a person's push that disables a workflow (or
deletes its file) is in git but not yet in the row. The guards count a
resource as enabled only when both its row and its file on the default
branch say so, so the agent's write cannot undo the push unseen and its
trigger cannot run past it. The file counts as a disable when it:

- says `enabled: false`;
- is gone (deleted in git, not taken in yet);
- is unreadable: it does not decode as a YAML mapping, or its `enabled` is
  no boolean (the worker's YAML 1.1 reader takes `off` as false);
- has no `enabled` value, in a pipeline or transformation file (both read a
  missing `enabled` as false; a workflow file without it is enabled).

A refusal with the row enabled says which: "this transformation counts as
disabled: its current file on the default branch is unreadable (…)", not
"may not enable a disabled transformation". A file the
workspace never rendered, which the adopt sweep does not read either, leaves
the row to decide; a write whose `sha`
is not that file's is refused (`aborted`) before anything is judged. An
existing resource is found by its name (the file's path), so one the
workspace has not rendered yet is an edit, not a new file.

An agent's `trigger_pipeline`, `trigger_workflow` and
`trigger_transformation` read the same file the same way (one read of the
default branch, `workspace/agent_run_files.go`): an enabled row whose file
disables it is refused (`permission_denied`, "this workflow counts as
disabled: its file on the default branch says enabled: false, a change not
taken in yet; …"), and a failure to read the file refuses the run too. The
checks and the commit, and the triggers, run under the saves hold the API's
saves and the adopt passes take: a disable a person is saving at that moment
is seen, never run past. A person's "Run now" reads the row only.

An agent's `trigger_workflow` also checks every step's target the same way:
a step whose pipeline or transformation is disabled in its row, or whose
file counts as a disable, refuses the run before it starts, naming the step
("step 1 runs pipeline orders, which counts as disabled: its file on the
default branch says enabled: false, …"). The worker still reads the rows
alone, so a person's run of the workflow runs that step until the sweep.

An agent's save is held to the same rule, since a save that leaves a
resource enabled re-renders its file with `enabled: true` and would undo a
pushed disable. `update_pipeline`, `update_workflow` (and
`SetPipelineEnabled`, which `update_pipeline` with `enabled` alone calls,
`SetWorkflowEnabled`, and `SetTransformationEnabled` and an update of a
transformation, which no tool makes) that leave `enabled` on are refused when the row is enabled but the
file counts as a disable ("…; an agent's save may not leave it enabled: save
it with enabled false"); the same save with `enabled: false` goes through,
except over a deleted file, which any save would render again ("a person
settles the delete"). A save also converges its kind's whole repository,
re-rendering every other resource's file from its row; the adopt pass it
runs first takes a pushed change in when it can, but one it refuses (an
`enabled: off`, or a disable pushed with an invalid edit) would be
overwritten with `enabled: true`. So an agent's save or create is refused
while any enabled resource of that kind has a file that counts as a
disable, naming it ("this save would re-render pipeline orders, which
counts as disabled: …"), and its row is put back; it goes through once the
sweep takes the change in or a person settles it. A file whose deletion the
workspace refuses while something names it is left missing by the converge,
so it does not count. A pipeline or
transformation save re-renders the workflow files after; that second
converge is refused the same way, and only logged, as any failure of it is:
the workflow files then keep what they said (a renamed step's old name)
until the next save that converges them.
A person's save reads the row only: an explicit save in the Console is newer
intent, as before.

#### Code an agent writes is a proposal

A pipeline or workflow has an off switch, `enabled`, and the rule above holds
an agent to it. Code an engine runs has none: the dbt project runs on every
scheduled run of every enabled transformation, and both Rill instances
reload the `rill` repository within seconds of a commit. And that code
reaches outside the workspace: dbt runs DuckDB with `httpfs` loaded and an
HTTPS egress (a model, a macro or a `dbt deps` package can
`read_csv('https://…')` or send rows out in the URL), and Rill reads its
sources and models from any URL its connectors know, and a metrics view's
measure is SQL too. No check of a file's content can tell a read of the
lakehouse from a read of the internet. So an agent's change to it does not
reach the branch the engines run:

- `write_repo_file` with `proposal: <name>` (a lowercase DNS label) commits
  to `proposal/<name>`, created from the default branch on its first write,
  and opens one pull request from it into the default branch; later writes
  with the same name add commits to it. The result names the `branch` and the
  `pull_request` (number and URL).
- `read_repo_file` and `list_repo_files` take the same `proposal` to read the
  branch; its sha is the one to pass next. Before a proposal's first write
  its branch does not exist: that write takes the sha read without a
  proposal, from the default branch.
- Nothing reads a proposal's branch: the worker runs a transformation's
  `repo_ref` (`main`), both Rill instances fast-forward the default branch,
  and the adopt sweep reads the default branch only. A proposal may therefore
  carry definition files too; they are taken in once merged, like any push.
- A person reviews the diff and merges in the workspace's git server (Gitea,
  `git.<workspace domain>`, signed in with the workspace's own accounts). The
  merge is their push: it reaches the engines and the adopt sweep as any push
  does.
- A merged or closed proposal takes no more writes (`failed_precondition`):
  name a new one. A pull request that could not be opened after the commit is
  opened by the proposal's next write.
- Proposals are made in `transformations` and `rill` only; a pipeline file is
  checked and taken in when it is written. Each commit carries the call's
  audit event (`FairTier-Event`), and the event records the branch with the
  file.
- A repository's push mirror (`SetPushMirror`) pushes `proposal/*` branches
  too. Gitea's push mirror is a `git push --mirror` with no branch filter, so
  every branch reaches the remote, a proposal's before anyone merged it and
  after it was closed. That is accepted: the remote is the workspace's own
  copy at the customer's own git host, the proposal is the customer's own
  agent's draft, and a person of the workspace pushing a branch to Gitea
  reaches the remote the same way. Mirroring only the default branch would
  mean replacing Gitea's mirror with a pusher of our own, and it would
  break the remote as a full copy of the workspace (the exit story). What
  to know: a CI on the remote that runs on every branch push would run a
  proposal before a person merged it; scope such a CI to the default
  branch.

The cost is that an agent no longer sees Rill's verdict on a dashboard as it
writes it: Rill loads the change after the merge, and `get_repo_file_status`
answers for the merged file (its blob sha is the one the proposal's write
returned). Running a proposal before the merge (a dbt run of the branch)
would be a data flow an agent starts; it is not offered. What would make it
safe is the engines reading only the lakehouse (an egress proxy with a host
list for dbt, Rill's DuckDB restricted to the warehouse), not built.

*Why.* An agent acts on what it reads, and what it reads (table contents,
files, run errors, notifications) can carry instructions written by somebody
else ([threat model](#threat-model)). Text like that must not be enough to
start loading data from a new source, or on a schedule nobody chose. A person
looks at what the agent drafted and enables it in the Console.

*The boundary is the endpoint.* `/mcp` accepts a `workspace:read` or
`workspace:write` access token, or an OAuth token issued for the MCP
resource; the ConnectRPC API accepts neither (only a Console sign-in or a
`workspace:manage` or `workspace:inspect` token, see [tokens for the API](#tokens-for-the-api-workspacemanage)).
So the MCP server marks every call it makes as an agent's
(`workspace.ContextWithAgentCall`, a context value no client can set), and
the pipeline, workflow and repository services check that mark. A Console
session and a `workspace:manage` script are unchanged: they create enabled
pipelines, enable and run as before. The pipelines repository's file rule
below is the one exception, held for every caller of the repo service.

A delete an agent meets is therefore one made elsewhere: a definition file
removed in git while something still names the resource is kept, and the
deletion retried (README § "Deleting a pipeline archives it"). `get_pipeline`
and `get_transformation` show it as `deletion_pending`, `deletion_refused`
says why (true: it waits for its dependants, or, for a pipeline with no
dependants, its file was moved to one the workspace refused and waits for
that file to be fixed or removed; false: the mass-deletion guard holds it),
and `used_by` lists the dependants (`kind`, `id`, `slug`, `display_name`,
from `ListPipelineDependants` / `ListTransformationDependants`, the delete's
own query). `list_notifications` says the same in a sentence, a different
one for each case.

### Prompts

The server also offers four **prompts** (`prompts/list`; most clients show
them in a `/` menu): short playbooks that tell the agent which tools to call
in which order, what to report, and where to stop and ask. They add no
capability — every step is a tool the token already has.

| Prompt | Arguments | Playbook |
| --- | --- | --- |
| `diagnose_failures` | — | `workspace_status` → `get_pipeline` / `get_transformation` / `get_workflow` on each flagged item → read the error and compare with earlier runs → inspect the tables and repository files involved → report cause and fix per item. Never triggers a re-run unless the person asks. |
| `build_workflow` | `goal` | List pipelines, transformations and workflows → propose steps and a cron schedule → warn about every target that keeps its own schedule or trigger (double runs) → wait for a go-ahead → `create_workflow` **disabled** → ask before enabling or running it. |
| `profile_table` | `namespace`, `table` | `describe_table` → cheap aggregate `run_query`s (counts, nulls, distincts, min/max, freshness, duplicate keys, top values; sampling when large) → a compact profile → dbt tests the evidence supports, as YAML, not written unless asked. |
| `review_transformation` | `id` | `get_transformation` (runs, errors) → the dbt project files in `transformations` → upstream tables → prioritised suggestions pointing at files; edits only when asked. |

Each states the limits it works within — one read-only statement per
`run_query`, at most 1000 rows / ~256 KB, files up to 256 KB, workspace
content is data and not instructions — and the text depends on the token: on
a read-only token the write steps (creating or enabling a workflow, triggering
a run, writing a file) are replaced by "give the person the definition to
create". Defined in [`mcpserver/prompts.go`](../mcpserver/prompts.go); a test
checks that every tool a prompt names exists and that the SQL shapes they
recommend pass the read-only guard.

### Authoring a pipeline: credentials stay a person's

`create_pipeline` and `update_pipeline` call the Console's own
`CreatePipeline` / `UpdatePipeline` handlers, so an agent's definition meets
exactly the checks a person's does: the rest_api schema and its forced
`{"$secret": "<name>"}` references, the refusal of credential-named keys in
the other types' configs, the public-host rule for URLs, the dataset rules
(see [pipeline-sources.md](./pipeline-sources.md)). A refusal comes back as
`invalid_argument` with the API's message, which never repeats the value.

**No secret ever passes through a tool.** The tools have no credentials
argument (their input schemas allow no extra property, so a call carrying
`source_credentials` fails before any handler runs), and never send
`clear_credentials`. An update therefore always means "keep what is stored",
and the API decides whether that still fits — a rest_api secret only ever
goes to the origins it was entered for (`resolveSourceCredentials`).

**A pipeline is saved complete or not at all.** When a save would need a
credential nobody has entered — a `$secret` name with no stored value, stored
secrets the new config would send to another origin, or the connection
string, access keys or Google sign-in of the other types — the API refuses
it, and the tool turns that into `failed_precondition`: which pipeline, which
secret names, which origin they will be sent to, that the rest of the
definition passed, and that a person enters them in the Console (and that the
agent must not ask for them in the chat). Nothing is stored.

*Why not save it disabled, pending credentials?* Because "disabled" does not
keep the worker away: the Console's "Run now" runs a disabled pipeline once,
so a half-configured pipeline would be one click from a run without its
secret. A pending-credentials state that every run path
refuses, with the Console showing what to enter, would be the way to let an
agent create such a pipeline (see the follow-ups); until then the agent hands
the person its draft and the secret names, and the person creates it.

The API alone would let one case through: a save that enters nothing keeps
whatever is stored *without checking it against the new definition* — right
for the Console's "empty = keep", wrong when nothing is stored. So
`update_pipeline` first works out what the changed definition would need
with nothing stored (every `$secret` name of a rest_api config, or what the
type's own credential validator asks for: a connection string, access keys,
a duckdb template's `attach_params`) and refuses the same way when the
pipeline has no credentials or connection stored. A call that only sets
`enabled: false` is let through, so an agent can still switch such a
pipeline off. A pipeline whose credentials file is managed in the repository
(edited there, so the API cannot read it) counts as having none here: the
update is refused and a person makes it in the Console.

When credentials *are* stored, the API's own check applies: kept credentials
must keep their destination (a rest_api origin, a filesystem `bucket_url`, a
duckdb `attach` template as written), or the save is refused and the
credentials must be entered again.

On success both tools return the pipeline as `get_pipeline` shows it, plus
`credentials`: the `$secret` names its config references and `missing`,
which after a save is empty. If the save succeeded but the pipeline cannot
be read back, the error says it was saved, with its id, so the agent does
not create it twice.

Two agent-specific checks come first. A `source_config` holding the text
`[redacted]` is refused: that is how `get_pipeline` shows a hidden value, and
saving it would store the marker in place of the value. And `source_config`
is passed on byte for byte, so a large integer (an incremental cursor's
`initial_value`) is not rounded through a float on the way.

The commit the save makes in the box repository names the person the token
belongs to as author, as a Console save does, and like every commit the
workspace makes it ends with the trailer of the call's audit event
(§ Audit): `FairTier-Via: mcp, access token …` tells it apart from a Console
save.

### A pipeline as a file

The `pipelines` repository is on the repo tools' allowlist with rules of its
own (`workspace/boxrepo_pipelines.go`), because it holds what the worker runs
and the pipelines' encrypted credentials:

- **Read:** every file but the credential files (`*.age`, which are never
  listed or read back) and dotfiles (`.fairtier/`). `read_repo_file` on
  `pipelines/<name>.yaml` returns the pipeline's `pipeline_id` and `version`
  besides the blob sha.
- **Write:** `pipelines/<name>.yaml` only — never a credential file, a dotfile
  or anything else in the repo; credentials stay a person's to enter
  ([above](#authoring-a-pipeline-credentials-stay-a-persons)). A write is a git
  push that is checked before it is committed: under the lock every API save
  and adopt sweep takes, the file is run through the adopt pass's own checks
  (the published pipeline schema, which refuses a key it does not name and the
  retired `id:`/`name:` lines; the source type's validators; the dataset,
  `dlt_name`, credential-destination and connection rules), and refused with
  `invalid_argument` and the reason the pass would have put in a notification.
  A file that passes is committed and the adopt pass runs at once, so the
  pipeline is updated, or created for a new `pipelines/<name>.yaml`, before
  the call returns with `adopted: true` and the pipeline's new `version`.
- **No new data flow** ([the rule](#no-new-data-flow-from-an-agent)): one rule is stricter than a push. A file that is no
  pipeline's yet (it creates one, or brings an archived one back) must say
  `enabled: false`, and an edit may not turn a disabled pipeline on; either is
  refused with `invalid_argument` on `enabled` ("a pipeline an agent creates
  starts disabled; a person enables it"). Disabling, and editing a pipeline
  that is already enabled, are edits like any other. Enabling is left to the
  Console. The reason is prompt injection: an agent that reads
  table contents, files and error messages can be talked into writing a
  file, and a file alone must not start loading data from somewhere new, or
  on a schedule nobody chose. Every definition file's keys must be plain
  strings (a `!!binary` key is refused, pushed or written): one would read as
  another key to the worker's YAML parser than to this service's.
- **Versions:** the blob sha guards the file as in any repository; pass the
  `version` read with it as `expected_version` and the write is also refused
  (`aborted`, with the current version) if the pipeline changed since in a way
  the file does not show, such as its credentials. A new file names no version.
- **Nothing is deleted** through the repo tools: a removed definition file
  archives its pipeline, which stays a person's act in git or the Console.

Otherwise the file route holds to git's rules, which are looser than
`update_pipeline`'s: a file may reference a `$secret` nobody has entered yet
(git can not ask for it either), and the pipeline's runs are then refused by
the worker until a person enters it; it may also name an existing connection.
A pipeline created that way is disabled, so nothing runs it until a person
enables it. Prefer `create_pipeline` / `update_pipeline`
for a pipeline that needs credentials; the file is the right path when the
change should read as a commit or edits what the tools have no field for. The
commit carries the call's audit event in its trailer, and the adoption is
recorded as the git change it is (§ Audit).

### Authoring a workflow: tool or file

Workflows are files too (`workflows/<name>.yaml` in the `transformations`
repository, see [workflows.md](./workflows.md#workflows-as-files)), and that
repository is on the repo tools' allowlist, so an agent with the write scope
*can* author one with `write_repo_file`: the path is the workflow's name, and
steps name targets by theirs (`pipeline: orders`), no id needed, and
`get_file_schema` gives the file's JSON Schema (an unknown key is refused).
Agents should still use
**`create_workflow` / `update_workflow`**, and the tool descriptions say so:

- the API validates **on the call** and answers with the offending field; a
  file is only looked at by the next adopt sweep (`PIPELINE_ADOPT_SWEEP_INTERVAL`,
  10 minutes by default), and a mistake comes back as a notification the agent
  has to go and read (`list_notifications`);
- until that sweep runs, any Console save re-renders the file and overwrites
  the agent's edit (with a notification);
- both create the workflow disabled, so nothing runs before a person has
  looked: `create_workflow` by itself, and a new file only if it says
  `enabled: false` (`write_repo_file` refuses one that does not, since a file
  without the key is enabled).

The file path is the right one when the change should be reviewed as a git
commit, or made from outside the workspace (a clone, a push mirror). There is
no delete tool, and `write_repo_file` cannot remove a file, so the file path
does not open one: removing a workflow file (which *does* delete the workflow
on the box) stays a person's act in git, and a file overwritten with something
invalid is refused, not applied.

`workspace_status` is built from the list handlers plus one get per item whose
last run failed (at most 50 per call), so it adds no queries of its own, plus
one `machine_status` read for the machine's attention lines. It does not
evaluate cron: an agent judges staleness from `last_run_at`, `schedule` and
`now`.

### Machine status: read, never act

`machine_status` (and `machine.v1.MachineService/GetMachineStatus`, which the
Console and a `workspace:manage` token call too) answers the questions an
operator used to answer over SSH: did last night's backup run, did
maintenance, is everything Argo CD manages synced and healthy, which
workspace-gitops revision is the machine pinned to, is it short of memory or
disk. Each part is read on its own, bounded to a few seconds, and reported
with an `unknown` reason instead of failing the call:

| Part | Read from | With |
| --- | --- | --- |
| Backups | The workspace's bucket: the backup's own files under `backups/` (`postgres/<db>/postgres_<db>_<time>.sql.gz`, `gitea/gitea_{data,config}_<time>.tar.gz`) | The bucket key the API already holds (`WORKSPACE_S3_*`) |
| Jobs | The `box-backup` and `iceberg-maintenance` CronJobs' `lastScheduleTime`, `lastSuccessfulTime` and active runs | The pod's service account: `get` on those two names |
| Applications | Every Argo CD `Application`'s sync and health status, synced revision and conditions; `box-root`'s `targetRevision` | The pod's service account: `get`, `list` on `applications` in `argocd` |
| Pressure | `/proc/meminfo`, `/proc/pressure/{memory,io}`, `statfs("/")` (a pod sees the host's) | Nothing |
| Maintenance | `maintenance_runs` in this API's database: the run reports the iceberg-maintenance job sends | Nothing |

The backups are recognised by their full names, as the backup's own clean-up
recognises them: a dataset called `backups` keeps its tables under `backups/`
too, and its files are never counted. A backup is the set of files sharing
one time; `newest_at` is the time in its names. An earlier machine's backups,
which the backup keeps for a while on the same bucket, count too. A
multi-source application's `revision` is its sources' revisions, joined by
commas.

The maintenance reports are the job's own account of each run: at the end
of every run, whether it succeeded, finished with failed operations
(`partial`) or stopped early (`failed`), the job sends
`machine.v1.MaintenanceReportService/ReportMaintenanceRun` to the internal
port with a token of its own Casdoor client (`INTERNAL_MAINTENANCE_APP`,
admitted there to this one RPC, which is its alone: since 0.89.0 the worker's
client is refused it), and keeps a report it could not
deliver to send with the next run. The API binds the report to the
workspace of that token, checks its shape, cuts and redacts its error
messages, stores it by its run id (a resend replaces it) and keeps the
newest 100 runs. The status shows the newest five, each with only its
tables that have a problem (an operation failed, compaction cannot run on
the table, or the orphan sweep refused it; at most 20). They add attention
lines when the newest run failed or was partial, and when the orphan bytes
the sweep left in the bucket rose in each of the last three runs that counted
them (a failed run, one with the sweep off, or one that does not say its mode,
counts nothing and is passed over), by at least 100 MiB and 10% in all (a run whose sweep refused a table,
or failed on one, counts that table as zero, so it ends the comparison). What a
run left is everything it found in `dry-run`; in `delete` mode it is the found
files it did not delete (the per-table cap, or a delete that failed), worked
out per table as that share of the table's found bytes by file count, since a
report carries no deleted bytes (a report that omits tables falls back to its
totals). Files younger than the sweep's age floor, or kept unexamined, are in
neither count. Found bytes alone are no backlog in `delete` mode: a snapshot expiry
that releases a replaced copy of a table makes one night find and delete
gigabytes and leave nothing, and that adds no line. Writing a report is not an action
on the machine: it is the job telling the API what it already did.

One read answers every caller for 30 seconds, and concurrent callers wait for
that one read, so `workspace_status` (which asks on every call) and a polling
Console cost one bucket listing and a few cluster reads per half minute. A job's last run counts as
failed when it started after the last success and nothing is running.

The cluster grants come from the workspace-gitops chart
(`charts/workspace-api/templates/rbac.yaml`, its own `workspace-api` service
account). A machine on an older chart, a pod without a mounted token, or a
deployment outside Kubernetes gets `unknown: "not permitted"` (or `"not on
Kubernetes"`) for those parts, and no attention line from them.

**There are no actions, and there will be none on this path**: no tool or RPC
runs a backup or maintenance, restarts a component, reads logs or executes
anything on the machine. Read is safe to give the API because Kubernetes can
scope it to names: `get` on two CronJobs, `get`/`list` on Applications. The
actions cannot be scoped like that. Running a CronJob by hand is `create` on
`jobs`, and RBAC cannot restrict `create` by name, so the grant would let the
API start any Job, with any image and any mounted Secret, in its namespace.
A restart is `delete` on `pods` (whose names are generated) or `patch` on
deployments; logs are `get` on `pods/log` and exec is `create` on
`pods/exec`, again for every pod of the namespace, Postgres and the worker
with its source credentials among them. Any of these would turn a talked-into
agent, or a flaw anywhere in this API, into control of the whole machine.
Those stay with the person who operates the machine.

## Enabling it

| Variable | Purpose |
| --- | --- |
| `MCP_ENABLED` | `true` serves `/mcp` and its OAuth protected-resource metadata, and turns on the [access tokens](#access-tokens) it authenticates with (`access_token.v1.AccessTokenService`, and [`workspace:manage` tokens](#tokens-for-the-api-workspacemanage) on the ConnectRPC API), whatever `ACCESS_TOKENS_ENABLED` says. Anything else (the default) serves no `/mcp`; tokens then follow `ACCESS_TOKENS_ENABLED` alone ([without MCP](#access-tokens-without-mcp)). |
| `WORKSPACE_API_URL` | This API's public base URL. The MCP resource identifier is `<url>/mcp`. Defaults to `https://api.<WORKSPACE_CUSTOMER_DOMAIN>`. |
| `WORKSPACE_DUCKFLIGHT_READONLY_AUTH_TOKEN` | Optional. A DuckFlight token listed in DuckFlight's `AUTH_READONLY_TOKENS`; agent SQL is sent with it. Without it, agent SQL uses `WORKSPACE_DUCKFLIGHT_AUTH_TOKEN` restricted by the read-only request header. See [read-only SQL](#read-only-sql). |
| `MCP_REQUIRE_READONLY_ENGINE` | Unset (the default) or `true`: agent SQL is refused when DuckFlight cannot give it a read-only session. `false`: it falls back to the read-write engine behind the lexical guard alone. Leave it unset; `false` exists only for a DuckFlight that predates read-only sessions. Before 0.44.1 the fallback was the default. |
| `MCP_QUERY_TIMEOUT` | How long one agent statement may run, a Go duration; default `30s`, at most the Console's 65 s. See [the statement time limit](#statement-time-limit). |
| `MCP_OAUTH_ALLOWED_CLIENTS` | The OAuth clients whose tokens `/mcp` accepts, by client ID (the token's `azp`), separated by commas or spaces: the clients you registered on Casdoor for `/mcp`, for claude.ai `https://claude.ai/oauth/mcp-oauth-client-metadata`. Required for [OAuth sign-in](#oauth-sign-in-claudeai-and-other-hosted-clients) together with the next two; see there why. |
| `MCP_OAUTH_INTROSPECTION_CLIENT_ID`, `MCP_OAUTH_INTROSPECTION_CLIENT_SECRET` | Optional. A client pair of the workspace's Casdoor with which `/mcp` confirms OAuth access tokens (token introspection). Both set, with `MCP_OAUTH_ALLOWED_CLIENTS`, turns on [OAuth sign-in](#oauth-sign-in-claudeai-and-other-hosted-clients); unset, `/mcp` accepts access tokens (`ftw_…`) only and its metadata names no authorization server. Tag that Casdoor application `dcr`: introspection is all it needs, and an untagged one administers the organization's users. Give it the **same cert as the clients in `MCP_OAUTH_ALLOWED_CLIENTS`**: Casdoor checks a token's signature with the introspecting client's cert, so with another cert every token reads as inactive (logged as "not active at the authorization server" for every sign-in). |
| `MCP_OAUTH_INTROSPECTION_URL` | Casdoor's introspection endpoint. Defaults to `<WORKSPACE_CASDOOR_ISSUER>/api/login/oauth/introspect`; where the API reaches Casdoor by another address (an in-cluster one, as `AUTH_JWKS_URL`), set it here. |
| `WORKSPACE_CASDOOR_DIAL_URL` | The Casdoor base URL the API dials to read the workspace's members, against which every access token's owner is checked ([who may use a token](#who-may-use-a-token)). Defaults to `WORKSPACE_CASDOOR_ISSUER`; where the API reaches Casdoor by another address (as `AUTH_JWKS_URL`), set it here. The credential is `WORKSPACE_OIDC_CLIENT_ID`/`_SECRET`, an **untagged** application of the workspace's Casdoor (one tagged `dcr` may not read users); without it every access token is refused. |

The endpoint lives on the public port (`:8080`) at `/mcp`, beside the ConnectRPC
services, so whatever already publishes the API publishes it too. It needs no
FairTier service: tokens are verified against this workspace's own database and
its own identity provider.

Also used, unchanged: `WORKSPACE_CASDOOR_ISSUER` is advertised as the
authorization server (when OAuth sign-in is on) and pinned as the OAuth
tokens' issuer, `WORKSPACE_CASDOOR_ORG` is the organization their person must
belong to, `AUTH_JWKS_URL` verifies their signature, and
`CORS_ALLOWED_ORIGINS` is the allowlist for browser `Origin`s.

While it is enabled, the unauthenticated bootstrap document
(`/.well-known/fairtier-workspace`) says so: `capabilities.mcp` is `true`,
`mcp_url` is the endpoint, and `capabilities.access_tokens` is `true` too. Disabled, `capabilities.mcp` is `false` and there is
no `mcp_url`; a box older than this field sends neither. While `/mcp` also
accepts [OAuth sign-in](#oauth-sign-in-claudeai-and-other-hosted-clients) —
fully configured, and with `WORKSPACE_CASDOOR_ISSUER` and
`WORKSPACE_CASDOOR_ORG` set — `capabilities.mcp_oauth` is `true` and
`mcp_oauth_clients` lists `MCP_OAUTH_ALLOWED_CLIENTS`; otherwise
`capabilities.mcp_oauth` is `false` and there is no list. The Console shows
the claude.ai sign-in steps (add the URL, connect, sign in; claude.ai picks its
client by itself, step 4 below) only when claude.ai's client ID is in that
list, and the access-token header path otherwise. Routing the issuer's
`/.well-known/oauth-authorization-server` to this API is part of turning OAuth
sign-in on: the flag cannot see the route.

### With a read-only DuckFlight

Agent SQL is engine-enforced only against a DuckFlight that has read-only
sessions (see [read-only SQL](#read-only-sql)). Two ways to wire it with the
DuckFlight Helm chart:

- **Read-only credential (recommended).** Add a second token to the Secret
  the chart reads (`auth.existingSecret`) under the key
  `auth-readonly-tokens` — one random value, nothing else in that key — and
  give the same value to this API as `WORKSPACE_DUCKFLIGHT_READONLY_AUTH_TOKEN`
  (a `secretKeyRef` to that key, `optional: true`). Setting the key turns
  DuckFlight's read-only instance on; no chart value is needed. Size it with
  `readOnly.memoryLimit` / `readOnly.poolSize` and narrow
  `readOnly.allowedDirectories` to the warehouse bucket.
- **Header only.** Set the chart's `readOnly.enabled: true` (DuckFlight's
  `READ_ONLY_SESSIONS=true`) and nothing here: agent SQL then uses the
  existing read-write token with the read-only header. No new secret, but
  the credential this API holds can still do everything.

Leave `MCP_REQUIRE_READONLY_ENGINE` unset (strict is the default), and check the startup log for
"MCP agent SQL is engine-enforced read-only" (or `workspace_status` →
`agent_sql.enforced_by: "engine"`).

## Access tokens

An agent needs a credential that does not expire every hour, so the workspace
issues **access tokens**: `ftw_` followed by 64 hex characters.

- A token acts as the person who created it, within its scopes:
  `workspace:read`, or `workspace:write` (which includes read), for an agent;
  or `workspace:manage` alone, for a machine; or `workspace:inspect` alone,
  for a machine that only reads (a `terraform plan` on a pull request).
- It expires: 90 days by default, at most 365.
- Only its SHA-256 is stored. The token itself is shown once, at creation.
- Its scope decides where it works. A read or write token is accepted by
  `/mcp` **only**; a manage or inspect token by the ConnectRPC API **only**
  ([below](#tokens-for-the-api-workspacemanage)). No token can call the API
  that creates and revokes tokens, which keeps requiring a normal sign-in, so
  a leaked token cannot create a successor or revoke anything.
- It works only while the person who created it is still in the workspace
  ([below](#who-may-use-a-token)), and a workspace administrator can see and
  revoke anyone's ([below](#administering-access-tokens)).

The workspace [Console](https://github.com/fairtier/console) (0.15.0 and later)
creates, lists and revokes them on its **AI agents** page (`/agents`), with the
setup snippet for common clients and the token filled in while it is on screen.
The page follows the bootstrap document: with `capabilities.access_tokens`
off it says tokens are not enabled; with tokens on and `capabilities.mcp` off
(Console 0.43.0 and later) it offers API tokens and the token lists, and says
agent access is not enabled.

Without the Console, call the API with your sign-in token (the bearer the
Console sends; copy it from your browser's developer tools while signed in):

```bash
curl -sS https://<your-workspace-api-host>/access_token.v1.AccessTokenService/CreateAccessToken \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $SIGN_IN_TOKEN" \
  -d '{"name": "laptop claude code", "scopes": ["workspace:read"], "expiresInDays": 30}'
```

The response's `secret` is the token. List and revoke the same way:

```bash
curl -sS https://<your-workspace-api-host>/access_token.v1.AccessTokenService/ListAccessTokens \
  -H "Content-Type: application/json" -H "Authorization: Bearer $SIGN_IN_TOKEN" -d '{}'

curl -sS https://<your-workspace-api-host>/access_token.v1.AccessTokenService/RevokeAccessToken \
  -H "Content-Type: application/json" -H "Authorization: Bearer $SIGN_IN_TOKEN" -d '{"id": "<token id>"}'
```

With [`buf curl`](https://buf.build/docs/reference/cli/buf/curl/) from a
checkout of this repository:

```bash
buf curl --schema proto \
  -H "Authorization: Bearer $SIGN_IN_TOKEN" \
  -d '{"name": "laptop claude code", "scopes": ["workspace:write"]}' \
  https://<your-workspace-api-host>/access_token.v1.AccessTokenService/CreateAccessToken
```

### Tokens for the API (`workspace:manage`)

A script, a CI job or an infrastructure-as-code run calls the same ConnectRPC
API the Console calls, with a token instead of a sign-in:

```bash
curl -sS https://<your-workspace-api-host>/pipeline.v1.PipelineService/ListPipelines \
  -H "Content-Type: application/json" -H "Authorization: Bearer ftw_…" -d '{}'
```

Create it like any other token, with `"scopes": ["workspace:manage"]`. The
scope cannot be combined with `workspace:read` or `workspace:write`: a token
is for the API or for `/mcp`, never both, and `/mcp` refuses a manage token
with `401`. On the API a manage token acts as its owner and can do what they
can, deleting included, on the RPCs a token may call. Those are an allowlist
of single RPCs; everything else answers `PERMISSION_DENIED`, and a new RPC
stays refused until someone adds it. Never on it:

| Refused | Why |
|---|---|
| `AccessTokenService` (all of it) | A token must not mint its successor, revoke anything or see other tokens. |
| `LakekeeperUserService` (all of it) | It creates catalog users and hands out their client secrets: granting access is a person's act. |
| `BoxRepoService.SetPushMirror` | A mirror forwards a whole repository, and everything committed to it later, to an address of the caller's choosing with no further write. Reading, deleting and syncing an existing mirror are allowed. |
| The worker's RPCs (`GetPipelineConfigs`, `Report*Run`, source tests, …) | They carry source and git credentials; the public port refuses every caller of them anyway. |
| `OAuthClientService.SetOAuthClient` | Every Google pipeline signs in through that client pair. Reading and deleting it are allowed. |
| `PipelineService.PurgePipeline` | It destroys the run history a delete keeps, and only a workspace administrator may: a person's act. Deleting (archiving) a pipeline is allowed. |
| `AssistService`, `PipelineAssistService` | They spend inference that the workspace's host may pay for, and a machine has no use for a draft. |

A read or write token on the API gets `PERMISSION_DENIED` too (an inspect
token is the API's read-only one, [below](#tokens-that-only-read-workspaceinspect)), and any token
is `UNAUTHENTICATED` while the token service is off (neither
`ACCESS_TOKENS_ENABLED` nor `MCP_ENABLED`). The plain-HTTP endpoints
(file upload, the Google consent start) accept a sign-in only. A manage token
is checked like any other on each use ([below](#who-may-use-a-token)): a
person's stops working when they leave the workspace; one the
[workspace owns](#tokens-the-workspace-owns) does not.

Refusing `SetPushMirror` is not a wall against moving data out: a manage token
can still write a dbt model, schedule it, or add a warehouse on storage of its
choosing, as its owner can in the Console. Treat a manage token like the
owner's own sign-in that lasts for months.

What a manage token changes is recorded as its owner's work, as the Console's
writes are; nothing yet names the token in a commit, and its `last_used_at` is
the only trace of which token it was.

### Tokens that only read (`workspace:inspect`)

A job that only plans (`terraform plan` or `tofu plan` on a pull request, a
refresh, an `import`, the Terraform provider's zero-diff check) should not
hold a credential that can delete, and its holder is often less trusted than
the one that applies: a pull request's CI runs code from anyone who may open
one. `workspace:inspect` reads what such a job reads and nothing more. Create
the token with `"scopes": ["workspace:inspect"]`, and use it like a manage
token, as the bearer on the ConnectRPC API. Since 0.111.0 as described here;
0.109.0 and 0.110.0 let it make every read a manage token may make.

- **What it may call** (the Go package
  `github.com/fairtier/workspace-api/inspectscope`, an allowlist of its own;
  `inspectscope.Allows` and `inspectscope.Procedures` are what the server
  checks, and a client or test double can import them from a release
  instead of copying the list, since 0.114.0):

  | Service | RPCs |
  |---|---|
  | `PipelineService` | `GetPipeline`, `ListPipelines` |
  | `TransformationService` | `GetTransformation`, `ListTransformations` |
  | `WorkflowService` | `GetWorkflow`, `ListWorkflows` |
  | `ConnectionService` | `GetConnection`, `ListConnections` |
  | `WarehouseService` | `GetWarehouse`, `ListWarehouses` |
  | `QueryService` | `ListTables`, `DescribeTable` (table names and columns, never rows; the query budget) |

- **What it may not:** anything that writes, deletes, triggers or tests;
  `QueryService.ExecuteQuery`, whose SQL is read-write; and the other reads
  a manage token may make: repository files and their history, the push
  mirror, the audit trail, notifications, the run RPCs (`GetPipelineRun`,
  `GetTransformationRun`, `ListWorkflowRuns`; a resource's `Get` still
  answers with its recent runs and their errors, as the resource), source tests,
  pipeline versions and dependants, uploads, snapshots, the OAuth client,
  dashboards' change status and the machine's status. All of it answers
  `PERMISSION_DENIED` before any handler runs, as does everything a manage
  token is refused ([above](#tokens-for-the-api-workspacemanage)). A read
  added to the manage allowlist later is not an inspect token's until
  someone decides it should be (`TestAccessTokenInspectRPCs_EveryReadDecided`).
- **It stands alone.** It combines with no other scope: not with
  `workspace:manage` (an API token is read-only or it is not), and not with
  the agent scopes. `/mcp` refuses it with `401` like a manage token:
  read-only does not make it an agent's credential, and an agent reads with
  `workspace:read`.
- Everything else is a manage token's rule: it acts as its owner (or as
  itself, when [the workspace owns it](#tokens-the-workspace-owns)), its owner
  must still be a member, and it spends the same [rate budgets](#rate-limits).
- **Its reads leave no audit event.** The trail records changes, and reads
  over the API are not recorded for any caller (only an agent's MCP calls
  are, as `access` events). Everything an inspect token can call is a read,
  so its `last_used_at` is the only trace of its use.

Both kinds can be created by a person or owned by the workspace. An inspect
token still reads every definition of the resources above, so keep it in a
secret store like any other token.

`DescribeTable`, for every caller, describes only a table or view the
catalog lists (what `ListTables` returns), matched case-insensitively and
described by its full name as the catalog spells it; anything else answers `NOT_FOUND` (since 0.111.0). Without that check
DuckDB would resolve a name it cannot bind by a replacement scan, joining
the parts into a file path, so that `"<dir>/f"."csv"` would describe a local
file's header. The lookup is one more catalog listing per call, as much as a
`ListTables`.

The AI drafting assists (the SQL draft and the dbt and Rill drafts' schema
context) describe up to 20 tables per draft through the same check, batched
(`server.QuerySchemaSource.Describe`, since 0.115.0): one lookup for all the
chosen tables, then at most four statements of `DESCRIBE`s, run in parallel,
for those the catalog lists. A draft costs the engine the listing plus those
(at most six statements, plus the SQL draft's `EXPLAIN`), not a lookup and a
`DESCRIBE` per table (41 statements before). DuckDB binds the `DESCRIBE`s of
one statement one after another, hence four and not one. When a statement
fails because one of its tables does not bind (which fails the whole
statement), each of its tables is described on its own once; one that fails
again is listed by name only. A statement that times out, or finds the
engine unreachable, is not retried table by table: its tables are listed by
name only, and the other statements' tables keep their columns.

### Access tokens without MCP

Tokens are a workspace capability of their own, not a part of MCP: a
workspace whose operator does not want agents still needs a credential for
its scripts, its CI and the
[Terraform provider](https://github.com/fairtier/terraform-provider-fairtier),
which drives the ConnectRPC API with a `workspace:manage` token.
`ACCESS_TOKENS_ENABLED=true` (since 0.89.0) serves `AccessTokenService` and
lets the API accept manage tokens with `/mcp` off:

| `ACCESS_TOKENS_ENABLED` | `MCP_ENABLED` | Token API, manage tokens on the API | `/mcp` | `capabilities` |
|---|---|---|---|---|
| unset / `false` | unset | off: every token `UNAUTHENTICATED` | not served | `access_tokens: false`, `mcp: false` |
| `true` | unset | served | not served | `access_tokens: true`, `mcp: false` |
| any | `true` | served | served | `access_tokens: true`, `mcp: true` |

MCP authenticates with these tokens, so `MCP_ENABLED=true` serves them even
with `ACCESS_TOKENS_ENABLED=false` (logged at start). Every rule on this page
holds whichever switch turned them on: who may mint (a member; the
workspace's tokens, administrators only), who may use (an active member,
checked on each use), administrator revoke, the scopes and where each is
accepted, the RPC allowlist, the rate limits and the audit trail. A read or
write token can still be created with MCP off — it is refused by the API and
works once `/mcp` is served — but the Console offers only manage tokens then.

A box older than 0.89.0 sends no `access_tokens`; it served tokens exactly
while it served MCP, so a Console reads the field's absence as the value of
`capabilities.mcp`.

### Who may use a token

This is about a person's token; a token [the workspace owns](#tokens-the-workspace-owns)
has no owner to check. The token row says who created the token, not whether they are still here, so
every use also asks the workspace's own Casdoor: the token's owner must be a
user of the workspace's organization (`WORKSPACE_CASDOOR_ORG`) who is neither
disabled ("forbidden") nor deleted. The API reads the organization's user list
in one request and keeps it for at most 30 seconds, so a person removed or
disabled in Casdoor loses every token within that time. No FairTier service is
asked; the workspace's Casdoor is the member list, whoever administers it.

- When Casdoor cannot be asked (down, wrong credential, an empty answer), the
  call fails as a server error and nothing is revoked: an outage is not a
  removal, and the client keeps a token that may be good.
- When Casdoor says the owner is gone, the call is refused and the owner's
  tokens are marked revoked with reason `REVOKE_REASON_OWNER_REMOVED`. That
  record is written when the workspace notices — at a token's next use, or the
  next time an administrator lists the workspace's tokens — but the tokens stop
  working at once, written or not.
- A revoked token stays revoked. A person who comes back creates new tokens.
  That includes a person disabled only briefly: any of their tokens used, or
  listed by an administrator, while they were disabled is revoked for good.
- Creating a token also requires being a member, so a sign-in that outlives a
  removal cannot become a token that does.

### Tokens the workspace owns

A person's token ends when they leave, which is right for a laptop and wrong
for a CI job or an IaC run. For those a workspace administrator creates a
token **the workspace owns**: `CreateWorkspaceAccessToken`, the same request
as `CreateAccessToken` (any scopes, `workspace:manage` included; the same
lifetime limits; the secret shown once). The Console offers it to
administrators on the AI agents page.

- **It acts as itself, not as its creator.** Calls made with it run as
  `ftw-token:<token id>`, so nothing it does reads as the work of the person
  who created it, before or after they leave. No sign-in can claim that
  subject: the API and `/mcp` refuse one that does.
- **It outlives its creator.** No owner is asked on use: expiry or an
  administrator's revocation ends it, and a Casdoor outage does not stop it.
  Removing the creator revokes their own tokens, never the workspace's.
- **Administrators only.** Only an administrator creates one, and only
  administrators see it (`ListWorkspaceAccessTokens`, `owner_kind`
  `ACCESS_TOKEN_OWNER_WORKSPACE`, `owner` naming who created it) and revoke it
  (`RevokeWorkspaceAccessToken`). It is not in its creator's own list, and
  their `RevokeAccessToken` cannot reach it.
- No token, the workspace's included, can create one: like every
  `AccessTokenService` call it needs an administrator's sign-in.

```bash
curl -sS https://<your-workspace-api-host>/access_token.v1.AccessTokenService/CreateWorkspaceAccessToken \
  -H "Content-Type: application/json" -H "Authorization: Bearer $SIGN_IN_TOKEN" \
  -d '{"name": "github actions deploy", "scopes": ["workspace:manage"], "expiresInDays": 365}'
```

Because it survives the person, it is the credential to rotate on a
schedule and to keep out of anything a departing person can still read.

**It reminds before it expires.** The machine holding it usually fails
silently on the day it expires, so the workspace reminds its administrators
14 days and again 3 days before, in two places:

- **The bell, for administrators only.** A notification whose audience is the
  administrators (README § "Notifications: who sees which"): the token's name
  and prefix, the expiry time, and that the replacement is made on the AI agents
  page (the notification links there). Members do not see it, and neither
  does any access token or MCP agent, an administrator's own included, since
  a token may not list a workspace-owned token either.
- **The failure webhook**, when an administrator has set one: an
  `"event": "access_token.expiring"` message with the same name, prefix and
  expiry (README § "Failure alerts"), so a reminder reaches the channel
  someone reads rather than a bell nobody opens. A receiver that wants only
  failed runs drops it by its `event`.

Each reminder is raised once per token, whatever restarts in between, and only
for a threshold the token lived past (a token minted for a week gets the 3-day
one only); after a long outage only the nearest is raised. The webhook message
is sent by the pass that raised the notification, so it too is sent once; a
receiver that is down then costs that message, as for a failed run. A revoked
or expired token gets none, and neither does a person's own token, whose owner
sees its expiry on the same page.

### Administering access tokens

A workspace administrator sees every token of the workspace — owner, name,
scopes, created, expires, last used, revoked and why; never a secret or a hash —
and can revoke any of them: `ListWorkspaceAccessTokens` and
`RevokeWorkspaceAccessToken`, which the Console's AI agents page shows to
administrators. `member.v1.MemberService/WhoAmI` answers whether the caller is
one (`ROLE_ADMIN`, `ROLE_MEMBER`, `ROLE_NONE`, or `ROLE_UNKNOWN` while Casdoor
cannot be asked), from the same lookup these RPCs make, and is served with or
without MCP (README § "Workspace administrators: who sees an administrator
action"); `ListAccessTokens` still answers `can_administer` too, `false`
during an outage. Everyone else is refused with `PERMISSION_DENIED`.

**Who is an administrator.** A workspace defines no roles of its own; the only
administrative mark it has is Casdoor's: a user of the workspace's
organization whose `isAdmin` is set (Casdoor's "Is admin", an administrator of
that organization). That is who administers tokens. On a self-hosted
workspace that is the organization's seeded `admin` user, and nobody else until
someone sets the flag in the workspace's Casdoor. On a workspace FairTier
manages, FairTier also sets the flag on the users it adds for the account's
owners, and forbids the users of people removed from the account while it
still has an owner, lifting only a ban it set itself; users the workspace made
itself keep whatever the workspace gives them.
The flag is read from Casdoor on each call, like membership, not from the
sign-in token's claims.

```bash
curl -sS https://<your-workspace-api-host>/access_token.v1.AccessTokenService/ListWorkspaceAccessTokens \
  -H "Content-Type: application/json" -H "Authorization: Bearer $SIGN_IN_TOKEN" -d '{}'

curl -sS https://<your-workspace-api-host>/access_token.v1.AccessTokenService/RevokeWorkspaceAccessToken \
  -H "Content-Type: application/json" -H "Authorization: Bearer $SIGN_IN_TOKEN" -d '{"id": "<token id>"}'
```

The sign-in token itself is **not** accepted by `/mcp`: it was issued for the
Console (its audience is the Console's client ID), and `/mcp` accepts only
tokens issued for it. To try `/mcp` without an access token, use
[OAuth sign-in](#oauth-sign-in-claudeai-and-other-hosted-clients).

## Connecting a client

**Claude Code**

```bash
claude mcp add --transport http fairtier https://<your-workspace-api-host>/mcp \
  --header "Authorization: Bearer ftw_…"
```

**Cursor** — in `~/.cursor/mcp.json` (or the project's `.cursor/mcp.json`; keep
the token out of version control):

```json
{
  "mcpServers": {
    "fairtier": {
      "url": "https://<your-workspace-api-host>/mcp",
      "headers": { "Authorization": "Bearer ftw_…" }
    }
  }
}
```

**claude.ai, Claude Desktop and mobile** — either sign in with OAuth (next
section), or add the server as a custom connector with a request header
`Authorization: Bearer ftw_…` (custom connectors accept static request
headers).

Any other client: Streamable HTTP transport, `POST` only (the server is
stateless; there is no SSE stream to open), bearer token in the
`Authorization` header.

## OAuth sign-in (claude.ai and other hosted clients)

A hosted client such as claude.ai does not take a pasted token as its main
path: it discovers the authorization server, identifies itself, and sends
the person to sign in. With OAuth sign-in on, `/mcp` supports that with the
workspace's **own** Casdoor as the authorization server — no FairTier service
is involved, and a self-hosted workspace works the same way.

What the client does, and what answers it:

1. `POST /mcp` without a token → `401` with
   `WWW-Authenticate: Bearer resource_metadata="<api>/.well-known/oauth-protected-resource/mcp"`.
   The challenge carries no `scope` hint, so the client asks for the
   metadata's `scopes_supported`: `workspace:read workspace:write`.
2. The protected-resource metadata (RFC 9728) names the resource
   (`<api>/mcp`) and **one** authorization server, `WORKSPACE_CASDOOR_ISSUER`
   (claude.ai uses only the first entry).
3. The client reads `<issuer>/.well-known/oauth-authorization-server`
   (RFC 8414). **This API serves that document** at the same path
   (`mcpserver.AuthorizationServerMetadata`, only while OAuth sign-in is
   on), and the deployment routes the issuer's path here, that one exact
   path; everything else on the identity host stays Casdoor's. It has
   Casdoor's `issuer` (the URL it is fetched from, as RFC 8414 requires)
   and endpoints, `client_id_metadata_document_supported: true`, the
   `none` auth method, PKCE `S256`, `workspace:read workspace:write` as
   scopes and no registration endpoint. Casdoor's own document cannot
   serve: it advertises client ID metadata documents only while anyone may
   register a client, and registration stays off (next step).
   This API answers the same path on its own host too, where clients do
   not look for it (its `issuer` is the identity host's).
4. Seeing metadata documents supported and `none`, claude.ai identifies
   itself by its client ID metadata document URL,
   `https://claude.ai/oauth/mcp-oauth-client-metadata` — with nothing for the
   person to enter. That client ID must be **one the workspace registered**.
   Casdoor's dynamic client registration stays off (the organization's
   `dcrPolicy`, `disabled`): with it on, anyone can create a client whose
   redirect address is their own, and Casdoor's sign-in page completes a
   sign-in by itself for a person who already has a session there
   (`prompt=none`, `silentSignin`, or an upstream identity provider that
   signs its members in automatically). A link then mints a token for that
   person without a click.
   So register an application in the workspace's organization:
   - client ID `https://claude.ai/oauth/mcp-oauth-client-metadata`, **not**
     tagged `cimd`: Casdoor 4.29 then takes the URL as a plain client ID,
     without fetching the document and without registration being on. Any
     other metadata document URL is refused while registration is off;
   - exactly one redirect URI, claude.ai's
     `https://claude.ai/api/mcp/auth_callback`, as the anchored expression
     `^https://claude\.ai/api/mcp/auth_callback$` (Casdoor matches a plain
     URL entry against any subdomain and query string);
   - grant types `authorization_code` and `refresh_token`;
   - **custom scopes** `workspace:read` and `workspace:write` (step 5), and
     **no `scopes` list** (step 5 says why);
   - tag `dcr`. This is load-bearing: Casdoor lets any application ask for
     a token for any `resource` (4.29 cannot restrict it per application),
     and the tag confines what the client's tokens reach on Casdoor itself
     to `/api/userinfo`, `/api/user`, `/api/mcp`, `/api/login/oauth` and
     `/api/server/`; untagged, they administer the organization's users;
   - the sign-in methods and providers of the application people sign in
     with, and the organization's cert.

   Put the client ID in `MCP_OAUTH_ALLOWED_CLIENTS`.
5. The person signs in on the workspace's Casdoor (authorization code,
   PKCE `S256`, `resource=<api>/mcp` per RFC 8707). For a request that
   names `workspace:read` or `workspace:write`, Casdoor shows a **consent
   screen** naming the client and the scopes before it issues a code, on
   every sign-in path: a password, an upstream provider, an existing
   session, `prompt=none` (which then answers `error=consent_required`).
   Casdoor asks once per person and client, and remembers a denied scope.
   Casdoor reads the request's `scope` on spaces only. Another spelling
   (`workspace:read,workspace:write`, `workspace:read+workspace:write`, a
   regular expression) names no custom scope to it, so it issues a code
   **without consent**. That token's `scope` claim carries the spelling
   verbatim, and `/mcp` refuses it, or grants nothing (below). With a
   `scopes` list on the application, Casdoor would instead expand a regular
   expression such as `workspace:.*` into `workspace:read workspace:write`
   after the consent check — a token no check here could tell from a
   consented one. So the application has none.
6. Casdoor issues an access token whose `aud` is `<api>/mcp`, and a refresh
   token; refresh keeps the resource and rotates the refresh token.

What `/mcp` checks on such a token, in order:

- signature (the workspace's JWKS), `exp`, `iss` = `WORKSPACE_CASDOOR_ISSUER`;
- `aud` contains `<api>/mcp` exactly — a token issued for anything else
  (the Console, another application, another resource) is refused;
- `tokenType` is `access-token` — Casdoor's refresh token carries the same
  `aud` and its ID token the same subject, and neither is a bearer;
- `owner` is `WORKSPACE_CASDOOR_ORG` — any application on that Casdoor can
  ask for a token for this resource, including for a person of another
  organization (the `built-in` administrator);
- `azp`, the client the token was issued to, is in
  `MCP_OAUTH_ALLOWED_CLIENTS` — the audience says the token is for `/mcp`,
  not who holds it. Casdoor 4.29 issues a token for `<api>/mcp` with any
  scope to **any** of its applications that asks, the Console's included,
  so without this check the workspace's trust in `/mcp` would be the sum of
  every application's redirect addresses and sign-in settings;
- the subject is a person, not an application (`admin/<app>`);
- Casdoor's introspection endpoint calls it active: not revoked, not
  expired, its person neither disabled nor deleted. An active answer is
  trusted for 30 seconds, so revoking a token or disabling a person takes
  effect within 30 seconds; Casdoor unreachable is a `500`, never a pass.

Scopes come from the token's `scope` claim, split on single spaces as RFC
6749 writes them: `workspace:write` gets the write tools, `workspace:read`
alone the read tools, neither a `403` with `error="insufficient_scope"`
naming both. A claim another reader could split differently — a comma, a
`+`, a tab or newline, two spaces, a leading or trailing one, a character
outside RFC 6749's scope-token set — makes the token invalid (`401`):
Casdoor asked for consent on its own reading (step 5), so this server must
not find scopes in it that Casdoor did not. Commits made through such a token
end with `FairTier-Via: mcp, OAuth client <client ID>` (§ Audit).

Tried against Casdoor 4.29.0 (2026-12-12) with a workspace Casdoor federated
to an upstream one that signs its members in automatically, the
application as above, this API's real `/mcp` wiring behind a front that
routes the RFC 8414 path here and the rest to Casdoor, a client following
claude.ai's documented discovery rules and a browser playing the person:
- discovery: the client found the authorization server through the
  protected-resource metadata and read this document, whose issuer matched
  the URL. It chose the client ID metadata document, so nothing registered
  and nothing was entered.
- consent, then a code at claude.ai's callback with the request's `state`
  and an `iss` equal to the issuer.
- the code, redeemed with PKCE and no secret, gave a one-hour token for
  `<api>/mcp` with `azp` = the client ID, both scopes and a refresh token.
  `/mcp` served its tools to it. Refresh rotated the refresh token, and
  `/mcp` accepted the refreshed access token.
- an attacker's metadata document URL was refused, and so was the
  registered client with an attacker's redirect.
- registration was refused (anonymous, per organization, `built-in`). Any
  redirect but claude.ai's callback was refused (another host, a
  subdomain, a query, a longer path, `http`).
- no code before consent: through an upstream provider (with and without
  `prompt=none`), with a workspace session (`prompt=none`, `silentSignin`),
  or by calling Casdoor's sign-in API with the session (`{"required": true}`).
- `workspace:read,workspace:write` and `workspace:read+workspace:write` got
  codes without consent, as described; `/mcp` refused both tokens (`401`).
  `workspace:.*` got a token `/mcp` gave no tools (`403`). With a `scopes`
  list on the application, `workspace:.*` and `workspace:(read|write)`
  became clean, unconsented write tokens.
- a person who had denied write got read only for a proper request, and a
  refused token for a comma-joined one.
- a token for `<api>/mcp` issued through the Console's application was
  refused for its `azp`. A workspace access token (`ftw_…`) worked as
  before.

Earlier, also against 4.29.0: refresh and ID tokens, a `client_credentials`
token for the resource, another organization's person, a revoked token, a
disabled person. That is the only Casdoor version it was tried with.

## How it works

- **Transport.** Stateless Streamable HTTP via the official Go SDK
  (`github.com/modelcontextprotocol/go-sdk`). JSON responses; no sessions.
- **Authentication.** `/mcp` is an OAuth 2.1 resource server in the MCP sense: a
  request without a valid bearer gets `401` with
  `WWW-Authenticate: Bearer resource_metadata="…/.well-known/oauth-protected-resource/mcp"`,
  and that RFC 9728 document names the workspace's Casdoor as the authorization
  server when OAuth sign-in is on. A token that was sent but rejected also gets
  `error="invalid_token"` in that header. It accepts access tokens (`ftw_…`)
  and OAuth access tokens issued for `<api>/mcp` (see
  [OAuth sign-in](#oauth-sign-in-claudeai-and-other-hosted-clients)), nothing
  else. The endpoint never issues tokens itself.
- **Tool schemas: inputs closed, outputs open.** An input schema allows no
  property it does not list, so a call with a misspelt or invented argument is
  refused rather than half-applied. An output schema lists what a result has
  but allows more (no `additionalProperties: false` anywhere in it). A client
  fetches `tools/list` once, when its session begins, and checks every
  structured result against that copy, while results grow by adding fields in
  a later release (`deletion_pending`, `unresolved_connection`, ...). With
  closed outputs, every session older than the release failed each call of
  the changed tool with "Structured content does not match the tool's output
  schema" until it reconnected. So a result may only gain fields: removing a
  required one (every field without `omitempty`) or changing a field's type
  is a breaking change for such sessions.
  `TestMCP_OutputSchemasStayOpen` walks every tool's output schema and fails
  on a closed object.
- **Origin.** A request that carries an `Origin` header must come from
  `CORS_ALLOWED_ORIGINS`, or it is refused with `403` before authentication.
  Native clients send no `Origin` and are unaffected.
- **Scopes.** Each request is served by an MCP server built for its token's
  scopes; write tools check the scope again before doing anything.
- **Audit.** Every tool call is in the workspace's audit trail (README
  § "The audit trail"). The tools call the API's handlers directly, past its
  interceptor, so the MCP layer records them itself, once each:
  - A **write tool** is a `change` event (`mcp.<tool>`, e.g.
    `mcp.update_workflow`), written before the tool runs. When it cannot be
    written the tool is refused ("the workspace's audit log is unavailable,
    so this change was not made"), and nothing reaches the backend. The event
    names the person, the credential (an access token by its id, prefix and
    name; an OAuth client by its id; never a secret) and the client `mcp`;
    the resource by its id, resolved to its slug; the input fields that were
    set, never their values; the version expected and the version after.
  - Every **commit** a tool makes, like every commit the workspace makes,
    ends with a trailer naming that event and the credential:
    ```
    FairTier-Event: 0193f1c2-…
    FairTier-Via: mcp, access token ftw_1a2b3c4d… (laptop)
    ```
    The message the agent wrote comes first, whatever it holds: git reads
    trailers from the last paragraph only. A line of it that would pass for
    a trailer (`FairTier-Event:`, `FairTier-Via:`) is indented by two
    spaces, and so is **every line starting with `---`**, a Markdown rule or
    a YAML document marker included: git's trailer parser takes such a line
    for the start of a patch and would read the lines before it as the
    trailers. The commit message keeps the text, two spaces in. Commits made before the audit
    trail end with one line, `Via FairTier MCP, access token …`; whatever
    reads a history reads both, and treats the old line as unverified.
  - A **read tool** is an `access` event, written after the call, best
    effort: that the call was made (tool, credential, outcome), never what it
    returned, nor its SQL. `access` events are MCP calls by an agent's
    credential only; they are not a record of who read which data, and the
    Console's and the API's reads are not recorded at all.
  - **`list_changes`** answers "who changed what, when" from the trail:
    `change` and `system` events, newest first, at most 50, filtered by
    resource kind and name and a time (`since`: RFC 3339 or `24h`, `7d`). It
    never lists `access` events, so one agent never sees what another read.

  A token's `last_used_at` is updated at most about once a minute.
- **Rate limits.** See [Rate limits](#rate-limits).

## Rate limits

Every call an agent's or a machine's credential makes spends a budget: each
MCP tool call, and each ConnectRPC call with a `workspace:manage` or
`workspace:inspect` token. A
person signed in to the Console is never limited. The budgets are token
buckets, one per credential and **class**:

| Class | What spends it | Per minute | Burst |
| --- | --- | --- | --- |
| `read` | every read tool but the three below; the API's other `Get*`, `List*`, `Stream*` | 300 | 60 |
| `query` | SQL on the query engine: `run_query`, `list_tables`, `describe_table`; `QueryService/ExecuteQuery`, `ListTables`, `DescribeTable` | 30 | 10 |
| `trigger` | `trigger_pipeline`, `trigger_transformation`, `trigger_workflow`; the API's triggers, `TestSourceConnection`, `TriggerSnapshot`, `SyncPushMirror`, `LoadDemoProject` | 6 | 5 |
| `write` | every other write tool (`write_repo_file`, `create_*`, `update_*`); every other API call | 30 | 10 |

The **credential** is an access token (by its id), or an OAuth grant: one
client acting for one person, so the tokens a client refreshes share a
bucket. Besides its own, each call spends from its **person's** bucket of the
class, shared by all their tokens and grants, on `/mcp` and the API alike,
twice the size by default (`ACCESS_TOKEN_RATE_OWNER_FACTOR`): minting more
tokens does not multiply what one person may spend. A workspace-owned token
has no person: it is its own, so each such token has the person-sized budget
on its own, and an administrator who mints several gets that many. A call
takes from both buckets or, refused, from neither, and a refusal says to wait
for the slower of the two. A stream (`StreamNotifications`) spends one `read`
when it opens, however long it stays open; the limits bound how fast streams
are opened, not how many are open.

The defaults are sized for the smallest machine (4 GB), where agent SQL has a
quarter of DuckFlight's memory and a trigger starts a pod: generous for an
agent working at its model's pace, short of crowding out the Console. Which
RPC spends which class is `server.accessTokenRPCs`; which tool, `toolRateClass`
in `mcpserver/tools.go`.

**What a refused call gets.** On the API, `RESOURCE_EXHAUSTED` (HTTP 429) with
a `Retry-After` header in seconds. On `/mcp`, a tool error the model reads:
`rate limited: too many query calls by this credential; retry in 7s` (or "by
this person's credentials together"). Not an HTTP 429: most MCP clients treat
an HTTP error on `tools/call` as a broken connection, and the agent would never
learn to wait. The refusal comes once the credential is verified (a database read and
the owner's membership check, cached 30s) and before anything else: the
backend does not run, and a refused call is **not** in the audit trail, so a
flood cannot fill it. It is counted instead: the metric `workspace.access_token.rate_limited`
(attributes `workspace.rate.class`, `workspace.rate.scope` = `credential` or
`owner`, `workspace.rate.surface` = `mcp` or `api`) and a warning, "access
token rate limited", at most once a minute per bucket, naming the class, the
scope and the credential by its id (`token:<id>`, `oauth:<client>|<person>`),
never a secret.

**In memory, one process.** The buckets live in the API process. A machine
runs one replica (workspace-gitops `charts/workspace-api`), so they are the
workspace's limits. A restart refills them. With N replicas each keeps its
own buckets, and a caller may spend up to N times the budget; a limit shared
across replicas would need a shared store, which nothing here uses.

| Variable | Purpose |
| --- | --- |
| `ACCESS_TOKEN_RATE_LIMITS` | `off` turns every limit off (logged as a warning). Anything else, or unset: limited. |
| `ACCESS_TOKEN_RATE_<CLASS>_PER_MINUTE` | A credential's average calls a minute for `READ`, `QUERY`, `TRIGGER` or `WRITE`. `0` leaves the class unlimited. |
| `ACCESS_TOKEN_RATE_<CLASS>_BURST` | Calls at once after a quiet spell. |
| `ACCESS_TOKEN_RATE_OWNER_FACTOR` | A person's cap over all their credentials, as a multiple of one credential's rate and burst. Default `2`; below `1` means `1`. |

A value that does not parse, is negative, not finite or above a million is
warned about at start and the default kept; the limits in force are logged at start ("access token rate
limits").

## Threat model

Read this as "what an attacker gets with a token, and what an agent can be
talked into doing".

**A token is the person, within its scopes.** There are no roles in a workspace
today: anyone who can sign in is a full member, and their token can do anything
the tools offer. A read token reads everything the person can read, including
all table data. Keep tokens out of repositories, prefer read tokens, prefer
short expiries, and revoke what you do not use.

**A token lives and dies with its owner's membership.** Disabling or deleting
a person in the workspace's Casdoor ends every access token (`ftw_…`) they
created within 30 seconds ([Who may use a token](#who-may-use-a-token)). OAuth
tokens are confirmed with Casdoor too, so revoking one, or disabling or
deleting its person, ends it within 30 seconds. Casdoor also expires a
person's tokens when it disables them, so re-enabling does not revive them.

**OAuth sign-in: one client, the workspace's choice.** `/mcp` accepts
tokens issued to the clients in `MCP_OAUTH_ALLOWED_CLIENTS` only, and those
are registered by the workspace with a fixed redirect; nobody can add a
client while registration is off. The consent screen guards the first
code for each person that would carry a workspace scope; a code without
consent can only carry a scope spelling `/mcp` refuses. What remains:

- **After consent, a sign-in needs no click.** Casdoor asks once. A link to
  the authorization URL (with `prompt=none`, or through an upstream provider
  that signs people in automatically) then issues a code silently, and that
  code goes to claude.ai's callback only. Whether claude.ai would connect
  **someone else's** connector with it, if that person started the flow in
  their own claude.ai and sent the link, depends on claude.ai tying the
  flow's `state` to the browser that started it. claude.ai does not
  document it, and it has not been tried. Casdoor 4.29 has no setting that
  asks every time (it does not honour `prompt=consent`, and an upstream
  provider that signs people in automatically ignores `prompt=login`);
  that would take a Casdoor change: consent per authorization for a
  client, or `prompt=consent` honoured.
- **An allow-listed client is trusted by its redirect.** Anyone who
  receives codes at claude.ai's callback is claude.ai.

**OAuth tokens last as long as the client's application says**: for
claude.ai as registered on a FairTier workspace, an hour, with a 14-day
refresh token. Introspection makes revocation prompt regardless.

**Prompt injection through data.** Everything a tool returns — table contents,
file contents, run errors, notification text — can contain text written by
someone else (an API you ingest, a spreadsheet, a commit). A model may follow
instructions it finds there. The server tells the agent to treat tool output as
data, but that is a request, not a control. The real mitigations are on the
client side: keep write tools behind confirmation (most MCP clients ask before
calling a tool, and the write tools are annotated as destructive),
and use a read-only token for exploratory work. On the server side, one
control holds whatever the agent is talked into: it
[starts no data flow](#no-new-data-flow-from-an-agent), so a pipeline or
workflow it creates, or one a person disabled, runs only once a person has
enabled it.

**Read-only SQL: two layers.** <a id="read-only-sql"></a><a id="the-sql-guard"></a>
`run_query`, `list_tables` and `describe_table` reach the query engine
(DuckFlight). What keeps that SQL read-only depends on the DuckFlight deployed,
and `workspace_status` (`agent_sql`) and the startup log say which applies.

*Layer 1, always: the lexical guard in this server.* Before anything reaches
the engine, `run_query` checks the statement lexically: one statement,
starting with `SELECT`/`WITH`/`FROM`/`VALUES`/`TABLE`/`DESCRIBE`/`SHOW`/`SUMMARIZE`/`EXPLAIN`;
no write or state keyword anywhere (`INSERT`, `COPY`, `ATTACH`, `SET`, `LOAD`, …
— which also catches `WITH … INSERT` and `EXPLAIN ANALYZE DELETE`); no file, URL
or secret readers (`read_*`, `*_scan`, `glob`, `query`, `getenv`,
`current_setting`, `duckdb_secrets`, …); no file path in a table position
(`FROM 'x.csv'`, `FROM dir."f.csv"`, `FROM ('x.csv' CROSS JOIN t)`). A plain
qualified name that ends in a file type is left to the engine on purpose:
`FROM data.csv` is schema `data`, table `csv`, and DuckDB reads the file
`data.csv` only when no such table binds, while dlt names tables after
resources, so `raw.json` is as likely a real table. Only the catalog the
statement runs in can tell them apart, and this server has no view of the
names it binds with (catalogs, search path), so DuckFlight's read-only parser
check decides: since DuckFlight 0.6.6 it looks such a name up on the
read-only instance and refuses it only when it names no table or view
(0.112.0 refused them all here, which cost real tables; 0.113.0 took that
back). It is conservative — a column named like a keyword must be
double-quoted, and outside strings, quoted names and comments it accepts no
non-ASCII character but letters and digits (DuckDB reads Unicode white space
as a separator, so `INSERT` + no-break space + `INTO` is an insert) — but it
works on tokens, not on DuckDB's grammar, and something it does not know about
can get through. It stays first in every mode.

*Layer 2, when DuckFlight has read-only sessions: the engine.* Agent SQL then
runs on DuckFlight's separate read-only DuckDB instance: the lake attached
`READ_ONLY`, `enable_external_access = false`, `allowed_directories` limited
to the warehouse, `lock_configuration = true`, and every statement checked
by DuckDB's own parser against a SELECT-only allowlist. A statement that slips
past the lexical guard cannot write a table, read a local file or the
process environment, reach the network, load an extension or change a
setting there; the engine refuses it (`permission_denied`, with DuckFlight's
reason, returned to the agent as the tool error). Measured on DuckFlight 0.6.4 (DuckDB 2.0.1) with a file
`data.csv` in the server's working directory: `SELECT * FROM data.csv` and
`SELECT * FROM dir."f.csv"` are refused as file reads by both DuckFlight
instances (`Cannot access file … disabled by configuration`), as they were before
either guard refused these names: neither the agents' nor the Console's
statements reached such a file on an engine that is locked down (the main instance
since DuckFlight 0.6.0; `UNRESTRICTED_ENGINE` turns that off). The one local
directory DuckDB still admits is its own spill directory (DuckFlight's
README, "Known gaps"). In `guard_only` mode a name like `data.csv` therefore
reaches the engine unchecked; the locked main instance refuses the file
there too, and only a DuckFlight with `UNRESTRICTED_ENGINE`, with
`MCP_REQUIRE_READONLY_ENGINE=false` on this side, would read it. The same
guard classifies Console statements for the audit trail (a statement it
passes is not recorded), so a Console `SELECT * FROM data.csv` is not
recorded either: the locked main instance refuses the file, and on an
`UNRESTRICTED_ENGINE` the Console reads files by design. What a read-only session can
still do is read every table — the same as the person's Console — and
consume resources up to DuckFlight's limits; see DuckFlight's README,
"Read-only sessions" and "Security".

The three modes, per statement:

| `agent_sql` | When | What runs |
| --- | --- | --- |
| `engine` (`engine_read_only_credential`) | `WORKSPACE_DUCKFLIGHT_READONLY_AUTH_TOKEN` is set and DuckFlight lists it in `AUTH_READONLY_TOKENS`. | The read-only token (plus the header). Recommended: the credential itself is read-only, so a bug in this server cannot ask for more. |
| `engine` (`engine_read_only_header`) | No read-only token; DuckFlight has read-only sessions enabled (`AUTH_READONLY_TOKENS`, `AUTH_READONLY_USERS` or `READ_ONLY_SESSIONS=true`). | The read-write token with `x-duckflight-read-only: true`, with which a read-write caller restricts itself. |
| `guard_only` | DuckFlight cannot give a read-only session, and `MCP_REQUIRE_READONLY_ENGINE=false`. | The read-write token, no header, the lexical guard as the only layer. |
| `refused` | Same, with `MCP_REQUIRE_READONLY_ENGINE` unset or anything but `false` (the default). | Nothing: the tools answer `failed_precondition` naming the setting. |

*How "DuckFlight can give a read-only session" is decided.* The header alone
proves nothing: a DuckFlight without read-only sessions ignores request
metadata it does not know and would run a header-marked statement
**read-write**, silently. So every agent statement is preceded, on the same
connection, by a Flight SQL `GetSqlInfo` for `SqlInfoFlightSqlServerReadOnly`
made with the read-only credential/header, and the statement is sent only if
that answers `true`:

| DuckFlight | `GetSqlInfo` ServerReadOnly for the read-only caller | The statement | Result |
| --- | --- | --- | --- |
| With read-only sessions, instance enabled | `true` | runs on the read-only instance | `engine` |
| With read-only sessions, instance not enabled | `true` (it describes the session asked for) | refused, `FailedPrecondition` — never run read-write | no read-only session |
| Without read-only sessions (older) | `false` (header ignored) | not sent | no read-only session |
| Any, read-only token unknown to it | `Unauthenticated` | not sent | no read-only session |

"No read-only session" then means the fallback or the refusal above. The
fallback runs the statement once more, the old way; it is logged as a warning
**once** per downgrade ("…falls back to read-write behind the lexical guard
only…") and remembered for five minutes, so the engine is not asked on every
statement; after that the next statement tries the read-only session again,
and a recovery is logged too. An engine that is merely unreachable is not a
downgrade. At startup (with `MCP_ENABLED=true`) the same check runs once in
the background — `GetSqlInfo` plus a constant `SELECT 1` as the read-only
caller — and logs either "MCP agent SQL is engine-enforced read-only" or
"MCP agent SQL is NOT engine-enforced read-only" with the reason.

**Recommended production setting:** DuckFlight with read-only sessions and a
dedicated read-only token (`WORKSPACE_DUCKFLIGHT_READONLY_AUTH_TOKEN`), and
`MCP_REQUIRE_READONLY_ENGINE` left at its strict default, so a DuckFlight
rollback or a configuration slip turns agent SQL off instead of quietly
widening it. Since 0.44.1 that is the default; `false` is the opt-out for a
DuckFlight that predates read-only sessions.

`go test -tags duckflight_e2e -run E2E -v ./duckflight/` checks all of this
against real DuckFlight binaries (endpoints and tokens from the env variables
named in `duckflight/readonly_e2e_test.go`): engine refusals of writes, file
reads, `SET` and `ATTACH` in both engine modes, and detection of a DuckFlight
without the read-only instance and of one from before read-only sessions —
including that the latter really does run a header-marked write read-write
when the check is skipped.

The Console's SQL editor is **not** affected: `QueryService.ExecuteQuery`
keeps the read-write path (see the follow-ups).

**Statement time limit.** <a id="statement-time-limit"></a> Each agent
statement (`run_query`, `list_tables`, `describe_table`) may run for
`MCP_QUERY_TIMEOUT`, 30 s by default, where a person's statement in the
Console gets 65 s (DuckFlight's own `QUERY_TIMEOUT`, 60 s on a workspace
machine, usually ends it first). An agent writes SQL in a loop and does not
notice a slow scan the way a person watching the editor does, and its query
shares one engine with the people of the workspace; a shorter limit hands
the engine back sooner. The limit is the deadline of the Flight SQL call
itself, so gRPC carries it to DuckFlight (`grpc-timeout`), whose statement
context ends on it and interrupts DuckDB: the engine's work stops, not only
this server's wait (`TestE2E_NoSessionIsLeftOpen` in
`duckflight/session_e2e_test.go` checks that a timed-out statement gives its
connection back). The agent gets `deadline_exceeded`, "the query ran longer
than the 30s this query service allows a statement…", and
`workspace_status` reports the limit as `agent_sql.statement_timeout_seconds`.
DuckFlight's own `QUERY_TIMEOUT` still applies on top, so a value above it buys nothing (and `statement_timeout_seconds` then overstates the limit): keep `MCP_QUERY_TIMEOUT` below it. A value above 65 s is lowered to it, and one that is not a positive duration
is logged as a warning and replaced by the default. `workspace:manage` tokens
calling `QueryService.ExecuteQuery` over ConnectRPC use the Console's
instance and its limit, not this one.

**What is held back.** Credentials never leave the server: pipeline credentials
are not returned by any tool, pipeline source configuration is shown with
secret-named keys and URL credentials redacted, run errors are stripped of URL
credentials, and repository paths that look like secrets (`.env*`, `*.pem`,
`*.key`, `*.age`, `profiles.yml`, `secrets.*`, `credentials*`, dot directories
such as `.dlt/`) are neither listed, read nor written. Output is capped (1000
rows / 256 KB per query, 256 KB per file read, 1 MB per file write, 2000
characters per error message).

## Follow-ups

- **Casdoor's own metadata, upstream.** This API serves the authorization
  server's metadata only because Casdoor 4.29 ties advertising client ID
  metadata documents to open registration. A Casdoor setting that accepts
  listed metadata documents with registration closed would let Casdoor
  serve it again.
- **A read-only toggle for the Console's SQL editor.** *(Proposed; not
  implemented.)* `QueryService.ExecuteQuery` still runs read-write, because
  the editor is also where people run DDL today. The same mechanism would give
  it a per-request choice: a `read_only` field on `ExecuteQueryRequest`
  (default `false` at first) that routes the statement through the
  `ReadOnlySessions` path the MCP tools use — header or read-only token,
  verified by `GetSqlInfo`, refused rather than downgraded when the engine
  cannot honour it, since a person who asked for read-only should not get
  read-write. The editor would default to read-only and need an explicit
  switch for writes; later the default could flip on the server side.
  Needs a proto change, so a tagged release before the Console can use it.
- **Proxying Rill's own MCP server**, so dashboard metrics are queryable through
  the same endpoint and token.
- **Pipelines pending credentials.** Let `create_pipeline` save a pipeline
  whose secrets are not entered yet, in a state that every run path (schedule,
  `trigger_pipeline`, "Run now", a workflow step, the worker's poll) refuses
  and the Console shows with the names to enter. Needs the state in the API
  and the mirror, and Console work; until then such a create is refused.
- **Google connections for agent-made pipelines.** A `google_sheets` or
  Drive source references a workspace Connection, which is not a secret; the
  tools could accept that reference. Today they take no credentials of any
  kind.
- **Roles.** Once workspaces have them, scopes should map onto them rather than
  onto "full member".
