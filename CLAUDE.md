# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Overview

`workspace-api` is FairTier's workspace plane: the product services that run
against a single data workspace (pipelines, transformations, workflows,
queries, warehouses, snapshots, notifications, repository editing).
Feature notes live in `docs/` (e.g. `docs/workflows.md` for the workflow
model, the workflow file format and the worker contract;
`docs/transformation-schemas.md` for what dbt may write in the catalog;
`docs/dashboards.md` for how a save to the `rill` repo is checked against Rill;
`docs/transformation-drafts.md` for why every drafted dbt model must be safe
to run twice, and the check that builds the recorded drafts;
`docs/pipeline-sources.md` for the rest_api source format, its `$secret`
references and the origin binding of its credentials — its JSON Schema is
generated in dlt-worker and vendored, never edited here). The three file
kinds' own JSON Schemas are generated here from the validators
(`workspace/definition_schema.go`), committed in `schemas/` (`make schemas`)
and checked against a corpus (`workspace/testdata/definitions`): a rule added
to a validator goes into the schema builder too, or into
`definitionSchemaGaps` when a schema cannot state it; README § "Definition
file schemas". Pipelines,
transformations and workflows are all mirrored to the box's git repos and
adopted back (`workspace/*mirror*.go`); workflow files name steps by the
targets' file slugs, never ids — keep the mirror and the API on the one
validator (`ValidateWorkflowDefinition`). Transformation and workflow files
carry no `id:` either (release B): the path is the identity, so a moved file
is a create plus a delete; since step 8 (0.65.0) the readers refuse `id:`
and `name:` lines, ids where a name belongs and unknown keys. A pipeline's file slug is its
immutable `Name` (`slug` on the wire; the proto's `name` field stays the
display name for old clients); `DisplayName` is the label a rename changes —
see README § "Pipeline names and the name dlt gets". The mirror writes no
`id:` into a pipeline file (release B); its connection is a top-level
`connection: <name>` rendered from `pipelines.connection_id` (migration
000021), the source of truth since 0.66.0: the store reads it into the
credentials' `oauth.connection_id` on every read
(`CredentialsWithConnection`), so the poll, the render and the saves see
the column; since 0.67 a write stores no copy (`StoredCredentials`), so a
rollback goes through 0.66.x, whose start writes it back; the startup sync
only fills an empty column), and a file's
line is applied back through one function,
`applyFileConnection` (`workspace/pipelineconnection.go`; README § "The
connection a pipeline uses"). Connections and warehouses have the same
`Name`/`DisplayName` split (migration 000022): the line names the
connection's immutable name, the only form `connectionIndex.resolve`
takes. What the adopt passes
must not lose across a restart is in the database, never in a mirror's
memory: a held display name on the render row (`PendingDisplayName`), a
pipeline whose credential file an attach has not reached
(`credentials_render_pending`, `PipelineMirror.RenderPending`). A pipeline delete
archives the row (`ArchivedAt`); every `PipelineRepository` read but
`GetPipelineIncludingArchived` and `ListArchivedPipelinesByCustomer` sees live
rows only, so a new reader is archive-safe by default — see README § "Deleting
a pipeline archives it". Every write to a definition (the API's saves of all
three kinds, the adopt passes, the converge, which adopts first) runs under
one process-wide lock, `TransformationSchemas.HoldSaves(ctx)`; it is not
reentrant except through the context it returns, so pass that context down,
and strip it (`WithoutSavesHold`) before handing work to a goroutine. A
delete of a pipeline or transformation something still names is refused
(`ErrInUse`, with a `pipeline.v1.InUse` detail), never cascaded; the
dependants are read by one query per kind, shared by the delete and the
read-only `List*Dependants` RPCs — never a second copy of the rules. Every pipeline, transformation, workflow,
connection and warehouse has a `Version` that a trigger moves on any change
to its row (migration 000024, `workspace/resource_version.go`): never write
the `version` column (writing it at all asks for a new one), add a new
bookkeeping column to the trigger's ignored list if it is not the resource's
state, and give a new update or delete an `expected_version` checked in its
own SQL (`Precondition`), not only in the service — README § "Resource
versions". A resource state kept outside Postgres gets its version from a
record of its own here (`push_mirrors`, the warehouse label) or, with no row
at all, from its state (a catalog service account). Updates replace the
whole state (no field masks): an unset secret keeps, a flag clears, a field
added later has presence; a read never returns a secret, only a keyed
fingerprint (`workspace.SecretFingerprints`, never an unkeyed hash) — README
§ "Complete operations". A save answers with the resource read back the way
a Get reads it (`savedPipeline` and its siblings), never with the request,
and stores what it is sent unless the field's proto comment and schema say
otherwise (display names are kept as written, and refused, never trimmed,
when they start or end with whitespace: one rule, `displayNameProblem`,
on every write path of all five kinds and as the files' schema pattern).
Transformations and workflows have the same
`Name`/`DisplayName` split (README § "Transformation and workflow names",
`workspace/resource_name.go`). It is designed to be
self-hostable — see [README.md](./README.md) for the layout and configuration.

Who is a workspace administrator is one lookup, `workspace.LookupRole`
(`workspace/member_role.go`), against one directory instance (and cache):
every administrator-only check, the audit trail's administrator view and the
notifications meant for administrators (`workspace.AudienceAdmins`, never
shown to an access token or an MCP call; README § "Notifications: who sees
which") go through it,
and `member.v1.MemberService/WhoAmI` (always served, sign-ins only) returns
its answer so the Console offers an action exactly to those allowed it —
never add an administrator check that asks the directory another way
(README § "Workspace administrators: who sees an administrator action").

An optional MCP endpoint (`mcpserver/`, `MCP_ENABLED`) exposes the same
user-facing handlers as tools to a person's own agent; see
[docs/mcp.md](./docs/mcp.md). The access-token service is its own switch
(`ACCESS_TOKENS_ENABLED`, `cmd/workspace_api/accesstokens.go`, advertised as
`capabilities.access_tokens`), which MCP turns on too because `/mcp`
authenticates with tokens: never make tokens depend on MCP again (a
self-hoster's Terraform provider needs them without it). Workspace access tokens (`ftw_…`) carry
`workspace:read`/`workspace:write`, accepted by `/mcp` only, or
`workspace:manage` alone or `workspace:inspect` alone, accepted by the
ConnectRPC services only (`server.NewWorkspaceAuthInterceptor`). What a manage token may call is an
**allowlist of single procedures** (`server.accessTokenRPCs`); an inspect
token gets only what an IaC plan reads: Get/List of pipelines,
transformations, workflows, connections and warehouses, plus
`ListTables`/`DescribeTable` (package `inspectscope`, its own allowlist and
a leaf importing only the standard library, which depguard keeps so, because
clients such as the Terraform provider's fake server import it; every read on the manage list must be on it or on
`accessTokenInspectRefused`, which `TestAccessTokenInspectRPCs_EveryReadDecided`
enforces). `DescribeTable` describes only a table the catalog lists, by its
full name, never a replacement-scanned file path. The allowlist must never hold
`AccessTokenService`, `LakekeeperUserService`, `MemberService` (or anything
else that reads or manages users, roles or credentials), `SetPushMirror`, `SetOAuthClient`, `AlertWebhookService`,
`PurgePipeline`, the assist services or the worker RPCs — otherwise a leaked token mints its own successors or hands the
workspace elsewhere. The handlers behind those refuse a token themselves too
(`refuseAccessToken`), and `TestAccessTokenRPCs_EveryRPCClassified` fails on a
new RPC until it is put on one side. Each allowlisted RPC names the rate
class it spends (`workspace.RateClass`: read, query, trigger, write), and each
MCP tool spends its class too (`toolRateClass`: a trigger or SQL is never
`read`); every credential and its person have in-memory token buckets
(`workspace.TokenRateLimiter`, one instance shared by `/mcp` and the API,
docs/mcp.md § "Rate limits"), checked before the audit event, and never applied
to a Console sign-in. A token row is never
enough on its own: every use also asks the workspace's own Casdoor that the
owner is still an active member (`workspace.MemberDirectory`,
`casdoor.MemberDirectory`, cached 30s), and a failure to ask refuses the call
without revoking anything — except a token the workspace owns
(`TokenOwnedByWorkspace`), which has no owner, acts as its own principal
(`ftw-token:<id>`, which no sign-in may claim) and ends only by expiry or an
administrator. Conversely `/mcp`
accepts no Console sign-in token: besides `ftw_` tokens it takes only OAuth
access tokens whose `aud` is the `/mcp` URL and whose `azp` is an allow-listed
client (`MCP_OAUTH_ALLOWED_CLIENTS`), whose `scope` claim splits cleanly on
single spaces (`core.splitScope`: Casdoor's consent reads it that way, so a
looser parser would find scopes nobody consented to), and confirms each with Casdoor
(`core.ResourceTokenAuth` + `casdoor.Introspector`). The MCP toolset has
deliberately **no delete tools**; an MCP backend interface lists exactly the
RPCs a tool may reach, so keep `Delete*` out of them. The `pipelines` repo
is open to the repo tools only through `BoxRepoService.PipelineFiles`
(`workspace/boxrepo_pipelines.go`): reads skip its `*.age` credential files,
and a write is a definition file checked by the adopt pass's own checks
before it is committed — never open it to credential files or deletes.
Every MCP call carries `workspace.ContextWithAgentCall` (set in
`mcpserver.callContext`), and the pipeline, workflow, transformation and repo
services hold it to "an agent starts no data flow" (`workspace/agentcall.go`):
created disabled, never enabled or run while disabled by an agent, and a
transformation's `repo_url`/`repo_ref` never changed by one. Its definition
file writes are judged against the row *and* the file they replace, under the
saves hold (`workspace/agent_definition_write.go`), and so are its triggers
(`workspace/agent_run_files.go`: an agent's saves that leave one enabled
and a workflow's steps too): enabled only when both say so.
Code an engine runs (the dbt project, every `rill` file) reaches the default
branch only through a person: an agent writes it as a proposal, a branch
`proposal/<name>` and a Gitea pull request (`workspace/proposal.go`); never
let an agent's write of such a file reach the default branch. A new route
that can create, enable or run a pipeline, workflow or transformation, or
write code, must check `IsAgentCall` too. MCP's SQL tools use
their own `server.QueryServer` with `ReadOnly` set (DuckFlight read-only
sessions, verified by `GetSqlInfo` because an older DuckFlight silently
ignores the read-only header); the Console's `QueryServer` stays read-write
— do not share one instance between them; the MCP one also carries the agents' shorter statement limit (`StatementTimeout`, `MCP_QUERY_TIMEOUT`, default 30s, reported as `agent_sql.statement_timeout_seconds`). The lexical guard
(`mcpserver/sqlguard.go`) stays the first layer in every mode.

The machine status (`workspace/machine_status.go`, `MachineService`, MCP
`machine_status`) only reads: the bucket's backup files by their full names,
two CronJobs by name and the Argo CD Applications (`kube/`, the pod's service
account, no client-go), `/proc` + statfs (`hoststat/`), and the maintenance
job's run reports (`maintenance_runs`, written only by
`MaintenanceReportService` on the internal port, `workspace/maintenance_runs.go`;
the job's own Casdoor application may call that one procedure and nothing else
there, and the worker's may not call it — `internalApps` in
`cmd/workspace_api`, `core.RequireInternalApps` — so never widen its list: a
worker RPC hands out every pipeline credential). A refused read is
an `unknown` reason, never an error of the call. Never add an action to it
(run a backup or maintenance, restart, logs, exec): none of those can be
granted by name in RBAC, so each would hand the API the whole namespace
(docs/mcp.md § "Machine status: read, never act").

Failed runs of all three kinds go out through one port,
`workspace.FailureAlerter`, fanned out in `cmd/workspace_api` to the
workspace's own failure webhook (`AlertWebhookService`, adapter `webhook/`)
and, on a hosted workspace, the FairTier API's relay (`relay/`, pipelines
only): never make one depend on the other, and keep the webhook's two SSRF
checks (the save's `ValidateAlertWebhookURL`, the adapter's per-connection
dial check) and its bounds (one retry, about 10s). Alerts leave through
`workspace.AlertQueue`, never inline in a worker's request, and a run's
failure (all three kinds) or success (pipelines, transformations) is
announced once per run by the path that claims it in the database
(`Claim*RunFailure`/`Claim*RunSuccess`, `failure_announced_at`,
`success_announced_at`), never by a previous status or an in-memory cache;
a sweep announces what it committed under `context.WithoutCancel`. The
shutdown's steps (`shutdownBudget` in `cmd/workspace_api`) must fit the
chart's `terminationGracePeriodSeconds` (`podTerminationGrace`) — README §
"Failure alerts: in the app, by email, to a webhook".

Every statement gets its own DuckFlight session, closed when it is done —
also after an error, a cancelled request or a timeout (`duckflight/client.go`).
Do not pool or reuse sessions: one keeps the settings, temporary tables and
open transactions its SQL left behind, and the next caller may be someone else.

`r2sts/` signs temporary R2 keys for the catalog
([docs/r2-temporary-keys.md](./docs/r2-temporary-keys.md)). Its program,
`cmd/r2_sts`, runs as a sidecar of the catalog. It must listen on localhost only,
must refuse every policy it does not know completely (a Lakekeeper upgrade is
tested against it first: that page, "Upgrading Lakekeeper"), and must
never log a key, a token, a signed claim or a request body.

## Hard rules

- **Never depend on the hosted control plane.** Billing, identity provisioning
  and machine provisioning live in a separate service that depends on *this*
  one, never the reverse; `depguard` fails the build otherwise. Whatever the
  workspace plane needs from outside arrives through a port declared in
  `workspace/` or a shared type in `core/`.
- **`workspace/` consumes adapters only through its own ports** (also
  depguard-enforced). New infrastructure means a new port in `workspace/` plus
  an adapter package, wired together in `cmd/workspace_api`.
- **This is a public repository.** No secrets, no credentials, no internal
  hostnames, no customer names — in code, comments, tests, or docs.
- **Every change is in the audit trail** (README § "The audit trail"). A new
  RPC or plain-HTTP route needs its line in `server/audit.go` (`auditRPCs`,
  `auditHTTPRoutes`); a new secret field needs `[debug_redact = true]`; git is
  written through the clients `boxMirrorClientFor` and
  `BoxRepoService.clientFor` return, never a raw `RepoFileClient`, so every
  commit carries its event; work that outlives a request keeps its event with
  `DetachedAuditContext`. Nothing of a request is recorded but a field the
  extractor names. `audit_events`, `git_pushes` and `git_push_events` (who
  pushed: a row per commit and range, a row per push) migrations are
  forward-only: a down migration never drops or narrows them, and all three
  are append-only by trigger, deleted only by the retention sweep
  (`fairtier.audit_prune`, through `pruneBatch`). The push webhook route checks the signature of
  the repository its path names before it parses anything.

## Build & run

```bash
make build   # go build ./...
make test    # go test ./...
make lint    # golangci-lint run

# Run against a local Postgres:
PG_DSN="postgres://user:pass@localhost:5432/workspace?sslmode=disable" \
WORKSPACE_SLUG=acme \
WORKSPACE_CUSTOMER_DOMAIN=customer-acme.example.com \
WORKSPACE_CASDOOR_ORG=customer-acme \
WORKSPACE_CASDOOR_ISSUER=https://auth.customer-acme.example.com \
  go run ./cmd/workspace_api
```

## Proto workflow

1. Edit `proto/*.proto`.
2. `make proto` (needs `buf`, `protoc-gen-go`, `protoc-gen-connect-go`).
3. Commit the generated files — CI does not run codegen.
4. `buf breaking` runs in `.github/workflows/proto-breaking.yml`
   (`scripts/proto-breaking.sh`) against the `master` commit the PR merges into; a deliberate
   break passes only with the PR label `proto-break-accepted` (CONTRIBUTING.md).

This module generates **Go only**. Clients in other languages generate from
these `.proto` files directly — `buf` accepts this module as an input, including
the copy in a Go module cache (`go list -m -f '{{.Dir}}'`), which pins the stubs
to the same version the Go build uses. Any wire change therefore needs a tagged
release before downstream clients can pick it up.

Comments in `.proto` files are copied verbatim into the generated stubs that
clients read, and the full descriptor — `go_package` included — is embedded in
some generators' output, so keep them accurate and publishable.

## Database

`postgres/migrations/` is this service's own schema, and it expects a database
dedicated to it: `Migrate` maintains golang-migrate's `schema_migrations` table,
so pointing it at a database carrying an unrelated migration history will not
work.
