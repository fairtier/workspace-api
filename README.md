# workspace-api

The **workspace plane** of [FairTier](https://fairtier.com) — the product
services that run against a single data workspace:

- **Pipelines** — declarative [dlt](https://dlthub.com) ingestion into Iceberg
  tables, defined through the API and rendered to files in a git repository.
  A `rest_api` source is a full dlt `RESTAPIConfig` with `{"$secret": …}`
  references; see [docs/pipeline-sources.md](./docs/pipeline-sources.md).
- **Transformations** — git-backed [dbt](https://www.getdbt.com) projects, with
  every run pinned to the commit it ran from. dbt writes only to the schemas
  its transformations list; see
  [docs/transformation-schemas.md](./docs/transformation-schemas.md).
- **Workflows** — a named, linear sequence of pipeline and transformation
  steps on one schedule, stopping at the first failure, with a recorded run
  history; rendered to `workflows/<name>.yaml` in the transformations
  repository, and edits made there are adopted back. See
  [docs/workflows.md](./docs/workflows.md).
- **Queries** — SQL over the warehouse via Arrow Flight SQL.
- **Warehouses & catalog users** — Iceberg warehouse configuration and
  [Lakekeeper](https://lakekeeper.io) principals.
- **Snapshots**, **notifications**, **file drop**, a loadable starter project,
  and an editor for the workspace's own git repositories.
- **Failure alerts** — in the app, and to a failure webhook (Slack-compatible
  JSON) an administrator sets, sent from the workspace itself; see
  § "Failure alerts: in the app, by email, to a webhook".
- **MCP** — an optional [Model Context Protocol](https://modelcontextprotocol.io)
  endpoint so a person's own agent (Claude Code, Cursor, …) can operate the
  workspace — including creating and changing pipelines, whose credentials
  stay a person's to enter — with a handful of playbook prompts (diagnose failures, build a
  workflow, profile a table, review a transformation), authenticated by
  revocable workspace access tokens. Off by default; see
  [docs/mcp.md](./docs/mcp.md).
- **Access tokens** — the same tokens, with the `workspace:manage` scope, let
  a script, CI or an IaC tool (the Terraform provider) call the ConnectRPC
  API; with `workspace:inspect`, its read-only half, they only read (a
  `terraform plan` on a pull request). A switch of their own (`ACCESS_TOKENS_ENABLED`), so a workspace
  without MCP has them too; MCP turns them on as well, since `/mcp`
  authenticates with them. Off by default; see
  [docs/mcp.md](./docs/mcp.md#access-tokens-without-mcp).
- **Health** — an unauthenticated `workspace_health.v1.HealthService`
  alongside the plain HTTP `/healthz` and `/readyz` probes. Its answer
  carries the build version and the database's schema version (the newest
  migration applied), which is what decides whether an older release can
  start on this database ([Rolling back across a migration](#rolling-back-across-a-migration)).

Everything is exposed over [ConnectRPC](https://connectrpc.com), so the same
service definitions serve gRPC, gRPC-Web, and plain HTTP/JSON clients.

The git repositories are not a backup of the database — they are where pipeline
and transformation definitions live. A workspace pointed at repositories that
already hold definitions loads them on its first sweep, ids intact, so the
database can be rebuilt from the repositories alone.

## Why this is a separate project

This module **never depends on FairTier's hosted control plane** — billing,
identity provisioning, and machine provisioning all live elsewhere and depend on
*this*, not the other way around. A `depguard` rule fails the build if that
direction is ever inverted.

That constraint is the point. It is what makes a workspace self-hostable: run
this binary against your own Postgres, your own object storage, and your own
Iceberg catalog, and it keeps working with no vendor service behind it.

## Layout

| Path | What it holds |
| --- | --- |
| `cmd/workspace_api/` | The binary: one workspace configured from `WORKSPACE_*` env, authenticated against a local OIDC issuer. |
| `cmd/r2_sts/`, `r2sts/` | A second, small binary in the same image: signs temporary keys for Cloudflare R2 beside the catalog, so it needs no Cloudflare API token ([docs/r2-temporary-keys.md](./docs/r2-temporary-keys.md)). Nothing starts it unless the deployment does. |
| `server/` | ConnectRPC handlers and the plain-HTTP endpoints (file upload, OAuth callback, probes). |
| `workspace/` | The services, and the ports through which infrastructure reaches them. |
| `mcpserver/` | The MCP endpoint: tools over the user-facing handlers, its bearer verification, and the read-only SQL guard. |
| `core/` | Shared plain types, error sentinels, and the caller-identity/auth-interceptor primitives both planes authenticate with. |
| `proto/` | Service definitions plus their generated Go stubs. |
| `postgres/` | The stores and the schema migrations. |
| `docs/` | Feature notes that do not fit this README ([workflows](./docs/workflows.md), [MCP](./docs/mcp.md), [transformation schemas](./docs/transformation-schemas.md), [pipeline sources](./docs/pipeline-sources.md), [temporary keys for R2](./docs/r2-temporary-keys.md)). |
| `telemetry/` | OpenTelemetry providers and the helpers adapters use to instrument outbound calls. |
| `casdoor/`, `gitea/`, `lakekeeper/`, `duckflight/`, `objstore/`, `llm/`, `oauthgoogle/`, `crypto/`, `demo/`, `kube/`, `hoststat/`, `relay/`, `webhook/` | Adapters implementing the ports (`kube/` and `hoststat/` read the machine for its status: [docs/mcp.md](./docs/mcp.md#machine-status-read-never-act)). |

## Running it

Requires Go 1.27+ and a Postgres database dedicated to this service — it manages
its own schema on startup.

```bash
go build ./...
go test ./...

PG_DSN="postgres://user:pass@localhost:5432/workspace?sslmode=disable" \
WORKSPACE_SLUG=acme \
WORKSPACE_CUSTOMER_DOMAIN=customer-acme.example.com \
WORKSPACE_CASDOOR_ORG=customer-acme \
WORKSPACE_CASDOOR_ISSUER=https://auth.customer-acme.example.com \
  go run ./cmd/workspace_api
```

The service listens on `:8080` for API clients and on `:8081` (`INTERNAL_PORT`)
for the local pipeline worker (and the nightly maintenance job's run reports,
`machine.v1.MaintenanceReportService`). **Only `:8080` is meant to be reachable from
outside the host.** The internal port authenticates its callers, but it exists
for co-located workers and should not be published. Its requests must carry a
token of the worker's own Casdoor application (`INTERNAL_WORKER_APP`), which may
call every procedure there, or of the maintenance job's
(`INTERNAL_MAINTENANCE_APP`), which may send its run report and nothing else
(and the run report is its alone: the worker's application may not send it);
any other application is refused (`PERMISSION_DENIED`). Both
ports read at most 8 MiB per ConnectRPC request; file uploads stream over plain
HTTP under their own `FILEDROP_MAX_BYTES`.

### Configuration

| Variable | Required | Purpose |
| --- | --- | --- |
| `PG_DSN` | yes | Postgres connection string. |
| `WORKSPACE_SLUG` | yes | Identifier for this workspace: a DNS label. With `org` as a hyphen-separated word (`my-org`) the workspace cannot have catalog service accounts (§ "Catalog service accounts"; warned at start). |
| `WORKSPACE_CUSTOMER_DOMAIN` | yes | Base domain the workspace's services are published under. |
| `WORKSPACE_CASDOOR_ORG` | yes | Casdoor organization that owns this workspace's users. Supplied explicitly — the workspace plane never derives it from the slug. A Console token's `owner` claim must name it. |
| `WORKSPACE_CASDOOR_ISSUER` | yes | OIDC issuer trusted for bearer tokens (the workspace's own Casdoor). Supplied explicitly, not derived from the domain; the `iss` claim is always checked against it. |
| `AUTH_JWKS_URL` | | Where to fetch the issuer's JWKS, when it differs from `<issuer>/.well-known/jwks` (e.g. an internal alias). |
| `WORKSPACE_CONSOLE_CLIENT_ID` | | Client ID of the Casdoor application the Console signs in with. Advertised in `/.well-known/fairtier-workspace`, and always accepted in the `aud` claim of Console tokens. |
| `AUTH_EXPECTED_AUDIENCES` | | Further comma-separated OIDC client IDs accepted in the `aud` claim of Console tokens, besides `WORKSPACE_CONSOLE_CLIENT_ID`. With neither set, every Console token is refused. |
| `WORKSPACE_OIDC_CLIENT_ID`, `WORKSPACE_OIDC_CLIENT_SECRET` | | Client credentials of an untagged application of the workspace's Casdoor, used to manage catalog service accounts and to read the workspace's members (every access token's owner is checked against them; see [docs/mcp.md](./docs/mcp.md#who-may-use-a-token)). |
| `WORKSPACE_LAKEKEEPER_URL`, `WORKSPACE_LAKEKEEPER_WAREHOUSE` | | Iceberg REST catalog endpoint and warehouse name. |
| `WORKSPACE_DUCKFLIGHT_URL`, `WORKSPACE_DUCKFLIGHT_AUTH_TOKEN` | | Flight SQL endpoint backing the query service. |
| `WORKSPACE_DUCKFLIGHT_READONLY_AUTH_TOKEN` | | Optional DuckFlight token listed in DuckFlight's `AUTH_READONLY_TOKENS`. SQL written by an agent through MCP runs with it, in DuckFlight's locked-down read-only session; without it that SQL uses the token above plus the read-only request header. The Console's SQL editor never uses it. See [docs/mcp.md](./docs/mcp.md#read-only-sql). |
| `WORKSPACE_RILL_URL`, `WORKSPACE_CUBE_URL` | | Browser-facing UI URLs of the Rill / Cube apps, published to the Console via the bootstrap document while the app is enabled. Default to `https://rill.<domain>` / `https://cube.<domain>`. |
| `WORKSPACE_GITEA_WEBHOOK_URL` | | Address the workspace's Gitea delivers its push webhooks to: this process's `POST /webhooks/gitea/push`, as Gitea reaches it (in-cluster, e.g. `http://workspace-api:8080/webhooks/gitea/push`; Gitea's `[security] ALLOWED_HOST_LIST` must admit its host). The process makes and keeps one webhook per repository with it ([who pushed](#the-audit-trail)); unset, it makes none and git edits are recorded without who pushed them. `GIT_PUSH_WEBHOOK_ENSURE_INTERVAL` (default `10m`) sets how often a deleted or disabled hook is put back. Since 0.101.0. |
| `WORKSPACE_GITEA_WEB_URL` | | Browser-facing address of the workspace's Gitea, published in the bootstrap document as `gitea_web_url` beside `gitea_owner` (the user the repositories belong to), so the Console links a commit to `<gitea_web_url>/<gitea_owner>/<repo>/commit/<sha>`. Defaults to `https://git.<domain>`. Never dialed: the address this process dials is `WORKSPACE_GITEA_URL`, which may be in-cluster. Since 0.90.0. |
| `WORKSPACE_RILL_RUNTIME_URL` | | Address this process dials for the editing Rill instance's runtime API, e.g. `http://rill:9009` in-cluster. Dial-only: nothing advertises it. After a save to the `rill` repo, the dashboard status check asks Rill whether it loaded the file (see [docs/dashboards.md](./docs/dashboards.md)); unset, every answer is "unavailable" and saves are unaffected. |
| `WORKSPACE_S3_*` | | Object storage for uploads and snapshots: `ENDPOINT`, `REGION`, `BUCKET`, `KEY_PREFIX`, `ACCESS_KEY_ID`, `SECRET_ACCESS_KEY`. The machine status also lists the machine's backups under `backups/` in this bucket with this key. |
| `CREDENTIAL_ENCRYPTION_KEY` | | Base64 32-byte key used to encrypt stored source credentials at rest. Set it in any real deployment. Every process sharing the database must be given the same one. |
| `CREDENTIAL_ENCRYPTION_KEYS_PREVIOUS` | | Comma-separated base64 keys that are no longer written under but must still decrypt. Set only while [rotating](#rotating-the-credential-encryption-key). |
| `CREDENTIAL_ENCRYPTION_REWRAP` | | `on` re-encrypts stored credentials under the current key at startup. Off by default. |
| `BOX_GIT_USERNAME`, `BOX_GIT_TOKEN` | | Credentials for the local git host. Without them the repo-backed features report their credential as missing. |
| `BOX_AGE_PUBLIC_KEY` | | age recipient that pipeline credential files are encrypted to. |
| `BOX_SNAPSHOT_TOKEN` | | Token for the snapshot sidecar. |
| `INTERNAL_PORT` | | Port for the worker-facing API. Defaults to `8081`. |
| `INTERNAL_WORKER_APP` | | The Casdoor application of the pipeline worker: the only one whose tokens the worker-facing API accepts on every procedure (the maintenance job's, below, gets its run report alone). Defaults to `dlt-worker`. Every application of the workspace's Casdoor can get a token its issuer signs, data-platform users handed out for your own dbt or Rill included, and the worker-facing API serves pipeline and git credentials. |
| `INTERNAL_MAINTENANCE_APP` | | The Casdoor application of the nightly iceberg-maintenance job: its tokens are accepted on the internal port for `machine.v1.MaintenanceReportService/ReportMaintenanceRun` only, and that procedure is its alone. Defaults to `iceberg-maintenance`; must differ from `INTERNAL_WORKER_APP`, or the service does not start. Since 0.89.0 the worker's application may no longer send the report (`PERMISSION_DENIED`; 0.75.0–0.88.x took it and logged "deprecated: the maintenance run report was sent with the worker's Casdoor application"). So a job that reports with the worker's client — iceberg-maintenance 0.14.0 or later (the first that reports) under a GitOps tree before workspace-gitops `97499a6` (PR #127), whose CronJob gives it `dlt-worker-oidc` — has its reports refused (they wait in the job's outbox and are retried with each run); its catalog work is unaffected. Move the job to its own client (the tree from `97499a6` on reads `iceberg-maintenance-oidc`) before upgrading. Images before 0.14.0 send no report. |
| `ACCESS_TOKENS_ENABLED` | | `true` serves the access-token API (`access_token.v1.AccessTokenService`) and lets the ConnectRPC API accept `workspace:manage` and `workspace:inspect` access tokens, for scripts, CI and the Terraform provider, with or without MCP ([docs/mcp.md](./docs/mcp.md#access-tokens-without-mcp)). The bootstrap document says so in `capabilities.access_tokens`. Off by default; `MCP_ENABLED=true` turns it on whatever this says. Since 0.89.0. While it is served, the workspace reminds its administrators 14 and 3 days before a workspace-owned token expires, in the bell and through the failure webhook ([docs/mcp.md](./docs/mcp.md#tokens-the-workspace-owns)); `TOKEN_EXPIRY_REMINDER_INTERVAL` (default `1h`) sets how often that is checked. |
| `MCP_ENABLED` | | `true` serves the MCP endpoint at `/mcp`, and with it the access-token API it authenticates with (as `ACCESS_TOKENS_ENABLED=true`). Off by default — read the threat model in [docs/mcp.md](./docs/mcp.md) first. |
| `WORKSPACE_API_URL` | | This API's public base URL, from which the MCP resource identifier (`<url>/mcp`) is derived. Defaults to `https://api.<WORKSPACE_CUSTOMER_DOMAIN>`. |
| `MCP_OAUTH_ALLOWED_CLIENTS` | | The OAuth client IDs whose tokens `/mcp` accepts (the token's `azp`), e.g. `https://claude.ai/oauth/mcp-oauth-client-metadata` for the claude.ai client registered on the workspace's Casdoor. Required for OAuth sign-in. |
| `MCP_OAUTH_INTROSPECTION_CLIENT_ID`, `MCP_OAUTH_INTROSPECTION_CLIENT_SECRET`, `MCP_OAUTH_INTROSPECTION_URL` | | A Casdoor client pair (tagged `dcr`, signing with the same cert as the allowed clients) and the introspection endpoint with which `/mcp` confirms OAuth access tokens. Both credentials set, with `MCP_OAUTH_ALLOWED_CLIENTS`, turns on OAuth sign-in for hosted MCP clients such as claude.ai; see [docs/mcp.md](./docs/mcp.md#oauth-sign-in-claudeai-and-other-hosted-clients). |
| `ACCESS_TOKEN_RATE_LIMITS`, `ACCESS_TOKEN_RATE_<CLASS>_PER_MINUTE`, `ACCESS_TOKEN_RATE_<CLASS>_BURST`, `ACCESS_TOKEN_RATE_OWNER_FACTOR` | | Rate limits on every MCP tool call and every API call with an access token, per token and per person, in classes `READ`, `QUERY`, `TRIGGER`, `WRITE`; never on a Console sign-in. On by default with limits sized for a 4 GB machine; `ACCESS_TOKEN_RATE_LIMITS=off` turns them off. Kept in memory, per replica. See [docs/mcp.md](./docs/mcp.md#rate-limits). |
| `MCP_REQUIRE_READONLY_ENGINE` | | Agent (MCP) SQL is refused when DuckFlight cannot give it a read-only session (the default). `false` lets it fall back to the read-write engine behind the lexical guard alone, logged as a warning — only for a DuckFlight that predates read-only sessions. Before 0.44.1 the default was the fallback. |
| `MCP_QUERY_TIMEOUT` | `30s` | How long one agent (MCP) statement — `run_query`, `list_tables`, `describe_table` — may run, a Go duration. The deadline goes to DuckFlight with the call and cancels the query there. At most the Console's own 65 s; an invalid value is logged and the default used. Reported to the agent as `workspace_status`'s `agent_sql.statement_timeout_seconds`. See [docs/mcp.md](./docs/mcp.md#statement-time-limit). |
| `CORS_ALLOWED_ORIGINS` | | Comma-separated browser origins allowed to call the API (your Console's origin). Unset disables cross-origin browser access entirely. |
| `FILEDROP_MAX_BYTES` | | Upload size ceiling for file drop. |
| `PIPELINE_RUN_TIMEOUT_SECONDS`, `PIPELINE_MAX_RETRIES`, `PIPELINE_RETRY_BASE_DELAY`, `PIPELINE_SUBPROCESS` | | The pipeline worker's own run limits, read under the worker's names and with its defaults (6 hours per attempt, 2 retries, 30 s doubling backoff). Give both processes the same values: the orphaned-run sweep fails a run only once it has been `running` longer than every attempt plus the backoff plus an hour's grace (19 h 1 min 30 s by default), so it never fails a run the worker is still allowed to finish. A worker with no limit (`PIPELINE_RUN_TIMEOUT_SECONDS=0`, or `PIPELINE_SUBPROCESS=0`) turns the sweep off. A run the sweep fails raises the "pipeline failed" notification and failure alerts a failed report does, once per run (a run whose workflow step was cancelled but not stopped, `cancel_requested_at`, is ended `cancelled` instead, announced to nobody: docs/workflows.md § "Cancelling a run"; the dlt-worker's own passes below do the same from its 0.43.0); a live dlt-worker writing to this database also fails its own rows older than 2 hours on an hourly pass, and reports each, which announces it the same way (§ "Failure alerts: in the app, by email, to a webhook"). |
| `PIPELINE_RUN_STUCK_TIMEOUT` | | Lengthens that sweep's timeout (a Go duration, e.g. `30h`). A value shorter than the worker's longest legitimate run is raised to it, with a warning. `PIPELINE_RUN_STUCK_SWEEP_INTERVAL` (default `5m`) sets how often it looks. |
| `TRANSFORMATION_RUN_TIMEOUT_SECONDS` | | The worker's wall-clock limit on one dbt run, read under its name and with its default (2 hours; the worker does not retry dbt). The transformation stuck-run sweep fails a run that has been `running` longer than that plus an hour's grace (3 hours by default) — a run whose worker was interrupted or lost contact and never reported a result — and raises the same "transformation failed" notification and failure alerts a failed report does, once per run (a run with `cancel_requested_at` ends `cancelled`, unannounced, as for pipelines). It is the backstop for a worker that is gone or cannot reach the database: a worker that restarts fails and reports its orphans itself, and a live dlt-worker writing to this database also fails rows older than 2 hours on its own hourly pass, and reports each, which raises the same notification and alerts. A late final report from the worker still overwrites the row (a late `running` one is dropped). Give both processes the same value; `0` (no limit) turns the sweep off. |
| `TRANSFORMATION_RUN_STUCK_TIMEOUT` | | Lengthens that sweep's timeout (a Go duration); shorter values are raised to the derived one, with a warning. `TRANSFORMATION_RUN_STUCK_SWEEP_INTERVAL` (default `5m`) sets how often it looks. |
| `WORKFLOW_RUN_STUCK_TIMEOUT` | | Lengthens how long one workflow **step** may stay running before the workflow stuck-run sweep fails the run (default: the same worker-derived limit as above; shorter values are raised, with a warning). A run with no step running is failed after 15 minutes plus one `WORKFLOW_RUN_STUCK_SWEEP_INTERVAL` (default `5m`) without a step transition. See [docs/workflows.md](./docs/workflows.md).
| `TRANSFORMATION_SCHEMAS_INTERVAL` | | How often the catalog's grants for transformation schemas are reconciled (a Go duration, default `1h`); they are also reconciled at startup and after each save. Needs `WORKSPACE_LAKEKEEPER_URL` and `WORKSPACE_OIDC_CLIENT_*` (a catalog administrator); without them the setting is kept but nothing is granted. See [docs/transformation-schemas.md](./docs/transformation-schemas.md). |
| `WORKSPACE_IMPORT_FROM_REPO` | | On by default: definitions already in the repositories are loaded into an empty database on the first sweep, keeping their ids, and workflow files added to or removed from the repository create or delete the workflow. Set it to `off` to start with whatever the database holds instead (then only edits to rendered workflow files are adopted). |
| `GOOGLE_OAUTH_REDIRECT_URL`, `GOOGLE_OAUTH_STATE_SECRET` | | Enable the Google Sheets "Sign in with Google" source flow. The redirect URL must point at this deployment's `/oauth/google/callback`; the state secret signs the consent round-trip and must be its own random value. The OAuth *application* is not configured here — each workspace registers its own client in its own Google Cloud project and stores it through `OAuthClientService`, so no operator holds a client secret that every workspace's pipelines depend on. |
| `ANTHROPIC_API_KEY` / `DEEPSEEK_API_KEY` (plus `ANTHROPIC_MODEL` / `DEEPSEEK_MODEL`) | | Enables the optional AI drafting assists with your own provider key. Without any AI backend those endpoints stay unavailable. |
| `LLM_BASE_URL`, `LLM_API_KEY`, `LLM_MODEL` | | AI drafting against any OpenAI-compatible chat-completions endpoint (OpenAI, Groq, a local Ollama/vLLM). All three are required; set `LLM_API_KEY=none` for endpoints without auth. An explicit `DEEPSEEK_API_KEY`/`ANTHROPIC_API_KEY` takes precedence. |
| `FAIRTIER_ASSIST_URL`, `FAIRTIER_ASSIST_TOKEN_URL`, `FAIRTIER_ASSIST_OIDC_CLIENT_ID`, `FAIRTIER_ASSIST_OIDC_CLIENT_SECRET` | | AI drafting through the FairTier API's assist relay (hosted deployments; set by the platform, not by hand). Any of the provider keys above takes precedence, so a self-hoster's own key always wins. |
| `FAIRTIER_ALERT_RELAY_URL` | | Pipeline failure emails through the FairTier API's alert relay (hosted deployments; set by the platform, not by hand). Unset: no email; a failed run raises the in-app notification and, when an administrator has set one, the failure webhook, which needs no variable and runs beside the relay when both are there (§ "Failure alerts: in the app, by email, to a webhook"). |
| `FAIRTIER_RELAY_TOKEN_URL`, `FAIRTIER_RELAY_OIDC_CLIENT_ID`, `FAIRTIER_RELAY_OIDC_CLIENT_SECRET` | | The one identity every FairTier API relay authenticates with — this workspace's own Casdoor token endpoint and OAuth client pair. The `FAIRTIER_ASSIST_TOKEN_URL` / `_OIDC_CLIENT_*` names are still read as a fallback. |
| `DEMO_R2_*` | | Object storage holding the sample dataset for the starter project. |
| `AUDIT_CLIENT_IP_HEADER` | | The header your reverse proxy writes the client's address into (for example `X-Forwarded-For`); the audit trail records its last value. Unset (the default) records no address: a header the client sets itself is not evidence. |
| `AUDIT_RETENTION_DAYS`, `AUDIT_ACCESS_RETENTION_DAYS`, `AUDIT_MAX_ROWS` | | How long the [audit trail](#the-audit-trail) keeps change, credential and system events (default `400` days) and MCP access events (default `90`), and the row cap above which the oldest go first, access events before the rest (default `2000000`). `0` turns that rule off. `AUDIT_SWEEP_INTERVAL` (default `5m`) sets how often unfinished events are closed; pruning runs once a day. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | | OTLP collector to send traces and metrics to. Unset means no telemetry is produced at all — see [Observability](#observability). |

A Console token (the bearer on every ConnectRPC call, the file-drop upload and
the Google sign-in start) is accepted only when it is signed by the issuer's
JWKS and unexpired, its `iss` is `WORKSPACE_CASDOOR_ISSUER`, its `aud` is one of
the client IDs above, its `owner` is `WORKSPACE_CASDOOR_ORG`, its `tokenType` is
`access-token`, and its subject is a person rather than an application.
Refresh tokens, ID tokens and every other application's tokens verify against
the same JWKS (it publishes every signing certificate of that Casdoor), so each
of those checks is what refuses one of them.

Anything left unset simply disables the feature that needs it; the rest of the
service starts normally.

Running in Kubernetes, the machine status (`MachineService`, MCP
`machine_status`) reads two CronJobs and the Argo CD Applications with the
pod's own service account; it needs no setting, only the grants
([docs/mcp.md](./docs/mcp.md#machine-status-read-never-act)). Without them
those parts say "not permitted". Its maintenance part is the run reports the
iceberg-maintenance job sends to the internal port; a job that does not send
them leaves that part empty.

### Reserved dataset names

A pipeline's tables are stored in `<bucket>/<dataset>/<table>/`, next to the
workspace's own folders. A dataset whose folder would be `backups`, `uploads` or
start with `_dlt_` is therefore refused when it is chosen: in a save, in a
restored version and in a file edited in the repository. An AI draft comes back
without the name and says why. Names are compared the way dlt writes them, so
`Backups` is refused too, while `back-ups` is stored in `back_ups` and allowed.

A pipeline that already has such a name keeps running and can still be changed.
Its users get a notification that asks them to choose another name. The next run
then loads from the start into the new dataset, and the old tables stay where
they are.

The pipeline worker has no such rule, on purpose. It reads the files from the
repository itself, so it can load a file that was refused here. That is
confusing but loses no data: the nightly backup deletes only files with its own
names. A check in the worker would be a second copy of dlt's naming rules to
keep in step.

### Definition file schemas

A workspace's pipelines, transformations and workflows are files in its git
repositories: `pipelines/<name>.yaml` in `pipelines`,
`transformations/<name>.yaml` and `workflows/<name>.yaml` in
`transformations`. Each kind has a published JSON Schema (draft 2020-12),
**generated from the validators** (`workspace/definition_schema.go`: the Go
types the files decode into, and the rules the validators enforce on top), so
the schema and the workspace cannot drift apart. They are in four places, all
the same document for a release:

- committed in this repository, `schemas/<kind>.schema.json` (`make schemas`
  rewrites them; a test fails when they fall behind the code);
- served unauthenticated by workspace-api at `GET /schemas/<kind>.schema.json`;
- written by every converge into the repositories it renders, at
  `.fairtier/schemas/<kind>.schema.json`, which each rendered file names in
  its second line, `# yaml-language-server: $schema=../.fairtier/schemas/<kind>.schema.json`,
  so an editor working on a clone checks the file with nothing to fetch (an
  edit to the schema file is put back);
- the MCP tool `get_file_schema`.

The workspace checks every file it adopts or imports against the same schema
before anything else, and the API checks the pipeline file a save would
render. What the schema says:

- **Unknown keys are errors**, at the top and in every source type's
  `source_config` (rest_api's own schema already did this): a misspelt key is
  refused, not silently ignored. Each source type takes the keys the
  dlt-worker reads for it, and nothing else: `sql_database` takes `tables`,
  `tables_config` (`[{name, incremental?: {cursor_path, initial_value?}}]`),
  `chunk_size`, `backend` and the connection without its password, `host`,
  `port`, `database`, `username` and `sslmode` (§ "The sql_database
  connection"); `filesystem` `bucket_url`, `file_glob` and
  `tables` (`[{name, file_glob?, files?}]`); `google_sheets`
  `spreadsheet_url_or_id` and `range_names`; `duckdb` `extension` or
  `extensions`, `attach` and `tables`; `file_upload` `files`.
- `source_type`, `dataset_name` and `enabled` are required in a pipeline
  file, `enabled` in a transformation file, `steps` in a workflow file.
- **Types are the JSON types the fields hold**: a string field takes a
  string, so `repo_ref: 1.0`, `dataset_name: 2024` or `enabled: yes` (which
  YAML reads as a number or a boolean of another kind) are refused; quote
  them (`repo_ref: "1.0"`). `null` is the same as leaving out an optional
  list or map (not a required one, and not `incremental`, which the worker
  reads as a mapping when it is there). A schedule holds plain spaces and tabs only.
- **Schedules are five-field cron expressions** (UTC) in all three kinds,
  held to one rule, § "One schedule rule" below: `*`, values, ranges, lists
  and steps, month and weekday names in any case, no `@daily` shortcuts and
  no seconds field (`ValidateCronSchedule`). The schema carries it as a
  pattern; a range that runs backwards (`6-2`) is refused by the validator
  alone. A file the pattern refuses is refused with the validator's reason
  (an `@daily` with the five-field expression to write instead, `0 0 * * *`),
  not the pattern's "does not have the expected form" (0.92.0). An API save,
  an adopted edit, an import and a move are held to it alike. dlt-worker
  0.40.0 and later hold every schedule to the same rule (the published
  pattern), so a file refused for its schedule does not run there either.
  Pipelines' and transformations' schedules were not checked before
  (workflows' always were): a row saved then with a schedule only the
  worker's croniter reads kept running until dlt-worker 0.40.0, which stops
  firing it (pipeline file, transformation or workflow alike); its next save
  must fix it, a save that only disables it (the MCP `update_pipeline` with
  `enabled: false`) included. Spaces and tabs around a schedule are trimmed,
  and a blank one is none.
- Names are names: `connection:`, `trigger_after_pipeline:` and a workflow
  step name the resource by its name (a lowercase DNS label), never an id or
  a display name. `id:` and `name:` are gone (release B stopped writing them,
  0.59.0 and 0.60.0).

What a file can pass and still be refused, because a schema cannot check it,
is listed, as far as it is known, in `definitionSchemaGaps` (`workspace/definition_schema_corpus_test.go`)
and tested on a corpus that holds a file for each: names of things the
workspace must have (a step's target, a trigger, a connection), a dataset
name whose folder the workspace keeps, a `duckdb` query that is not a single
read, an http(s) `bucket_url` that is not a public host, the rest_api checks
past its schema ([docs/pipeline-sources.md](./docs/pipeline-sources.md)), a
credential-named key inside a free-form value, a cron range that runs
backwards, a workflow description over the limit in bytes, a `repo_url`
`net/url` cannot read. The same corpus, the credential-binding fixture and the
rest_api corpus check that the schema and the validator agree on everything
else; a copy of a workspace's real files can be run through it too
(`DEFINITION_CORPUS_DIR`, laid out as `workspace/testdata/definitions`).

**A file that breaks the schema** is handled as any refused edit: the
workspace keeps what it has, a notification names the file and the rule, and
the next save in the Console overwrites the file. A new file the schema
refuses is not added, with a notification too (before, a new pipeline or
transformation file that could not be read was only logged). Every file the workspace
renders passes; a hand-written one that carries an unknown key, `id:`,
`name:` or a name in another form needs that line changed. The message says
which (`the file has an id: line …: remove it`, `primary_key is not a
sql_database setting, and the worker never reads it: remove it`).

### One schedule rule

A schedule has three readers: this service, which checks it when it is saved;
dlt-worker, which fires it with croniter; and the Console, which previews its
next runs (`src/lib/cron.ts`) and says it in words. They agree because this
service refuses, at every save, every form on which they read different
times; the Console refuses the same forms before it sends a save, and the
worker holds every schedule to the published pattern rather than to what
croniter would take. The rule (`ValidateCronSchedule`, `cronPattern`):

- Five fields (minute, hour, day of month, month, day of week), UTC. Each is
  a bare `*`, or a comma list of items: `*/N`, a value, or a range `a-b` with
  an optional `/N`. Values are digits (leading zeros are fine: `05`) or, for
  months and weekdays, the three-letter names in any case of ASCII letters.
  Fields are separated by spaces and tabs only. Day of week takes
  `0`-`7`, both `0` and `7` being Sunday, also inside a range (`5-7`).
- Refused since 0.108.0, because the readers disagree on them:
  - **a `*` inside a list** (`*,1`): croniter reads the field as `*`, the
    Console as a restriction, so `0 0 */3 * *,1` fired every third day and
    previewed as every day. `*` already means every value; write it alone.
  - **a step after a single value** (`7/2`, `5/10`): croniter ends it at the
    field's last value, the Console ended a weekday one at 7 (Sunday), so
    `3/1` was Wednesday to Saturday in one and to Sunday in the other, and
    croniter fired `7/2` on Tuesday, Thursday, Saturday and Sunday; classic
    cron does not take the form at all. Write the range: `5-59/10`, `1-6/2`
    (the refusal suggests the range ending a day of week at 6, which is what
    croniter fired for `1/2`).
  - **a signed number** (`+5`, `*/+5`): the Console never took it. Write `5`.
  - `@daily`-style shortcuts and a seconds field were refused before.
- **Both day fields restricted** (anything but a bare `*` in each, `*/N`
  included): a day runs when it matches **either** field. `0 0 1,15 * mon`
  runs on the 1st, the 15th and every Monday; `0 0 */10 * 1` on the 1st,
  11th, 21st and 31st and every Monday. croniter (8) and the Console's preview
  both read it so. When the rule was made their next runs (40 from each of
  three dates) were compared, as a one-off check, on some 10,000 random
  schedules of this rule, about 2,000 of them with both day fields
  restricted, with no difference, while the three forms above accounted for
  every difference found; the Console's and dlt-worker's cron tests hold one
  table of next runs that keeps the two together. So it is kept, not
  refused.
  It is *not* what Vixie cron does when a day field starts with `*`: that one
  requires both (crontab.guru describes that reading), so a schedule copied
  from a system crontab may fire on more days here. The Console says "or"
  between the two in its sentence, and its next runs show the days.
- `*/1` is `*` to all three readers, in a day field too (the worker hands
  croniter `*`: croniter 8 would otherwise count it as a restriction).
- A range that runs backwards (`6-2`) is refused, by the validator alone (the
  pattern cannot state it: `definitionSchemaGaps`).

A schedule saved before its form was refused stays stored: reading a row is
not saving it, so nothing fails to load and nothing is rewritten. The refusal
applies on its next save, which must fix it (a save that only disables it
included), as for the display-name rule. Until then the worker does not fire
it (from the dlt-worker release that vendors this rule's pattern; it logs
why, and a pipeline file with such a schedule is skipped whole, as any file
refused for its schedule), MCP `workspace_status` lists it under `attention`
while it is enabled, and the Console refuses it in the edit form (its
lists show it as written, with the reason on hover).

### Pipeline names and the name dlt gets

A pipeline has three names, and only one is shown.

- **The name** (`slug` on the wire) is the pipeline's identity in files: its
  definition is `pipelines/<name>.yaml`, a workflow step names it, and the
  worker keys its schedule by it. It is a lowercase DNS label (1 to 63 of
  `a-z 0-9 -`, a letter or digit at both ends), unique in the workspace and
  **fixed at create**: `UpdatePipeline` refuses another one, and the database
  refuses the change too. A create without one derives it from the display
  name (diacritics transliterated, `Účty` → `ucty`; `-2`, `-3` … when taken).
  A pipeline that should be called something else is a new pipeline: delete
  `orders` and create `orders` again, and it is a new pipeline with a new id,
  a new dlt name and no runs, so its first run loads from the start.
  `GetPipeline` takes the name instead of the id (live pipelines only).
- **The display name** (`display_name`, and `name` for clients that predate
  it) is the label, free text, unique in the workspace. Renaming a pipeline
  changes only this, and its file stays where it is.
- **The dlt name**, below.

Migration `000015` named the pipelines there were by the path each one's
file has (`pipelines/nyc-taxi-trips.yaml` → `nyc-taxi-trips`), so no file
moves; their old name became the display name. A stem that is not a label is
slugged, one longer than 63 characters cut; a pipeline with no file yet gets
the name the mirror would have given its file. In those rare cases the file
moves once, and the worker runs that pipeline once out of schedule.

Since release B of workspace as code (0.59.0) the mirror writes no `id:`: the
path is the name, `dlt_name:` the data identity, and the uid stays this
service's (run history, the uploads prefix). It writes the display name as
`display_name:` and the connection by name (`connection:`, below), and the
startup converge rewrites every file it rendered into that shape. Since
0.65.0 (step 8, [Definition file schemas](#definition-file-schemas)) a file
that still carries `id:` or `name:` is refused, with a notification that says
what to change; by then every box's converge had rewritten its files. A file
is told from another pipeline's by its `dlt_name`: a version of the file
from before the pipeline was deleted and created again under the name is not
offered as its history. A `file_upload` pipeline's file (rendered as the
`filesystem` source that reads `…/uploads/<uid>/`) imported into an empty
database takes its uid from that prefix, so its uploads stay attached; not
when a live pipeline already has that uid, nor for a file someone wrote by
hand.

#### The connection a pipeline uses

A pipeline whose Google credentials come from a workspace connection names it
in its file, `connection: <the connection's name>`; no secret, and no id. A
connection's **name** (`slug` on the wire, migration `000022`) is a lowercase
DNS label, unique in the workspace whatever its type and **fixed at create**:
`UpdateConnection` changes only the **display name** (`display_name`, and
`name` for older clients; unique in the workspace too, defaulting to the
granting account's email), refuses a request whose `slug` differs, and the
database refuses the change too. `CreateConnection` takes both (the name
derives from the display name when it is not given, `-2` … when taken), a
reconnect of the same account keeps both, and `GetConnection` takes the slug
instead of the id. Migration `000022` named the connections there were by the
slug of the name they had (`tom@example.com` → `tom-example-com`, the oldest
of a collision keeping it and the others suffixed with their id's first 8
characters), which became their display name; the startup converge then
rewrites every file's line to the name. Since 0.65.0 a line is the name
only: a display name (an e-mail address, before `000022`) does not have a
name's form and the schema refuses it.
The reference this service keeps is `pipelines.connection_id`
(migration `000021`, a foreign key to `connections`), which the line is
rendered from and which every read returns (`GetPipelineResponse.connection_id`,
MCP `get_pipeline`), lists included. Since 0.66.0 the column is the source of
truth: the poll, the `.credentials.age` render (a `duckdb` source's `gdrive`
secret included), the file's line and every save read the connection from
it, and a save stores the connection it ends with back in it. Since 0.67.0
the encrypted credentials keep no copy (`oauth.connection_id`); 0.66.x wrote
one on every save for releases that read it there, and a save now strips a
copy such a release left. A
reference to a connection the workspace does not have stores no
`connection_id`, and a copy the column does not back (a connection deleted
since) is not used. At start the service fills an empty column from the
copy, for rows written before the column, and never clears or replaces one.

- A file edit that names another connection the workspace has switches the
  pipeline to it, with the checks a Console save makes (a `duckdb` source
  needs a connection granted Drive access). One the workspace does not have is
  refused, and so is dropping the line from a pipeline that uses one: a file
  cannot say which other credentials to use, so detach in the Console. A pass
  that attached a connection renders the workspace's files at once, so the
  box's `.credentials.age` carries the new token without waiting for a save.
- A file imported (or one that brings back a deleted pipeline) naming a
  connection the workspace does not have is taken as **needs connection**:
  the name is kept (`pipelines.unresolved_connection`), so the rendered file
  keeps the line, the pipeline runs from its `.credentials.age` file, and a
  notification says so. Once a connection of that name exists, the adopt pass
  attaches it without a change to the file; a `google_sheets` pipeline's
  credential file is then rendered from the connection instead of kept as the
  box's. An attach marks the pipeline (`pipelines.credentials_render_pending`,
  migration `000023`) before it is written, and the adopt sweep renders the
  workspace's files while any pipeline is marked, so a converge that fails,
  or a restart before it, does not leave the old credential file behind. Credentials entered in the Console replace the pending name. A
  pipeline whose connection was deleted while it was archived and that comes
  back from a file naming one the workspace lacks keeps that name the same way.
  A pipeline waiting like this reads as `unresolved_connection` (the
  `Pipeline` message, MCP `get_pipeline`, the Console). Once a connection of
  that name exists but cannot be used (not a Google connection, or no Drive
  access for a `duckdb` source), a notification says why, once while the
  process runs; the pipeline keeps waiting.
- Deleting a connection a live pipeline uses is refused
  (`FailedPrecondition`), checked under a lock on the connection row, so a
  pipeline attached in the same instant cannot slip past. An archived
  pipeline does not hold it: the delete clears its `connection_id` (the
  foreign key is `ON DELETE SET NULL`) and keeps the connection's name as its
  unresolved connection, so a pipeline brought back from its file waits for a
  connection of that name and takes it as soon as there is one.
- A `connection:` on a source that uses none (anything but `google_sheets`
  and a `duckdb` source with the `gdrive` extension) is refused.
- A pipeline save racing the delete of the connection it names fails with
  `FailedPrecondition` ("the connection this pipeline uses was deleted while
  it was being saved") when the delete is still in flight as the write
  runs: the foreign key refuses it, and the save can be repeated with
  another connection. A delete that commits between the save's check and its
  write is not caught: the pipeline is stored without a `connection_id`
  (its credentials' copy names the deleted connection, and is not read), and
  its runs fail until another connection is chosen.

### Transformation and workflow names

Transformations and workflows are named the same way, without the dlt name.
The **name** (`slug` on the wire) is the stem of the file in the
`transformations` repository (`transformations/<name>.yaml`,
`workflows/<name>.yaml`), the same lowercase DNS label, unique per kind in the
workspace and fixed at create (`Update…` refuses another, and so does the
database). The **display name** (`display_name`, and `name` for older
clients) is the label a rename changes; the file stays where it is.
`GetTransformation` and `GetWorkflow` take the slug instead of the id. A
workflow file names its steps by these names, and a transformation's
`trigger_after_pipeline` names the pipeline by its name;
`Create`/`UpdateTransformation` take `trigger_after_pipeline_slug` beside the
id.
Delete `marts` and create `marts` again, and it is a new transformation with a
new id and no runs.

Migration `000018` named them as `000015` named pipelines: by the stem of the
path each file has (`transformations/nyc-taxi-pulse.yaml` → `nyc-taxi-pulse`),
so no file moves; their old name became the display name.

Since release B of workspace as code for them (0.60.0) the mirror writes no
`id:` and no `name:`: the display name as `display_name:`, a transformation's
`trigger_after_pipeline` as the pipeline's name, and a workflow's steps by
their targets' names (`ref_slug`); the startup converge rewrites every file it
rendered into that shape. Since 0.65.0 the readers refuse `id:` and `name:`,
and a pipeline or a step target named by its id, saying what to write
instead. A file moved to another path is a new resource and a deletion
of the old one, run history included, behind the same mass-deletion guard
and the same refusal while something references the old name: a move of a
transformation a workflow runs goes through in one sweep only when the same
commit changes the step. A copy is a second resource. The new one takes the
file's display name once the old one no longer holds it, in the same sweep
for a plain move (docs/workflows.md has the details). While the old one's
deletion is held or refused (refused while a workflow step still runs the
old one, until that edit lands), both exist and both run; the new one shows
its name, its file keeps asking for the display name (renders keep the line),
and the wait is kept on its render row (`pending_display_name`, migration
`000023`), so a restart does not lose it. A display name whose holder is not
on its way out (a copy beside a file that stays, or a held file a Console
save rendered back) is taken for good: a notification says so once, the wait
ends, and the next render writes the resource's name as its display name. The startup converge
now renders transformation and workflow files too, so a box restart rewrites
a file whose edit was refused, as a save does.

A pipeline's display name can be anything the Console accepts. dlt does not
see it: dlt keeps a pipeline's working directory, the load state it restores
from the lake (incremental cursors included) and, for a source without a
schema of its own, the schema under a name of its own, and it refuses names
with `. % { }` and other characters a file name can't have. That name is the
`dlt_name` in the pipeline's file. A pipeline created here gets
`pipeline_<its id as 32 hex digits>`, and it is never changed afterwards, also
not by a rename, so a rename keeps the pipeline's state.
The worker poll (`GetPipelineConfigs`) serves it next to `pipeline_slug`, so
a worker that joins a definition file to its poll item by slug can check the
join against the dlt name it would run the file under (its `dlt_name` line,
or the name it derives without one): a checkout that lags a delete and a
re-create under the same slug still carries the old pipeline's, and must not
run under the new id. An empty value comes only from an older workspace-api
and means the join cannot be checked.

Pipelines that existed before migration `000013` keep the name they have been
running under, their display name; only one dlt refused, which therefore
never ran, gets the id's name. A file imported from the repository keeps its
`dlt_name`; one without the line gets the name the worker ran it under (the
display name when dlt accepts it, else the id's). A repository edit that would
make the worker use another name, by changing the line or by removing it, is
refused, because the worker would already be running the edited file as a
new pipeline. Put the line back. The worker reads the line from dlt-worker
0.28.0; an older worker uses the display name, so a pipeline created here
before the worker is upgraded switches names and starts over once the new
worker runs it. Upgrade the worker first.

### Warehouse names

A warehouse's **name** (`slug` on the wire, and `name` for older clients) is
its name in the Lakekeeper catalog, the one a query engine attaches it
under: a lowercase DNS label, unique in the workspace, fixed at create
(Lakekeeper renames nothing here). `CreateWarehouse` takes it, or derives it
from the display name (`-2` … when taken), and refuses one the catalog has
(`ALREADY_EXISTS`). The **display name** (`display_name`) is the label;
Lakekeeper has nowhere for one, so this service keeps it (`warehouses`,
migration `000022`, keyed by Lakekeeper's id), and a warehouse without one,
made before or outside this service, shows its name. `GetWarehouse` takes
the slug instead of the id.

A read also shows the warehouse's **storage** as the catalog keeps it
(`storage`: bucket, key prefix, endpoint, region, path style, provider,
credential delegation, role ARN), whether it is the workspace's own
(`is_default`), and `storage_credential_fingerprint` (§ "Complete operations").
The storage is fixed: table metadata points at those locations, so a
different bucket or prefix is a new warehouse (a provider marks it
replace-on-change). What may change in place is the display name and the
**storage credential**: `UpdateWarehouse` with `storage_credential` (the key
pair, and for R2 with vended credentials the Cloudflare account and token;
an R2 warehouse whose `sts-endpoint` is the [R2 signer](./docs/r2-temporary-keys.md)
takes the pair alone; that endpoint is set from the Go library only and is not
in the read)
hands it to the catalog and records its fingerprint beside the display name
(migration `000026`), which moves the version. A request whose `slug`
differs is refused. `DeleteWarehouse` removes an empty warehouse, and
refuses (`FAILED_PRECONDITION`, nothing deleted) the workspace's own, one
that still has namespaces (drop them first: a delete never takes tables
with it), and one a catalog service account holds a role on (with an
`InUse` detail naming each, kind `lakekeeper_user`).

### Deleting a pipeline archives it

`DeletePipeline` archives (migration `000017`): the row and its run history
stay, its files leave the pipelines repository on the same save, and the
worker is never served it again (a run still pending is failed and no new
one can be queued; one already running reports into the history). A pipeline
that something still names — a workflow step, a transformation's
`trigger_after_pipeline` — is not archived: the delete is refused
(`FailedPrecondition`, "used by workflow nightly and transformation marts;
remove it there first"), checked in the archive's own transaction with the
row locked, and nothing may name an archived pipeline (migration `000019`).
Deleting a transformation that a workflow step runs is refused the same way.
The refusal carries a `pipeline.v1.InUse` error detail listing each
dependant (`kind`, `id`, `slug`, `display_name`), so a client names them in
its own language; the English message is the fallback for clients that read
no details. `ListPipelineDependants` / `ListTransformationDependants` answer
the same list beforehand, read by the very query the delete refuses on
(`postgres.pipelineDependants` / `transformationDependants`), so a client
never keeps its own copy of the reference rules. Why a `deletion_pending`
resource waits is `deletion_refused`: true, the deletion from git was
refused for its dependants, or (a pipeline) for a refused move, below, and
goes through once neither holds; false, the mass-deletion guard holds it.
A held file is never reference-checked, so a held resource may have
dependants too — they do not explain the hold, and removing them does not
release it.
An archived pipeline is listed apart (`ListPipelines` with
`archived`) and readable by id with its runs; nothing edits, runs or tests
it, and by name it is not found.

Its name and display name are free for a new pipeline. Its dlt name is not:
it is the pipeline's load state, and it stays reserved so that the pipeline
can come back.

So a run's report (`ReportPipelineRun`) names its pipeline by `pipeline_id`
or by `dlt_name`, which no other pipeline of the workspace has while the row
exists: a run of a pipeline deleted while it ran lands in that pipeline's
history, never on a new pipeline that took its name. Never by
`pipeline_slug` alone (`INVALID_ARGUMENT`): a slug passes to another
pipeline on a delete, a move or an un-archive, so the pipeline holding it
can be older than the run and still not be the run's. With both an id and a
`dlt_name`, they must name the same pipeline. A purge frees the `dlt_name`;
a file that brings it back makes a pipeline with the same load state, which
a late report by `dlt_name` then reaches.

- **A file that comes back un-archives it.** On the box (where the import
  pass runs), a definition file the database does not track that carries an
  archived pipeline's `dlt_name` brings that row back: same id, same run
  history, same load state, the file's definition (checked as a repository
  edit is), under the file's name, so a file reverted to another path brings
  it back under that name. A name a live pipeline has is refused.
- **A moved file moves its pipeline.** An untracked file carrying the
  `dlt_name` of a live pipeline whose own file is gone from the repository is
  that pipeline, moved (`git mv`): it takes the new name and keeps its id,
  history and load state. A box-managed `.credentials.age` has to be moved
  beside it too; the old one is kept until it is. A copy, with the old file
  still there, is neither and is not imported.
- **A refused move keeps its pipeline.** When the moved file is refused
  (its schema, a changed `source_type`, a name another pipeline has, …: the
  import or the move says why in its own notification), the deletion of the
  path it left is refused too, rather than archiving the pipeline: it stays
  live under its old name with its history, and the user is told once (once
  per process: a restart may tell again). It
  reads `deletion_pending` and `deletion_refused`, and no converge writes the
  old file back over the commit that moved it. The mass-deletion guard (below)
  counts a refused move as a missing file but never holds it, however many
  files the same commit removes or moves, so it stays refused (0.92.0;
  before, a second missing file turned it into a hold, and the next converge
  wrote the old file back beside the moved one). dlt-worker 0.40.0
  and later do not run the moved file under its new name meanwhile. Fixing the moved file
  completes the move; removing it as well lets the deletion through on the
  next pass. A file is taken for the move when it carries the pipeline's
  `dlt_name`, read from any plain YAML mapping, valid against the schema or
  not; a file that is not readable YAML at all (or uses anchors) is not
  recognised, so the pipeline is archived, and fixing the file brings it
  back by `dlt_name`.
- Both run before the import pass, which would refuse such a file because
  the `dlt_name` is taken, and before deletions.
- **A file deleted in git archives its pipeline** (box only), as
  `DeletePipeline` does; a rendered `transformations/<name>.yaml` deleted in
  git deletes its transformation, and a `workflows/<name>.yaml` its workflow.
  Never on an empty repository listing. A file present but invalid is never a
  deletion: the resource keeps its last good state, and its read shows the
  refused commit (`refused_blob_sha`). Three things keep a resource whose
  file is gone, and its read then says `deletion_pending`:
  - *The mass-deletion guard.* Two or more definition files of one
    repository missing at once are all held, persisted, until each file is
    back or its resource is deleted in the Console, and the user is told
    once. It counts per repository: the `transformations` repository holds
    `transformations/` and `workflows/`, so one missing file of each is two;
    the `pipelines` repository counts its `.yaml` files (a
    `.credentials.age` is not a second file). A Console save of that kind
    writes held files back, which releases them.
  - *A reference.* A deletion that would leave a dangling reference is
    refused as the API's is, the user is told once per set of dependants,
    and it is tried again on every pass; no converge writes that file back
    meanwhile. The sweep adopts every edit before it tries any deletion
    (workflows, then transformations, then pipelines), so a commit that
    removes `orders.yaml` and the workflow step that runs it goes through in
    one sweep. A save's own converge adopts only its kind, so there such a
    deletion waits for the next sweep.
  - *A save of that resource*, which is newer intent: its converge writes
    the file back, as it overwrites an edit.

  A single missing file goes through at once. A tree listing cannot tell a
  force-push that drops one file from a `git rm`, and that is acceptable:
  a pipeline is only archived (its file coming back restores it with its
  history and load state), a transformation's definition is its file, which
  git history keeps, and anything larger is held. Whether the box's Gitea
  refuses force-pushes to the default branch is not settled yet.
- **A sync adopts before it converges.** Every save's converge
  (`SyncCustomer`, for pipelines, transformations and workflows) first runs
  that kind's adopt pass, deletions included, under the one lock all
  definition writes share, so a save can't write back a file just deleted in
  git, nor overwrite an edit to another resource.
- **Purge** (`PurgePipeline`, workspace administrators only, an archived
  pipeline only) deletes the row for good, run history included, and frees
  the `dlt_name`. It is refused for access tokens. Removing the demo project
  purges its pipelines itself (`DiscardPipeline`), but only those nobody
  edited; an edited one may point at the user's own source by now, and is
  archived like any other.

### Failure alerts: in the app, by email, to a webhook

A failed pipeline, transformation or workflow run is announced in up to three
ways, independently of each other:

| Channel | Where it is configured | Kinds | Needs anything outside the workspace |
|---|---|---|---|
| In-app notification | always on | all three | no |
| Failure webhook | Console → Integrations → Failure webhook, or `alertwebhook.v1.AlertWebhookService` | all three | only the receiver you choose |
| Email through the FairTier API's alert relay | `FAIRTIER_ALERT_RELAY_URL`, set by the hosted chart | pipelines | yes: the FairTier API |

The webhook and the relay are two senders behind one port
(`workspace.FailureAlerter`, fanned out by `workspace.FanOutAlerts` in
`cmd/workspace_api`): each failed run goes to both at once, and a failure of
one does not stop the other. A hosted workspace with a webhook set therefore
gets the email and the webhook; a self-hosted one, without the relay, gets
the webhook alone. Neither replaces the in-app notification.

**Off the request path.** The alerts are sent from a queue
(`workspace.AlertQueue`), not by the request that recorded the failure: a
worker's run report or config poll, and a stuck-run sweep, return as soon as
the failure is recorded, and a receiver that hangs delays only its own
alerts. Four alerts are sent at once, each under a 30-second backstop on top
of its sender's own bound (about 10 seconds). The queue holds 256 alerts;
one past that is dropped and logged. On shutdown, after the servers stop
(up to 10 seconds), the stuck-run sweeps get up to 4 seconds to finish their
pass, the queue is then drained for up to 15 seconds, and telemetry gets 5:
34 seconds in all, more than Kubernetes' default 30-second grace, so the
workspace-gitops chart gives the pod `terminationGracePeriodSeconds: 45`
(and refuses less than 44: the 34 seconds plus 10 of headroom). A
deployment of your own needs at least 44, or the kill at the end of the
grace cuts the drain short.

**Once per run.** A failed run is announced (notification and alerts) once,
by whichever path records the failure first: the worker's report, a
repeated, concurrent or late report of the same run, or a stuck-run sweep
(pipelines, transformations, workflows alike). That path claims the run in
the database with one conditional `UPDATE` (`failure_announced_at`,
migration 000029 for pipeline and transformation runs, 000030 for workflow
runs), and only the caller that stamps it announces, so a sweep followed by
the worker's late report, or two failed reports arriving together, alert
once. A sweep announces a run it has committed even when a shutdown cancels
its pass. A success is announced once per run the same way
(`success_announced_at` on pipeline and transformation runs, migration
000030; workflow successes are not announced), and each outcome is claimed
on its own: a run the sweep failed whose real success then arrives is still
announced as a success.

Reports arrive in no fixed order, so two rules keep the claim honest. A
`pending` or `running` report of a run that is already `success` or `failed`
(a progress report delivered after the final one) is dropped and answered
`OK` (`workspace.ErrRunFinished`): the run never moves back, and the failed
report's claim still finds it failed. And a sweep fails only a run that is
still `running` and still stale when it writes: the pipeline and
transformation sweeps in one conditional `UPDATE`, the workflow sweep by
judging the run again under its row lock and writing it in the same
transaction (`FailStuckWorkflowRun`), so a success reported between the
sweep's read and its write is kept.

The dlt-worker fails its own orphaned `running` rows in this database (all
of them at its startup, and those older than 2 hours on an hourly pass) and
then reports each through `ReportPipelineRun` / `ReportTransformationRun`,
keeping a report it could not deliver to send again (dlt-worker 0.35.0 and
later). The row already reads failed when that report arrives; the report
claims it and announces it like any other failure. A worker that never gets
its report through (it is gone, or its database is a standalone store the
API cannot see) is what the API's own sweeps are for.

**Setting it.** A workspace administrator (§ "Workspace administrators")
saves the address with `SetAlertWebhook` (`expected_version` required, "0"
for the first save) and removes it with `DeleteAlertWebhook`; any member may
read it with `GetAlertWebhook`. The address is treated as a secret, because a
chat webhook's path is its credential: it is encrypted at rest like the other
stored credentials (`alert_webhooks.url`, rewrapped with them), and a read
returns only its origin (`https://hooks.example.com`) and a keyed fingerprint.
No access token may call the service, and no MCP tool reaches it: where the
workspace's failures go is a person's decision. `TestAlertWebhook` (the
Console's **Send test**) sends one `"event": "test"` message to the stored
address and reports what the receiver answered.

**Where it may point.** Only an absolute `http`/`https` URL whose host is a
public name or address, at most 2048 characters, without a fragment: a save
refuses `localhost`, single-label names, `.local`/`.internal`/`.svc` names,
and loopback, private, shared (100.64/10), link-local (including the cloud
metadata address) and unspecified addresses. Each connection is checked again
against the address actually dialled, after name resolution, so a public name
that resolves to a private address is refused at send time too. Ports 22, 2379-2380 and 10249-10260 (the machine's own
services, reachable through its public address) and the 0.0.0.0/8 and NAT64
(64:ff9b::/96) ranges are refused at send time as well. Proxy
variables (`HTTPS_PROXY`) are not used for the webhook, and a redirect is not
followed: point it at the final address.

**Delivery.** One `POST` with `Content-Type: application/json`; each attempt
has 4 seconds, the delivery 10. A failure is retried once, after a second,
only when the receiver may recover (no answer, HTTP 429 or 5xx); a 4xx is not
retried. Nothing is stored for later: a receiver that is down costs that alert. An
error never quotes the address.

**The body** is Slack-compatible: Slack, Mattermost, Rocket.Chat and other
incoming webhooks show `text`; the other fields are for a receiver of your
own. Fields are added, never renamed or removed.

```json
{
  "text": "Pipeline \"Orders\" failed in workspace acme: OperationalError: could not connect to postgres://[redacted]@db.example.com/shop\nhttps://console.example.com/pipelines?pipeline=6f1c…",
  "event": "run.failed",
  "workspace": "acme",
  "kind": "pipeline",
  "id": "6f1c…",
  "name": "orders",
  "display_name": "Orders",
  "run_id": "…",
  "error": "OperationalError: could not connect to postgres://[redacted]@db.example.com/shop",
  "url": "https://console.example.com/pipelines?pipeline=6f1c…",
  "occurred_at": "2026-12-27T08:00:00Z"
}
```

- `event`: `run.failed`, `access_token.expiring` (below), or `test` for a
  Send test (which carries only `text`, `event`, `workspace` and
  `occurred_at`). A receiver that wants only failed runs keeps `run.failed`.
- `kind`: `pipeline`, `transformation` or `workflow`; `id`, `name` (the
  immutable slug) and `display_name` name the resource, `run_id` the run.
- `error`: the run's error with the credentials of any URL in it redacted
  (`scheme://[redacted]@host`), cut to the one line that names the cause and
  at most 1000 characters — the full message stays in the run history. For a
  transformation without a message it is the failed counts; for a workflow,
  the failed step's error.
- `failed_step` (workflows only): `step 2 (pipeline "orders")`.
- `url`: the run history in the Console, from the first `CORS_ALLOWED_ORIGINS`
  entry; absent when that is unset.
- In `text`, `&`, `<` and `>` are escaped as `&amp;`, `&lt;`, `&gt;`, as
  Slack's message format requires.

A workflow alerts once, on its transition into failed; its failed step's own
pipeline or transformation run alerts too, as in the app.

**A workspace-owned token about to expire** (docs/mcp.md § "Tokens the
workspace owns") goes to the same webhook, 14 and 3 days before, once per
token and threshold, beside the administrators' notification in the bell:

```json
{
  "text": "Workspace access token \"github deploy\" (ftw_ab12cd34…) in workspace acme expires in 3 days, on 2027-03-04 09:00 UTC. Whatever uses it, such as a CI job, stops working then: create a replacement, move the job to it and revoke this one.\nhttps://console.example.com/agents",
  "event": "access_token.expiring",
  "workspace": "acme",
  "kind": "access_token",
  "id": "9b2e…",
  "name": "github deploy",
  "token_prefix": "ftw_ab12cd34",
  "expires_at": "2027-03-04T09:00:00Z",
  "url": "https://console.example.com/agents",
  "occurred_at": "2027-03-01T09:00:00Z"
}
```

- `id`, `name` and `token_prefix` name the token as the AI agents page shows
  it; the prefix is its public start, never the secret. `expires_at` is when
  it stops working.
- `url`: the AI agents page, where an administrator makes the replacement;
  absent when `CORS_ALLOWED_ORIGINS` is unset.

### Notifications: who sees which

Every notification has an audience (`notifications.audience`, migration
000037):

| Audience | Who sees it | Raised for |
|---|---|---|
| `members` (the default) | every member, and every client acting for one: an access token, an MCP agent | everything else: runs, mirror passes, snapshots |
| `admins` | workspace administrators signed in as themselves (§ "Workspace administrators") | a workspace-owned token about to expire |

`ListNotifications`, `GetUnreadCount`, `MarkRead`, `MarkAllRead` and the live
`StreamNotifications` all apply it, asking `workspace.LookupRole` like every
administrator-only action: a member neither lists, counts nor marks an
administrators' notification (its id answers `NOT_FOUND`), and a member's
mark-all leaves it unread. A call made with an access token, a person's own or
the workspace's, or through MCP (`list_notifications`) sees the members' ones
only, whoever owns the token: a token has no role. While Casdoor cannot be
asked (`ROLE_UNKNOWN`), an administrator sees the members' ones only, until it
answers; the live stream asks again for each administrators' notification
(through the directory's 30-second cache), so a stream opened during an
outage, or before a promotion or a demotion, follows the current answer. A
deployment with no member directory has no administrators: the reminder then
reaches only the failure webhook. The read state stays the workspace's: one
administrator marking an administrators' notification read marks it read for
the others. The wire is unchanged: a client shows what it is given.

Upgrading from 0.107.x-0.109.x: a token reminder such a release already raised
keeps its row, seen by every member, and the same threshold is not raised or
sent to the webhook again; the next threshold is for administrators. Several
replicas upgraded one by one: until every replica runs 0.110, an older one pushes an
administrators' notification live to every stream it serves (the list and the
count are right); the workspace-gitops chart runs one replica, replaced whole.

### Workspace administrators: who sees an administrator action

A workspace defines one administrative role, its Casdoor's
organization-administrator flag (docs/mcp.md § "Administering access tokens"
says who has it). Every administrator-only RPC (`PurgePipeline`, the
workspace-wide access-token RPCs, the failure webhook's `SetAlertWebhook`,
`DeleteAlertWebhook` and `TestAlertWebhook`, and the catalog service
accounts' `AddUser`, `UpdateUser`, `RemoveUser` and `RotateUserSecret`) asks the workspace's Casdoor through one
lookup, `workspace.LookupRole`, before it acts, and `member.v1.MemberService/WhoAmI`
returns that same lookup's answer, so a client that offers an action only to
`ROLE_ADMIN` offers it exactly to the people the server lets do it:

| `role` | Directory says | Administrator-only RPCs |
|---|---|---|
| `ROLE_ADMIN` | an active member, marked administrator | allowed |
| `ROLE_MEMBER` | an active member, not marked | `PERMISSION_DENIED` |
| `ROLE_NONE` | not an active member (removed, disabled, deleted since signing in) | `PERMISSION_DENIED` |
| `ROLE_UNKNOWN` | could not be asked: `unknown_reason` is `unavailable` (Casdoor did not answer) or `not configured` | `UNAVAILABLE` |

`ROLE_UNKNOWN` is an answer, not an error of the call: a client should keep
an administrator action on offer then rather than lock an administrator out,
since the server decides again on each call. The answer also carries the
caller's subject, display name and email, from Casdoor, or from the
sign-in's own claims when Casdoor does not list them or did not answer.

`MemberService` is served on every workspace, with or without `MCP_ENABLED`
(`ListAccessTokens.can_administer`, the older signal, exists only while the
access-token API is served,
and answers `false` during an outage). It takes a person's sign-in only: a
workspace access token is refused (`PERMISSION_DENIED`), because no
administrator-only RPC accepts one, so a token has no role to ask about. No
MCP tool calls it, for the same reason: an agent cannot take an administrator
action.

### Resource versions: stale updates and deletes are refused

Pipelines, transformations, workflows, connections and warehouses carry a
`version` on the wire (Get, List, and every save's answer; MCP's get and list
tools show it too). It changes on every change to the resource, whoever makes
it and through whatever client: an API or Console save, an MCP tool, a git
edit the adopt pass takes, a connection attached to a pipeline by name, a
reconnect that replaces a connection's credentials, a commit to a box-managed
`.credentials.age` file. Credentials and settings kept only in Postgres count
as much as the definition file does. It does not change on a run, and not on
what a read reports about the repository (`refused_blob_sha`,
`deletion_pending`, `deletion_refused`): those describe the file, not the
resource. Treat it as opaque and compare it for equality only.

Catalog service accounts (`LakekeeperUserService`), the workspace's own OAuth
client (`OAuthClientService`) and a repository's push mirror
(`BoxRepoService.GetPushMirror`) carry one too (below).

Every update and delete takes an `expected_version`:
`UpdatePipeline`, `DeletePipeline`, `PurgePipeline`,
`RestorePipelineVersion`, `SetPipelineEnabled`, `UpdateTransformation`,
`SetTransformationEnabled`, `DeleteTransformation`,
`UpdateWorkflow`, `SetWorkflowEnabled`, `DeleteWorkflow`, `UpdateConnection`,
`DeleteConnection`, `UpdateWarehouse`, `DeleteWarehouse`, `UpdateUser`,
`RemoveUser`, `RotateUserSecret` (required from its first release),
`SetOAuthClient`, `DeleteOAuthClient`, `SetPushMirror`,
`DeletePushMirror`. For the last four, which set a thing that may not be
there, `"0"` means "expect none": a set that must create, a delete that
must find nothing. When the resource has changed since
that version, nothing is written (nothing is committed to git either) and
the call fails with `ABORTED` and a `pipeline.v1.VersionConflict` detail
carrying the current version: read again, redo the change. It is
**required** on every one of them: one without is refused with
`INVALID_ARGUMENT`. Since 0.65.0 on the first thirteen, which every client
of that release sends (the Console since 0.30.0 and the MCP tools, which
read before they write), and since 0.67.0 on the last six too (`UpdateUser`,
`RemoveUser`, `SetOAuthClient`, `DeleteOAuthClient`, `SetPushMirror`,
`DeletePushMirror`), which the Console sends since 0.31.0 and no MCP tool
calls. A rollback of the Console below 0.30.0 needs workspace-api below
0.65.0, and one below 0.31.0 needs it below 0.67.0: the older Console's
saves of those six would be refused, never applied blindly. A delete of
what is already gone stays a success (a pipeline already archived) or
`NOT_FOUND`, never a conflict.
Access tokens have no version: nothing about a token changes after it is
minted, and a revoke is final.

How it is kept (migration `000024`): one Postgres sequence,
`resource_version_seq`, and a `BEFORE UPDATE` trigger per table
(`resource_version_bump`) that takes a new value whenever any column but the
ones the trigger names changes (`version`, `updated_at`, and on pipelines
`credentials_render_pending`, the mirror's to-do mark). The trigger, not the
code, moves it, so no writer can forget to, and a column added later counts
unless it is named there. A workflow's steps move the workflow's version
through a trigger on `workflow_steps`, and a save that keeps the same steps
leaves them, and the version, alone. One sequence for every kind means a
version is never handed out twice, so a resource deleted and made again
under the same name never matches an old read. The check is in the write's
own SQL (`AND version = $n`, or under the row lock a delete already takes),
so it holds against every writer, not only those under the saves hold; the
services check once more before they validate anything. A save that has to
undo its write because the commit to git failed undoes it only over its own
version, so a write that came in between is kept (built on the failed save,
which then stays too, and the next converge commits both), and a file upload or
delete writes the pipeline's files list against the version it read, again
on a conflict. Credentials are
encrypted with a random nonce, so a save that keeps them reuses the stored
ciphertext rather than moving the version for nothing; a key rotation
(§ "Rotating the credential encryption key") re-encrypts them and does move every version once. The
credentials of a pipeline whose `.credentials.age` file is box-managed live
only in git: the adopt pass records that file's blob SHA in
`pipelines.credentials_external_sha` on each new commit, and that is what
moves the version (the first adopt pass after the upgrade records the SHA
of every such file, so those pipelines move once then). A warehouse's version is that of its label row (display
name and credential fingerprint), `0` until it first has one; its storage
is the catalog's and fixed at create, so a change made in the catalog
directly does not move it.

The three kinds whose state is mostly elsewhere (migration `000026`):

- An **OAuth client** pair's version is a column of `customer_oauth_clients`
  with the same trigger; `"0"` while none is stored. Saving the same pair
  again is no change.
- A **push mirror** lives in the box's Gitea, which keeps nothing a version
  could come from, so `push_mirrors` records what `SetPushMirror` set: the
  remote, the username, the password's fingerprint (never the password) and
  a version. The record describes the mirror only while Gitea's mirror has
  the same remote; a mirror set in Gitea directly reads with no username, no
  fingerprint and version `0`. The record is written against the version
  read before Gitea is touched, and put back when Gitea refuses.
- A **catalog service account** has no row here at all: its app and client
  are Casdoor's, its role Lakekeeper's, and neither keeps a revision. Its
  version is derived from its state (id, role, warehouse, client id, and
  the client secret as an HMAC keyed with the workspace's Casdoor admin
  secret, so a version cannot be used to test guesses of a secret), so it
  moves on any change made through any client, a rotated secret included,
  and every account's version moves once when that admin secret is
  rotated.
  An account changed and changed back is at its old version again, which is
  the state the caller read: accepted, since a write against it changes
  what is there now. Since 0.96.0 every account's version moved once (the
  secret joined the derivation): a client holding an older read gets one
  `ABORTED`, reads again and goes on.

Versions are not written into files. A file's own version is its blob SHA,
which `write_repo_file` and git already check, and a server-made number in a
file would turn every save into a file change.

### Complete operations: what a read shows and an update changes

Every resource a client may manage as code (a Terraform or Pulumi provider,
or a script) can be read in full, changed in place for each field that may
change, found by its slug, and written against its version. No field is
settable only from the Console.

**Updates replace, they don't patch.** An update sends the resource's whole
desired state, guarded by `expected_version`; there are no field masks. A
client that manages a resource holds its full state anyway, and the version
turns an overwrite of someone else's change into `ABORTED`. Masks would not
reach inside the JSON of a `source_config` either. Three rules make a
whole-state update safe:

- A **secret** left unset keeps what is stored; a separate flag clears it
  (`clear_credentials`, `clear_git_credentials`). A read never returns one.
- A field added after its message was first released has presence, and
  leaving it unset keeps the stored value, so an older client's update
  never clears it.
- An **immutable** field (a slug, a pipeline's `source_type`, a warehouse's
  storage) must equal the stored value or be left empty; a change is
  refused, never applied. A pipeline that reads another source is a new
  pipeline, with its own tables and load state, as from a file (whose
  adopt pass refuses the change too).

The MCP update tools do the same on the agent's behalf: they read the
resource, merge the agent's fields in, and write with the version they
read.

**A save answers with what a read shows** (since 0.85.0). Every create and
update of a pipeline, transformation, workflow or connection (and
`SetPipelineEnabled`, `SetTransformationEnabled`, `SetWorkflowEnabled`) answers with the resource read back after the write,
still under the saves hold, through the same path a Get takes
(`PipelineService.savedPipeline`, `savedTransformation`, the workflow's
`reload`, `ConnectionService.savedConnection`): the stored `source_config`
as Postgres keeps it, `dlt_name`, `created_at`, the last-run fields and the
file's state in git included. A client may take the answer as the state it
now holds; the round-trip tests (`postgres/save_answer_db_test.go`) compare
each answer with the Get that follows, field by field. A read that fails
after a successful write is an error that says the save was made. Before
0.85.0, pipeline answers echoed the request's `source_config`, and update
answers lacked `dlt_name` (pipelines), `created_at` and the last-run fields.
Warehouses do the same since 0.87.0 (`WarehouseService.savedWarehouse`:
the catalog's storage, the stored label and its version); before, an update
answered with the warehouse read before the write, the change applied in
memory. `RestorePipelineVersion` is an update and answers as one.

**No silent normalisation.** A save stores what it is sent, except where
the field's documentation (proto comment and published schema) says
otherwise:

- **Display names** of every resource are kept exactly as written; empty
  means the default on a create (the slug, a connection's email) and keeps
  the current one on an update. Workflows, connections and warehouses
  trimmed theirs before 0.85.0. Since 0.87.0 a display name cannot start or
  end with whitespace (what Go's `strings.TrimSpace` removes) or be
  whitespace only: kept as written, "Finance" and "Finance " would be two
  names that look like one (and pass the uniqueness check), and "   " one
  that looks empty. The save is refused, never trimmed: `INVALID_ARGUMENT`
  with a `ValidationErrors` violation on `display_name`, for all five kinds
  (`workspace/display_name.go`). The definition files' schemas carry it as a
  `pattern` on `display_name`, and an adopted edit, import or restore of a
  file is held to it, also on the name it keeps from the row when it has no
  `display_name:` line. A name stored before 0.87.0 keeps reading and
  running; the next save that writes it must fix it: any update of a
  pipeline, transformation or workflow (they replace the whole state, so an
  update that sends no display name keeps, and so writes, the stored one), a
  rename of a connection or warehouse (their updates check the name only
  when they send one, so a re-authorization or a credential rotation alone
  keeps it as stored). `SetPipelineEnabled`, `SetTransformationEnabled`
  (since 0.88.0) and `SetWorkflowEnabled` write the flag alone and are not
  held to it, so a resource with such a name can still be turned off and
  on. The Console's workflow and transformation switches (the
  transformation one from the Console release that pins 0.88.0) and the MCP
  `update_pipeline` / `update_workflow` with `enabled` alone use them (an
  agent may turn one off, never on). A display name an import is waiting to give a transformation
  or workflow once its holder is gone, recorded before 0.87.0 from a padded
  `display_name:`, is dropped instead of applied.
- **`write_disposition`** empty is stored as `append` on every write path:
  an API create or update, a file's adopt, import or restore
  (`defaultWriteDisposition`). Before 0.85.0 an update stored it empty, and
  so did a file without the line; such rows read empty until their next
  save, and a file adopted without the line is rendered with it.
- **Schedules** lose the spaces and tabs around them (the schema's pattern
  accepts them).
- A pipeline's `source_config` is JSON as Postgres stores it (`jsonb`: key
  order and spacing are its own), and a `sql_database` one gets
  `"backend": "pyarrow"` when new and keeps the stored backend on an update
  that names none.

**Secrets in reads.** A read shows, for each stored secret, a
**fingerprint** in its place: `source_credentials_fingerprint` (pipeline),
`git_credentials_fingerprint` (transformation), `credentials_fingerprint`
(connection), `storage_credential_fingerprint` (warehouse),
`client_secret_fingerprint` (OAuth client), `remote_password_fingerprint`
(push mirror). Equal fingerprints mean equal stored values within one
workspace, and that is all they mean: a client compares them to tell a
rotation or someone else's edit from no change. They are an HMAC keyed with
`CREDENTIAL_ENCRYPTION_KEY`, cut to 128 bits, so a fingerprint read
offline is no oracle for guessing a short password; without the key there is
none (an empty field). Someone who may write can still guess online: save a
guessed secret into a resource of their own of the same kind and compare
the fingerprints, one save (and one audit event) per guess. They are not the audit trail's fingerprints of what a request
sent, which use their own domain and are not comparable. A box-managed
pipeline credential (a `.credentials.age` file pushed to git) is
fingerprinted by its blob SHA. Pipeline and transformation lists read no
credentials, so `has_credentials`, `has_git_credentials` and their
fingerprints are set by Get and by the answers of the saves only;
connections list them too.

Per resource, what this adds:

- **Pipelines**: the read shows `dlt_name` and the connection by id and slug
  (`connection_id`, `connection_slug`). Create and update take
  `connection_slug` to attach a connection by name, as a file does; not
  together with `source_credentials` or `clear_credentials`.
- **Pipelines and transformations**: create takes an optional `enabled`
  (absent means enabled, as before), so a client can create one paused
  instead of disabling it with a second write, between which a scheduled
  pipeline could already run. One an agent creates starts disabled either
  way. Workflows already had it.
- **Workflows**: a step may name its target by `ref_slug` instead of
  `ref_id`; given both, they must name the same one.
- **Connections**: `UpdateConnection` with `google_grant_id` re-authorizes
  the connection in place, keeping its id (and every pipeline on it): the
  grant from a new Google sign-in replaces its credentials, the display name
  and the version are checked first, and a grant for an account another
  connection holds is refused (`ALREADY_EXISTS`). Another account no other
  connection holds is allowed: the connection follows whoever signed in.
- **Warehouses**: § "Warehouse names" (the storage read, the credential
  rotation, `DeleteWarehouse`).
- **Catalog service accounts**: `GetUser` (by id or name), `UpdateUser`
  (role and warehouse in place; the client and its secret stay), the
  account's `client_id` and `version` in every read, `expected_version` on
  `RemoveUser`. A person's act only, never an access token's, like the rest
  of the service, and since 0.98.0 an administrator's. See § "Catalog service accounts" below for the name rule
  and `RotateUserSecret`.

### Catalog service accounts

A service account is a Casdoor application (`lk-<workspace slug>-<name>`,
`client_credentials` only, tagged `dcr` and `workspace:<workspace slug>`)
plus a Lakekeeper principal
(`oidc~admin/<app name>`) holding one role on one warehouse. Casdoor is the
identity provider that issues its client id and secret, and the tokens
Lakekeeper accepts. Service accounts live only there: they are not
workspace files, so there is no git form to validate.

**Which applications are accounts.** The workspace's Casdoor organization
also holds the box's own client-credentials applications (DuckFlight's, the
worker's, Rill's, ...). An application is one of the workspace's service
accounts when it is in the workspace's organization, carries the tag
`workspace:<workspace slug>` and no other workspace's, and is named
`lk-<workspace slug>-<name>` with a non-empty name. `ListUsers` and `GetUser`
show those alone (since 0.99.0; before, `ListUsers` showed every
client-credentials application with its client id), and every change
refuses anything else with `NOT_FOUND`, after the administrator check. One
predicate (`isDataPlatformApp`) decides both; a change reads the account
through it before it writes, `RemoveUser` too, with or without an
`expected_version`.

The name alone is not the boundary, for two reasons (since 0.100.0; until
then it was):

- **A slug may contain `-`.** For workspace `acme` the namespace `lk-acme-`
  also holds `lk-acme-x-bob`, workspace `acme-x`'s account for Bob. Where
  several workspaces share one Casdoor organization (a fully-managed form),
  a name prefix would let `acme` read, rotate and remove `acme-x`'s accounts.
  The tag says whose an application is; the name only has to be unique.
- **Casdoor deletes an application by its owner, name and organization,
  and looks at nothing else** (checked against 4.29.0): no tag, so within
  one organization the delete takes whatever has that name. `RemoveUser`
  deletes only an application `isDataPlatformApp` accepted (the only other
  delete is `AddUser`'s cleanup of the application it has just created).

Names are still global in Casdoor (owner `admin`), so `acme`'s `AddUser`
of `x-bob` is refused while `acme-x` has a `bob`: a name is taken, never
overwritten. No name may contain `-org-`: Casdoor 4.29 reads
`<a>-org-<b>` as application `a` shared into organization `b`
(`util.GetSharedOrgFromApp`), so a get by such a name answers another
application, and `AddUser`'s read-back of its new client would have handed
out that other application's pair. `AddUser` refuses such a name with
`INVALID_ARGUMENT`, an application named so is no account, and the adapter
neither reads, updates nor creates one; every read-back must show the name
asked for (an `AddApp` whose read-back shows another application fails and
deletes nothing, since what answers under the name may be anyone's). A workspace whose slug has `org` as a
hyphen-separated word (`org`, `my-org`, `a-org-b`) therefore cannot have
service accounts at all: every one of its names contains `-org-`, and
`AddUser` says so (and workspace-api warns at start; it still starts, since
nothing else depends on the slug's words). A name Casdoor already holds,
this workspace's or another's, is `ALREADY_EXISTS` (since 0.102.0; before,
Casdoor's unique key reached the caller as an internal error carrying the
database's text): `AddUser` reads the name after a failed add and answers
the same whoever holds it, naming nobody. Accounts made between 0.11.0 and 0.100.0 carry only `dcr` (older ones no
tag at all): on start,
workspace-api tags each application in its own organization and namespace
that carries no `workspace:` tag yet, writing only the `tags` column (the
key and the tags, `dcr` kept, under the account-writes lock, idempotent),
and retries each minute until one pass succeeds; an application tagged for
another workspace is never claimed. That converge is for a Casdoor that
serves one workspace, which is every box today: on a Casdoor that several
workspaces share, an untagged `lk-acme-x-…` is claimed by whichever of
`acme` and `acme-x` tags it first (the tags are judged again on the read
just before the write, so it never gets both), so a shared Casdoor must hold
only accounts made by 0.100.0 or later. Until a pass has tagged them, an
older box's accounts are not listed and refuse changes with `NOT_FOUND`;
their credentials keep working throughout (the audience list and the
catalog grants do not go through the tag). The lifetime pass runs after the
tag pass on every attempt, also when one account cannot be tagged.

**Confinement.** Accounts made before 0.11.0 carry no tag at all, not
even `dcr`, and an application with neither `dcr` nor Casdoor's `cimd` is
`app/<name>` to Casdoor: on 4.29 an administrator of its organization,
which on a box is the workspace's (its users above all), on 3.x of the
whole Casdoor. Its client pair, handed to whoever holds the account, could
list and add the workspace's people (checked against 4.29.0; tagged `dcr`
the same pair is refused both and still gets its token). Since 0.102.0 the
startup pass, between the tag pass and the lifetime pass, adds `dcr` to
each of the workspace's accounts (`isDataPlatformApp`, so after the tag
pass has claimed it) that lacks it, writing only the `tags` column, under
the account-writes lock, judged again on the read just before the write
(its one workspace tag still this workspace's); idempotent, and retried
with the others. The client, the secret and the version stay, so nothing
that holds the pair changes. Casdoor 4.29 also reads an application's
other tags as a sign-in allowlist for people; a client-credentials
application signs nobody in, so the tag limits nothing.

**Names.** `AddUser` takes a DNS-1123 label: lowercase letters, digits and
hyphens, starting and ending with a letter or digit, at most 63 characters,
and short enough that the application name fits Casdoor's 100 (the error
names the limit for the workspace). Anything else is `INVALID_ARGUMENT` with
a `ValidationErrors` violation on `name`, before Casdoor is touched. The
Console checks the same rule before it sends. Accounts added before 0.96.0
keep whatever name they have; they read, update and remove as before.

**Rotating the secret.** `RotateUserSecret(user_id, expected_version)`
replaces the client secret in place: workspace-api generates it (32 random
bytes, hex), writes only the application's `clientSecret` column in Casdoor
(the update names that column and, since 0.99.0, sends only the
application's key and the secret: Casdoor 4.29 stores every other non-empty
field a body carries, so the application as read would undo a change another
replica or the Casdoor UI made meanwhile), reads it back to confirm, and
answers the account with the new secret, once. The id, the client id, the
role and the warehouse stay, so the audience list and every grant are
untouched; the version moves.

- **No overlap.** Casdoor keeps one secret per application, so the old one
  stops working the moment the new one is stored. Swap it in the tool that
  uses it right after the rotation.
- **Tokens already issued stay valid until they expire**, at most an hour
  (§ "Token lifetime" below): Lakekeeper checks a token's signature, not
  Casdoor. A leaked secret is closed by a rotation; a leaked *token* stops
  working when it expires, or at once when the account is removed (its
  principal and grants go with it).
- **Audit.** One `credential` event, `lakekeeper_user.rotate_secret`, with
  the account's id and the version before and after. The secret is never in
  it: the response's `client_secret` is `[debug_redact = true]` and the trail
  reads only a response's resource id and version.
- If the call fails after Casdoor stored the new secret (the answer lost on
  the way), the account holds a secret nobody saw: rotate again.
- **Who may.** A workspace administrator, as for every change below.

**Who may change them.** Since 0.98.0 `AddUser`, `UpdateUser`, `RemoveUser`
and `RotateUserSecret` are administrator-only (§ "Workspace administrators":
the same `LookupRole` as the access-token administrator RPCs, so the Console
offers them exactly to `ROLE_ADMIN`). A member is refused with
`PERMISSION_DENIED` and an outage of the member directory with
`UNAVAILABLE`, before Casdoor or Lakekeeper is touched and before the service
validates the role or name (the handler's required-field checks come
first). Each of them hands its caller credentials or a grant: an
`admin`-role account's secret is administration of the catalog, so a member
who could make or rotate one could make themselves its administrator.
`ListUsers` and `GetUser` stay open to every member and never carry a
secret. No access token reaches any of them (the service is on the refused
side of `accessTokenRPCs` and its handlers call `refuseAccessToken`), and no
MCP tool does, so neither a script nor an agent can mint catalog
credentials.

**Token lifetime.** A service account's application issues access tokens
that live one hour (`core.ServiceAccountTokenHours`, Casdoor's
`expireInHours`); the client-credentials answer carries `expires_in` and no
refresh token. Accounts made before 0.98.0 issued seven-day tokens: on start,
workspace-api sets every service account whose lifetime is anything else to
one hour (after the tag and confinement converges above, so an old account
gets all three in one pass), and retries each minute until one pass succeeds.
The update names that column and sends only the application's key and the
lifetime: Casdoor 4.29 also stores every other field a body carries, so the
application as read would write back a secret a concurrent rotation had just
replaced. The secret, client, role and version stay. Tokens issued before keep their own expiry,
so the seven-day window closes a week after the first start of 0.98.0.

The holder fetches a new token when one expires. The clients that take a
client id and secret for an Iceberg REST catalog do that themselves: the
Iceberg Java client (Spark, Trino, Flink) refreshes before expiry; PyIceberg
retries a call refused with 401 with a new token, and its `oauth2` auth
manager also refreshes before expiry; DuckDB's `iceberg` extension refreshes
before expiry and on a 401 in builds since February 2026 (duckdb-iceberg
#723), while an older build keeps the token it fetched when the secret was
made, so a session open longer than an hour must re-create the secret (or
`ATTACH` again). A tool handed a bare access token instead of the client pair
cannot refresh it: give it the pair. Nothing on the workspace itself uses
these accounts (DuckFlight, dbt, Rill and the worker have clients of their
own).
- **OAuth client**: `version`, `client_secret_fingerprint`, and
  `expected_version` on Set and Delete.
- **Push mirror**: `remote_username`, `remote_password_fingerprint`,
  `version`, `expected_version` on Set and Delete, and `SetPushMirror`
  answers with the mirror.
- **Access tokens** stay as they are: nothing about a token changes after
  it is minted, a revoke is final, and minting one takes a person's sign-in,
  so they are not managed as code.
- **File uploads** (`UploadFile`, `DeleteUploadedFile`) are data, not
  configuration: they merge the pipeline's file list against the version
  they read, and retry, so they take no `expected_version`.

### The audit trail

Every change to the workspace's configuration made through workspace-api is
an event in the workspace's own Postgres (`audit_events`), whoever makes it
and through whatever client: the Console, the API with an access token, MCP,
and git edits the workspace adopts. Each event says who (a person, a
workspace-owned token, git, or the workspace itself), through which client
and credential (a sign-in, an access token by its prefix and name, an OAuth
client; never a secret), what (the action, the resource's kind, slug and uid,
the version before and after, the request fields that were sent), whether it
went through (`ok`, `denied`, `invalid`, `conflict`, `failed`; an error's
Connect code, never its text), and the commits it made. It is read with
`audit.v1.AuditService` (`ListAuditEvents`, `GetAuditEvent`) and MCP's
`list_changes` tool.

What is covered, and how:

- **Every ConnectRPC change**, by an interceptor after authentication.
  Each RPC is classified in `server/audit.go` (`auditRPCs`): a change, a
  credential change (tokens, catalog users, the push mirror, the OAuth
  client), or not recorded (reads, a person's read marks, the worker's
  RPCs, drafts). A test walks every route of the public mux and fails on one
  nobody classified, and an RPC missing from the table is recorded as an
  `unclassified` change rather than not at all. `ExecuteQuery` is recorded
  when the statement is not read-only, as its kind (`insert`, `create`, …
  from a fixed list, else `other`) and size.
- **The plain-HTTP changes**, in their handlers: a file-drop upload and the
  Google sign-in callback that stores a grant.
- **Every commit.** The workspace writes git through one wrapper, which
  appends a trailer to each commit message:
  ```
  FairTier-Event: <event id>
  FairTier-Via: <client>, <credential>
  ```
  and lists the commit on that event. A create's commit of the file it
  saves is its own, and the event learns the derived name from it. A commit to another file than the
  request's own resource (a converge re-rendering a workflow after a
  pipeline's save, the demo project's files) is a `system` child event with
  the request's event as `parent_id`. A sweep's or the startup converge's
  commits, and the hourly transformation-schemas pass's
  (`converge.schemas`), are `system` events of their own. The pass's one-off
  import of the namespaces dbt made itself is one
  `transformation.import_schemas` event per transformation, a child of the
  pass, and the converge that writes its file runs under it: that commit is
  listed on the event, and any other file the converge writes is a child of
  it. A message line that looks like a trailer, or starts with
  `---`, is indented so it can't pass for one. Anyone with push access can
  write a trailer into a commit of their own, so a trailer is verified, not
  trusted: `GetAuditEvent` with `commit_sha` (the full sha; an abbreviation
  never matches) is `NOT_FOUND` unless that event made or adopted the commit.
- **Git edits the workspace takes in** (an edited, added, moved, restored or
  removed definition file): a `system` event by `git` (`git.adopt`,
  `git.import`, `git.restore`, `git.move`, `git.delete`,
  `git.credentials_external`) listing the commits git made to the file since
  the workspace's own last one (at most 20) and the newest one's author as
  `claimed_author`. A refused edit or a held deletion is one event
  (`git.refused`, `git.import_refused`, `git.delete_held`) when it is first
  reported. The newest commit's author is recorded as `claimed_author`:
  what the commit says, which anyone with push access can write. Beside it,
  `pusher` is the Gitea account that pushed that commit, as the workspace's
  own Gitea reports it, and `pusher_source` says how (below); both are empty
  when no push of it is known.

  **Who pushed.** The workspace keeps a signed push webhook on each of its
  repositories (`rill` while Rill is enabled, `transformations`,
  `pipelines`), made by its own Gitea user, an admin collaborator of those
  repositories and not a site admin. Each repository's webhook delivers to
  its own address, `POST /webhooks/gitea/push/{repo}` under
  `WORKSPACE_GITEA_WEBHOOK_URL` (the route's base, for example
  `http://workspace-api:8080/webhooks/gitea/push`), signed with a secret
  generated by this process and kept only in its database
  (`git_push_webhooks`, encrypted with `CREDENTIAL_ENCRYPTION_KEY`). The
  repository in the path picks the secret, and a delivery whose
  `X-Gitea-Signature` (HMAC-SHA256 of the raw body) does not match it is
  refused before any of the body is parsed or Gitea is asked anything; a
  signed body that names another repository than the path is refused too.
  Gitea never shows a hook's secret again and its edit API cannot change one,
  so the record keeps the hook's id: a hook at the address the record does
  not name is deleted and a new one made, and every
  `GIT_PUSH_WEBHOOK_ENSURE_INTERVAL` a deleted hook is made again and a
  disabled one enabled (`push_webhook.create`, `push_webhook.replace`
  system events). A hook at the route's base itself is 0.101's, one
  address for every repository, which is no longer served: it is replaced
  the same way.

  A repository admin can still change the hook's secret on its settings
  page, which the workspace cannot see; every delivery is then refused.
  Each refusal is counted in the `workspace.git_push.deliveries` metric
  (`outcome` `refused`, by repository), and five in a row with no signed
  delivery between are one `push_webhook.signature_refused` system event
  (outcome `denied`) and get the repository's hook replaced with a new
  secret at once, each at most once an hour per repository
  (`workspace.git_push.hook_replacements`). The pushes refused meanwhile are
  filled in from the activity feed at the next delivery (below). The count
  is in memory: an unsigned request writes nothing, and anyone who can reach
  the route can cost a workspace at most one such event and one new hook an
  hour per repository. Gitea refuses deliveries to in-cluster hosts unless
  `[security] ALLOWED_HOST_LIST` admits the address (`[webhook]
  ALLOWED_HOST_LIST` is the deprecated spelling; the default, `external`,
  refuses a private address).

  Each delivery is stored in `git_pushes`, one row per commit the push
  brought to its ref, with the pusher's Gitea id and login
  (`pusher_source` `webhook`). The commits are listed through the commits
  API (reachable from `after`, not from `before`), not taken from the
  payload, whose `commits` list is cut to `[ui] FEED_MAX_COMMIT_NUM` (5 by
  default). A new branch or tag (`before` all zeros) brought what the
  default branch does not have (`not` the default branch), never the
  history under it (a failed lookup of the default branch is asked again
  before a walk past it that failed is given up). The default branch made
  anew brought what the ref's last tip did not have (`not` the tip its
  last push recorded, kept past the retention sweep, so a recreated branch
  is not credited with its pruned history); with no tip known, or the tip
  gone from git, it is walked from `after` until a commit an earlier push
  brought, and so is a new branch of a repository whose default branch
  does not exist yet (Gitea makes the first branch pushed to an empty
  repository its default). At most 1000 commits a push are listed.
  Each ref's last push is kept beside the rows (`git_push_heads`) and every
  delivery is compared with it: the same push again (Gitea's Resend) is
  stored once (the same range by another account, after an undo whose
  delivery was missed, is no Resend: each head keeps who pushed it); a
  push repeated after it was undone (A→B, B→A, A→B) adds no
  row, since its commits already have one, but is a push of its own (below)
  and the ref's last push; a delivery whose `after` the last push already
  has (a late one, or an old one sent again after its rows were pruned)
  only replaces feed rows of the same push and moves nothing. When Gitea
  fails that comparison the delivery fails (taken as new, a late delivery
  could move the ref's head back) and the push is filled in from the feed
  at the next delivery to the ref, like any failed one (a failed first push
  of a new ref is not: there is no head to compare with); only a head whose commit Gitea says is gone (a missed force-push,
  then git's gc) lets the push be taken as new. Gitea does not retry a failed delivery,
  so a delivery whose `before` is not the last push's `after`, and which
  brings what that push did not have, shows pushes were missed. Their commits are listed too and attributed from the
  repository's activity feed (`GET /repos/{owner}/{repo}/activities/feeds`,
  `commit_repo` entries, `act_user`; `pusher_source` `feed`). For a caller
  that is not site admin the feed leaves out every user who keeps their
  activity private (`hide_activity`) or whose profile is private: such a
  commit is stored with no pusher, unverified. The feed is a gap filler,
  never the record: on its own, such a user would vanish. Pushes missed
  before the first delivery to a ref, or to a ref that never gets another,
  are not seen, and a gap whose listing fails (Gitea unreachable) is logged
  and lost: the delivery is still stored. A signed delivery that arrives
  after its push was filled in from the feed is preferred over the feed's
  rows (and replaces them when they carry the same range). Pushes missed
  between two deliveries that leave the ref where the first left it (B→A
  and A→B both missed) are not seen.

  **Every push.** `git_pushes` keeps one row per commit and range, so a
  push repeated after it was undone has no row there, and its unique key
  cannot change (its migrations are forward-only). Every push the workspace
  takes in is also one row of `git_push_events`: each signed delivery
  (not a Resend of the ref's last push), and each push a gap filled in from
  the feed (one per feed entry, and one for the commits the feed did not
  attribute), with its ref, range, pusher, source, delivery id and the time
  it was received. A commit's pushes are the events whose range has a row
  of the commit: A→B by alice, B→A by bob and A→B again by carol list both
  alice and carol for B's commits. A late signed delivery is an event of
  its own, never an update: it supersedes the newest feed event of its
  range that names no account or the same one (which is then not read),
  and replaces only such feed rows, so a feed entry of another account's
  push of the same range keeps its account. A replay of a push the same
  account's signed event already records, or of one whose range has no
  stored rows (pruned, or a gap filled in over a wider range), adds none. The retention sweep keeps a row as long as an event
  of its range is kept, so a later repeat still names its commits. The pushes 0.101.x to 0.103.x
  recorded are events too (the migration makes one per push from
  `git_pushes`); the repeats they did not record are not.

  The pusher records are kept as long as the change events
  (`AUDIT_RETENTION_DAYS`); the last push of each ref is not pruned.
  `git_pushes` and `git_push_events` are append-only like `audit_events`
  (below): a trigger refuses every delete outside the retention sweep, and
  every update of `git_push_events`, and of `git_pushes` all but a signed
  delivery's replacement of a feed row's pusher.

  The event row keeps a pusher only when it is final, a signed delivery of
  the push to the default branch; any other (a branch's push, a feed entry,
  none yet) can still be replaced by a delivery that is late or filled in at
  the next one, so the trail's readers (`ListAuditEvents`, `GetAuditEvent`,
  `list_changes`) fill it in from `git_pushes` as it is when they read. A
  pusher is the account that pushed the commit to the default branch when
  there is such a push (a merge pushed by someone else names them, not the
  branch's author), the earliest such. Beside it the readers list every
  push of the commit (`pushes`: pusher, source, ref, time received; oldest
  first, at most 20, the newest, `pushes_truncated` past that), read from
  `git_push_events` whenever the trail is read, also for an event whose
  pusher is final, since a later push of the commit may still come. Not used: a **server-side git hook**
  (`GITEA_PUSHER_NAME`), which needs site admin and `DISABLE_GIT_HOOKS=false`,
  which lets hook editors run code on the server. The ensure and the
  receiver assume one process serves the workspace (the chart runs one
  replica); two would replace each other's hooks.
- **MCP tool calls** (docs/mcp.md § Audit): a write tool is a change event;
  a read tool is an `access` event. `access` events are MCP tool calls by an
  agent's credential only: they record that the call was made, never what it
  returned, and they are not a record of who read what data (the Console's
  and the API's reads are not recorded).

A change is recorded in two phases. The event is written as `pending` before
anything changes, and when that write fails the change is refused with
`UNAVAILABLE` ("the audit log is unavailable; nothing was changed"); only a
database error refuses, never what a client sent (headers are cut to size
and stripped of control and invisible characters, an address that does not
parse is not stored). It is completed afterwards, with the outcome, the
version after and the commits; an event still `pending` after 15 minutes
(the process died, or the completion could not be written) becomes
`unknown`: the change may have happened, and the resource's version, or git
for a file, says whether. A git edit whose event cannot be written is not
taken in, and the next sweep tries again.

What is never recorded: a value of a request beyond the resource's identity
and the version expected. A secret field (`[debug_redact = true]` in the
protos; a test fails on a field that looks secret and is not marked) is its
name and, with `CREDENTIAL_ENCRYPTION_KEY` set, an HMAC fingerprint under that
key, which tells "the same secret again" apart from "a new one" within this
workspace and nothing more; without the key, only that it was sent. SQL is
its kind and size. An uploaded file is the pipeline it went to. No engine or
upstream error text is stored. A test fills every field of every recorded
request with a sentinel, fails the handler with the sentinel in its error,
and checks that none of it lands in the trail.

Who sees what: a workspace administrator (Casdoor's `isAdmin`) sees every
event. Any other member sees the `change` and `system` events and their own,
the events of their tokens included; an access token with `workspace:manage`
sees the `change` and `system` events and its own (a `workspace:inspect`
token cannot read the trail). `list_changes` lists
`change` and `system` events only.

**What it does not cover.** The guarantee is about changes made through
workspace-api. Writes on the data plane are not configuration changes and
are not in it: SQL through DuckFlight directly, tables written through the
catalog by a pipeline, dbt or your own Iceberg client (Lakekeeper's own audit
log is the place for those, a later item). Nor is anything done around the
API by whoever operates the machine: `kubectl`, `psql`, a git push straight to
the repository (seen when the workspace adopts it, with the account that
pushed when the push webhook saw it), or moving the
machine to another release. On a managed workspace that is FairTier staff;
on your own, that is you.

The table is append-only: a trigger refuses every delete outside the
retention sweep (`SET LOCAL fairtier.audit_prune = 'on'`) and every update
but the completion of a pending row. Retention is `AUDIT_RETENTION_DAYS`,
`AUDIT_ACCESS_RETENTION_DAYS` and `AUDIT_MAX_ROWS`; a backup of the database
carries the trail with it, so size backups for it (roughly a kilobyte an
event).

### Stored credentials and where a source points

A pipeline's source credentials are write-only: no API returns them, and a save,
a connection test or a file edited in the repository that leaves them blank
keeps the stored ones. They are kept only while the source still sends them to
the same place, so that whoever may edit a pipeline cannot aim its password at
a server of their own. A change to these fields needs the credentials entered
again:

| Source | Fields |
| --- | --- |
| `rest_api` | its secrets are bound to the origins they were entered for; see [docs/pipeline-sources.md](./docs/pipeline-sources.md#credentials) |
| `filesystem` | `bucket_url` |
| `duckdb` | `attach`, the extensions and the tables' queries: a query can send what the engine holds (a DuckDB `secret`, the attached database) to a URL of its own |
| `file_upload` | none to edit: the worker gets it as `filesystem` with the workspace's storage keys, bound to the pipeline's own upload prefix |
| `sql_database` | with `host` in the config: `host`, `port`, `database`, `username` and `sslmode`; with a whole `connection_string` credential, none, since the host is in it |
| `google_sheets` | none: there is only one |

Credentials this service cannot read (a `.credentials.age` file managed in the
repository) count as present: a repository edit that moves one of these fields
is refused, even when it re-encrypts the file too; make that change in the
Console. The refusal keeps this service's copy of the pipeline, while the
pipeline worker runs the definitions in its own checkout, so the worker holds
the same line. The destination of the saved definition is derived (never
stored) and served twice: inside a `filesystem`, `duckdb` or (with `host`)
`sql_database` credential as
`destination`, in the poll and in the rendered `.credentials.age` file, and as
`credential_destination` in the poll record, also when the poll serves no
credentials (`POLL_SOURCE_CREDENTIALS` off); for a source type without a
binding that is `{"source_type": "<saved type>"}`. The worker refuses to run the
credentials with a definition that points elsewhere than either:

```json
{"access_key_id": "…", "secret_access_key": "…", "endpoint_url": "…",
 "destination": {"source_type": "filesystem", "bucket_url": "s3://bucket/prefix/"}}
{"attach_params": {…}, "secret": {…},
 "destination": {"source_type": "duckdb", "attach": "host={host} …",
                 "extensions": ["mysql"], "queries": ["", "SELECT …"]}}
```

`queries` has one entry per table, `""` for a table with the default query. The
saved definition is the one the credentials were entered for, since every
change to it that keeps them passes the check above; a request that carries
`destination` is refused. The poll's copy is what checks a credential file
that has no binding of its own: one rendered before 0.50.0, one this service
cannot read, or an older one pushed back from the repository's history. A
pipeline the import pass created from a file in the repository has no saved
destination anyone entered credentials for, so the poll serves none for it
(`destination_unverified`, migration 000014) until credentials are entered for
it in the Console; the worker then runs it only with a credential file that
carries its own binding. Rows that existed before 0.50.0 count as verified.
On startup, after its first adopt pass, the service renders the pipelines
repository once, so a credential file it rendered before 0.50.0 gets its
binding without waiting for a save. It skips a workspace whose adopt pass
failed, so edits not yet taken in are not overwritten; a repo edit the pass
refused is overwritten by the restart, as by the next save. The shapes are pinned by a fixture both
sides test against: `workspace/testdata/credential_binding/cases.json` (the
rendered file and the binding per case; regenerate with
`UPDATE_BINDING_FIXTURE=1 go test ./workspace/ -run TestCredentialBindingFixture`),
which dlt-worker vendors and parses with its own YAML reader. The renderer
double-quotes the strings that reader would misread (a multi-line string that
starts with whitespace, `=`, `<<`), which used to make the worker skip the file. A
filesystem `file_glob` (top-level or a table's) must stay inside `bucket_url`:
no leading `/`, no `..` segment, no URL, because the worker joins it onto the
bucket and a leading `/` replaces it. The worker's side, and what it does when
neither destination is known, is dlt-worker's `credential_binding.py` (its
README, "Where a credential may go").

A transformation's stored git credentials are kept only while `repo_url`
stays on the same host.

The pipeline worker fetches what a source names from inside the workspace, so
a `rest_api` URL (`client.base_url`, an OAuth `access_token_url`) and an
`http(s)` `filesystem` `bucket_url` must name a public host: not an IP inside
private, loopback, link-local or shared address space, not a single-label or
`.svc`, `.local`, `.internal` name, and not a numeric spelling of an address.
A `bucket_url` is one of `s3`, `s3a`, `r2`, `gs`, `gcs`, `az`, `abfs`, `abfss`,
`http` or `https`; never `file://` or a path. A transformation's `repo_url` is
empty (the workspace's own transformations repository) or `https://`. These
are save-time checks on the text; a public name that resolves to a private
address is for the worker's egress policy to stop.

### The sql_database backend

A `sql_database` pipeline's `source_config.backend` says how the pipeline
worker reads rows: `pyarrow` (as Arrow, several times faster) or `sqlalchemy`.
Anything else, an empty string included, is refused on save. An absent or
`null` backend means `sqlalchemy`, permanently: a table keeps the column types
its first backend gave it, so what "absent" means can never move under an
existing pipeline. A pipeline **created** through this API (the Console, the
MCP `create_pipeline` tool, a drafted pipeline) without a backend is stored
with `pyarrow`. An update whose `source_config` names no backend (absent or
`null`) keeps the stored one: the server usually chose it rather than the
person, so re-sending a config without it must not switch the reader. This is the one exception to an update
replacing the whole configuration. An explicit value, `sqlalchemy` included,
switches it; a pipeline stored without a backend stays without one, and a
version restored from history without one keeps the current one. A pipeline
adopted from a file in the `pipelines` repository keeps what the file says:
removing `backend` there means `sqlalchemy`. Besides `backend`, a
`sql_database` config takes `tables`, `tables_config` (each entry a `name`
and an optional `incremental: {cursor_path, initial_value?}`) and
`chunk_size`, and since 0.65.0 refuses any other key (a `primary_key` or
`merge_key` in `tables_config` was stored before and never read by the
worker). The worker reads the
field from dlt-worker 0.27.0, which also loads a table across a switch in
either direction; an older worker ignores it and reads with `sqlalchemy`.

### The sql_database connection

A `sql_database` pipeline names its database one of two ways, never both:

- **In the definition** (since 0.80.0): `host` and `username`
  (required together; the others need `host`), `port` (5432 when absent),
  `database` (the user's default when absent) and `sslmode` (libpq's:
  `disable` … `verify-full`) in `source_config`, so they are in the pipeline
  file like any other setting, and the credentials are `{"password": "…"}`
  and nothing else. `host` is one host name or IP address: no libpq host
  list, port or socket path. The password is bound to those five fields
  (an absent port binds as 0, so writing `port: 5432` in counts as a
  change): a change to any of them, in the Console, the API or the
  repository, needs the password again.
- **As a whole credential**: no connection field in `source_config`, and the
  credentials are `{"connection_string": "postgresql://user:password@host:5432/db?sslmode=…"}`,
  as before. Nothing is bound: the host is inside the encrypted string.

A `password` without `host`, or a `connection_string` (even an empty one)
beside `host`, is refused, so what a run connects to is never a choice
between the two.

What the worker does with it, from dlt-worker 0.37.0 (an older worker reads
only `connection_string`, so a pipeline in the new form fails there without
connecting anywhere; publish that worker before saving one):

- it builds the URL from the fields with escaping (SQLAlchemy's
  `URL.create`), never by joining strings, and with `host` set never reads a
  `connection_string`;
- it checks the binding only when `host` is in the definition, against the
  one in the credentials (`destination`) and the one the poll serves, and
  refuses a run with neither, as for `filesystem`; a definition without
  `host` has no binding to check.

### The duckdb source's query

A `duckdb` pipeline runs SQL the pipeline's author wrote, in the pipeline
worker, against a database it reaches with the author's credentials. Three
things stand around that query:

- **Here, at save:** a query whose first word writes (`INSERT`, `COPY`,
  `ATTACH`, `SET`, ...) is refused. It is early feedback, not a check that
  could be trusted on its own.
- **In the worker, before anything runs:** DuckDB parses the query and the
  worker refuses everything but one read, including a `WITH` clause that
  writes and the functions that write or run SQL from a string. Nothing
  connects before that. Then the extensions are loaded, the source is
  attached read-only, the worker's own storage keys are cleared from DuckDB,
  and DuckDB is locked: no local file but its own spill, no other
  extension, no setting a query could change back. The network stays open:
  an `http(s)://` read reaches whatever the worker can reach.
- **The database user.** The checks above are lists of what is known to
  write today; an extension release can add a function the lists don't know
  yet. The one thing that keeps the source unchanged whatever the query does
  is a database user that can only read. Give a pipeline such a user,
  granted only what it should load, and treat the checks as a guard in
  front of it.

### Observability

Set `OTEL_EXPORTER_OTLP_ENDPOINT` to an OTLP/gRPC collector and the service
exports traces and metrics; leave it unset and it produces neither, at no cost.
The rest of the standard `OTEL_*` environment applies as usual —
`OTEL_EXPORTER_OTLP_INSECURE` for a plaintext collector, the
`_TRACES_`/`_METRICS_` variants to split the signals, and
`OTEL_RESOURCE_ATTRIBUTES` to add your own dimensions (`deployment.environment`,
the host) that this service knows nothing about.

HTTP metrics include request and response body sizes. To choose a different set,
set `OTEL_GO_X_HTTP_METRICS_OPTIN` and `OTEL_GO_X_HTTP_METRIC_ATTRIBUTES_OPTIN`
yourself; the service only fills them in when they are unset. Query strings of
incoming requests are never recorded, because sign-in redirects carry codes there.
Server metrics leave out `server.address` and `server.port` on purpose: they come
from the Host header, so any client could create new series. Spans have both.

Traces cover an API call end to end: the RPC or HTTP request, the git converge
it triggers, and every outbound call under it — the workspace's git host, the
object store, the query engine, the model provider. Two background sweeps
(orphaned pipeline runs, adopting out-of-band repo edits) start traces of their
own, since nothing requests them.

Metrics come in three groups:

- **The libraries'**: RPC and HTTP server/client duration and size, plus Go
  runtime memory, goroutines, and GC.
- **The workspace plane's**, all prefixed `workspace.`: pipeline,
  transformation and workflow runs by status with their durations (and a
  pipeline's rows loaded), runs the stuck sweeps ended (a workflow run by the
  status the sweep gave it, failed or cancelled), repo converge duration and commits, how the adopt
  pass classified out-of-band edits, notifications raised and streams open,
  uploads accepted, AI drafts by outcome, and the push webhooks' deliveries
  by repository and outcome (`refused` is a signature that did not match)
  with the hooks replaced for it.
- **The database pool's** (`db.client.connection.*`), which is what shows a box
  that is slow because everything is queueing for a connection.

Customer data is deliberately absent from all of it. Prompts, model output, SQL
text, credentials and uploaded filenames never reach a span — identifiers,
sizes, counts and outcomes do.

### Rotating the credential encryption key

Stored credentials carry the id of the key they were encrypted under
(`enc:<key id>:…`), which is what makes a rotation finishable rather than
merely startable — you can ask the database whether anything is still under the
old key instead of hoping.

1. **Add the new key, keep the old one readable.** Set
   `CREDENTIAL_ENCRYPTION_KEY` to the new key and
   `CREDENTIAL_ENCRYPTION_KEYS_PREVIOUS` to the old one, then restart. Existing
   rows still decrypt; new writes go under the new key.
2. **Rewrap.** Set `CREDENTIAL_ENCRYPTION_REWRAP=on` and restart. Startup
   re-encrypts everything under the new key and logs how many rows it moved.
   It is idempotent, so it is safe to leave on. The sweep runs while other
   replicas are serving, so each row is written back with a compare-and-swap on
   the ciphertext it read: a credential saved in the meantime is left alone and
   not counted, rather than reverted to a re-encryption of the older value.
3. **Retire the old key.** Only once nothing is left under it — the audit is a
   plain query, because the id is in the value:

   ```sql
   SELECT count(*) FROM pipelines
   WHERE source_credentials LIKE 'enc:%'
     AND source_credentials NOT LIKE 'enc:<new key id>:%';
   ```

   The service logs its `key_id` at startup, and `postgres.AuditStaleCiphertext`
   runs that check across *every* text column in the schema — including any this
   project forgot to list — which is the check worth trusting before a key is
   destroyed.

One caveat, in the other direction: a value written under the new envelope
cannot be read by a release older than this one. Rolling back after step 1
leaves rows written in the meantime unreadable until you roll forward again;
rolling back after step 2 leaves *all* of them unreadable. Nothing is lost
either way — the key still opens them — but the old binary cannot parse the
envelope.

### Changing the box's age key or storage keys

The `.credentials.age` files are encrypted to `BOX_AGE_PUBLIC_KEY`, and a
file-upload pipeline's carries the workspace's storage keys. Both reach the
service as its environment, so a change of either is a restart, and the
restart renders every credential file again: the startup converge
(`AdoptSweeper.ConvergeOnStart`) compares each file's render fingerprint,
which covers the recipient and the plaintext, and encrypts every file whose
key or content changed to the new key. A converge that cannot run at the first
sweep (Gitea not up yet) runs at a later one, so nothing waits for a save. Two
kinds of file are not rewritten: one committed by hand (its credentials are
box-managed, see § "Stored credentials and where a source points"; save the
pipeline's credentials in the Console to take it back), and a pipeline whose
credentials are entered in the Console carrying storage keys of its own,
which only a person can change. Old versions stay in git history.
`postgres/credential_rerender_db_test.go` holds this to real rows.

### Rolling back across a migration

Startup migrates the database up, and a binary refuses to start on a
database migrated past the newest migration it embeds: golang-migrate cannot
find the recorded version among its files and the service exits with
`no migration found for version N`. Rolling back to an older release
therefore means running the newer releases' **down** migrations first, newest
first, with the newer release's `postgres/migrations/` directory (for
example with the golang-migrate CLI: `migrate -path postgres/migrations
-database "$PG_DSN" down <count>`), then starting the older binary.

0.110.0 (notifications get an audience, and the reminder before a
workspace-owned token expires is for administrators only and goes to the
failure webhook too; § "Notifications: who sees which") adds
`000037_notification_audience`: rolling back to 0.109.x is one down migration,
then the older binary. The down deletes the administrators' notifications
first, since the older release shows every row to every member and these name a
workspace-owned token's prefix, then drops the column; the members' ones stay.
The older release raises its own reminder again at its next pass, to every
member and without the prefix. A binary-only rollback refuses to start
(`no migration found for version 37`).

0.104.0 (every push is a row of its own, `git_push_events`, and the trail's
readers list every pusher of a commit; § "The audit trail") adds
`000036_git_push_events`: rolling back to 0.103.x is one down migration,
then the older binary. The down keeps `git_push_events`, its rows and its
append-only trigger (the trail's evidence, like `audit_events`); the older
release never reads or prunes it, and lists only a commit's first pusher.
Going up again makes an event for each push stored meanwhile, except the
repeats 0.103.x did not record.

0.103.0 (the push webhooks' hardening: one address per repository, checked
before the body is read; repeated signature failures replace the hook;
`git_pushes` append-only; each ref's last push kept; § "The audit trail")
adds `000035_git_pushes_append_only`: rolling back to 0.102.x is one down
migration, then the older binary. The down drops the trigger that keeps
`git_pushes` append-only (0.101.x and 0.102.x prune it without the setting the trigger
asks for) and `git_push_heads`, and keeps every row and the webhook records. The older
ensure, at its start, finds the recorded hooks at an address that is not
its own, deletes them and makes its own at the base; going up again does
the same the other way and fills `git_push_heads` from each ref's newest
row. Pushes delivered while neither matches are filled from the activity
feed at the next delivery.

0.101.0 (who pushed: the push webhooks, `pusher` in the audit detail;
§ "The audit trail") adds `000034_git_pushes`: rolling back to 0.100.x is one
down migration, then the older binary. The down drops `git_push_webhooks`
(the hooks' ids and secrets) and keeps `git_pushes` and its rows, the trail's
evidence, like `audit_events`; the older release never reads it. The hooks
stay in Gitea and get 404s from the older release; going up again finds them
unrecorded, deletes them and makes new ones, and the pushes made in between
are filled from the activity feed at the next delivery to each branch.

0.95.0 (an unheeded workflow cancel leaves the running step's own pipeline
or transformation run running, its cancel requested, instead of ending it;
the stuck sweep times a step by its run's `max_attempts`; docs/workflows.md
§ "Cancelling a run") adds `000033_run_cancel_requested`: rolling back to
0.94.x is one down migration, then the older binary. The down drops
`pipeline_runs.cancel_requested_at` and `transformation_runs.cancel_requested_at`
and nothing else: a run that carried a request and is still `running` stays
`running`, and if its worker never reports, the older release's stuck sweep
ends it `failed` and announces it, as 0.93 did. Runs 0.95 already ended
`cancelled` stay so.

0.94.0 (workflow Phase 2 follow-ups: the MCP tool `cancel_workflow_run`,
a step run's `max_attempts`, a workflow's `last_run_id` and
`last_run_cancel_requested_at`; docs/workflows.md) adds
`000032_workflow_step_max_attempts`: rolling back to 0.93.x is one down
migration, then the older binary. The down drops the step runs'
`max_attempts` (the allowance each run had) and nothing else; a dlt-worker
that sends it is answered as before, the older API ignoring the field. A run
the newer sweep cancelled, with its step's run, stays cancelled.

0.93.0 (workflow Phase 2: cancel a run, a step's retries and
`on_failure`, `GetPipelineRun` / `GetTransformationRun`; docs/workflows.md)
adds `000031_workflow_cancel_retries`: rolling back to 0.92.x is one down
migration, then the older binary. The down keeps a cancelled workflow,
step, pipeline or transformation run as `failed` (marked announced, so
nothing notifies) and drops every step's `retries`, `retry_delay_seconds`
and `on_failure`, the step runs' `attempt` and the runs' cancel marks; a
`workflows/*.yaml` that carries one of those keys is then refused by the
older reader until the key is removed. A run still being cancelled stays
`running`: the older release ignores the cancel, so its worker finishes it,
or its sweep fails it (announced) if the worker is gone. The console and dlt-worker that use
it can roll back on their own.

0.92.0 (a schedule refused with the validator's reason; a refused move
counted by the mass-deletion guard but never held) adds no migration:
rolling back to 0.91.x is the older binary alone. A row a 0.92.0 guard left refused for a move stays
refused under the older binary, which a second missing file can again turn
into a hold.

Which schema a database is at is `HealthService/Check`'s `schema_version`
(0.91.0 and later), read from `schema_migrations`; it is absent when unknown
(no answer from the database, or a migration that failed part-way), and
absent never means safe; the schema
a release migrates to is the number of the newest file in its
`postgres/migrations/`. A schema version above that number is a rollback that
needs the down migrations (or a restore from a backup taken before the newer
release first started) before the older binary will start. A release plane
that moves machines can read the first on the machine and refuse a move that
would cross the second.

0.89.0 (access tokens served without MCP, `ACCESS_TOKENS_ENABLED` and
`capabilities.access_tokens`; the maintenance run report refused to the
worker's application) adds no migration: rolling back to 0.88.x is the older
binary alone. That binary ignores `ACCESS_TOKENS_ENABLED`, so on a workspace
with MCP off it serves no token API and refuses every token again (the tokens
stay in the database and work again on the way back up); with MCP on nothing
changes. A Console 0.43.0 or later reading the older binary's bootstrap
document finds no `access_tokens` and falls back to `capabilities.mcp`, as the
older binary serves tokens exactly then. The older binary also takes the
worker's maintenance report again, logged as deprecated.

0.84.0 (workflow failures and every success announced once per run)
adds migration 000030, which adds the nullable `failure_announced_at` to
`workflow_runs` and `success_announced_at` to `pipeline_runs` and
`transformation_runs`, and marks the runs already failed (workflows) or
succeeded (pipelines, transformations) as announced. Its down migration
drops the three columns and nothing else. Rolling back to 0.82.x or 0.83.x is
that one down migration, then the older binary, which again announces a
workflow failure by the run's previous status (two failed reports arriving
together may both alert) and a success on every success report. 0.83.0 adds
no migration. 0.85.0 (saves answer with the stored resource) adds none either,
nor does 0.87.0 (display names without surrounding whitespace; warehouse
writes answer with the stored warehouse).

0.82.0 (failure alerts once per run, sent off the request path; the
pipeline stuck-run sweep announces) adds migration 000029, which adds the
nullable `failure_announced_at` to `pipeline_runs` and `transformation_runs`
and marks the runs already failed as announced. Its down migration drops the
two columns and nothing else. Rolling back is that one down migration, then
the older binary, which announces a failure on every failed report again, as
before, and whose pipeline stuck-run sweep fails runs in SQL alone again:
a run that sweep fails raises no notification and no alert.

0.81.0 (the failure webhook: `AlertWebhookService`, and
failed runs of all three kinds POSTed to it) adds migration 000028, which
creates `alert_webhooks` and nothing else. Its down migration drops that
table: the stored address is lost, nothing refers to it, and an
administrator can set it again after going up. Rolling back is that one down
migration, then the older binary, which sends no webhook and, on a hosted
workspace, keeps the relay's email exactly as before. A Console that asks an
older binary gets `unimplemented` and hides the card.

0.75.0 (rate limits on access tokens and OAuth grants, in memory; the
worker's maintenance report logged as deprecated) adds no migration: rolling
back to 0.74.0 is the older binary alone, which limits nothing and ignores
the `ACCESS_TOKEN_RATE_*` env.

0.74.0 (`member.v1.MemberService/WhoAmI`: the signed-in person's identity
and role, served whether or not MCP is) adds no migration: rolling back to
0.73.0 is the older binary alone. A Console that asks an older binary gets
`unimplemented` and falls back to `ListAccessTokens.can_administer`.

0.73.0 (the internal port admits the maintenance job's own Casdoor
application to its run report alone) adds no migration: rolling back to
0.72.0 is the older binary alone. An older binary takes the worker's
application only, so a job already reporting with a client of its own gets
`PERMISSION_DENIED` from it and keeps its reports for a while (see the job's
README); its catalog work is unaffected.

0.72.0 (the maintenance job's run reports: `MaintenanceReportService` on the
internal port, `maintenance_runs`, and the newest five runs in the machine
status with their attention lines) adds migration 000027, which creates
`maintenance_runs` and nothing else. Its down migration drops that table:
only the reports are lost, nothing refers to them, and the job sends a new
one every night. Rolling back to 0.71.0 is that one down migration, then the
older binary. A job that keeps reporting to an older binary gets
`unimplemented` and keeps its reports for a while (see the job's README).

0.71.0 (the machine status: `MachineService.GetMachineStatus` and MCP
`machine_status`, read only, plus its lines in `workspace_status`) adds no
migration: rolling back to 0.70.2 is the older binary alone. The chart's
`workspace-api` ServiceAccount and its read grants can stay; an older binary
does not use them.

0.70.2 (an agent's updates that leave a pipeline, workflow or
transformation enabled read its file on the default branch too, and an
agent's workflow run checks every step's target, row and file) adds no
migration: rolling back to 0.70.1 is the older binary alone.

0.70.1 (an agent's triggers read the resource's file on the default branch
too, so a disable a person pushed is not run past before the sweep; refusals
say why a current file counts as disabled; a proposal's pull request is
found on any page Gitea serves and only into the default branch) adds no
migration: rolling back to 0.70.0 is the older binary alone, and reopens
that window (an agent's trigger runs once more on the row alone).

0.70.0 (the agent rule closes its gaps: an agent's change to the dbt or
Rill project is a proposal on a `proposal/<name>` branch with a Gitea pull
request; transformation files are held to the rule like workflow files; the
file guards also read the file a pending push left, and an agent's triggers
take the saves hold) adds no migration: rolling back to 0.69.0 is the older
binary alone, and lets agents commit dbt and Rill files to the default branch
again. Proposal branches and their pull requests stay in Gitea, harmless:
nothing reads them, and a person can still merge or close them. The audit
events' new `branch` field is extra JSON that 0.69.0 ignores.

0.69.0 (an agent starts no data flow: through `/mcp`, pipelines and
workflows are created disabled, and an agent may not enable or run a
disabled one) adds no migration: rolling back to 0.68.1 or 0.67.x is the
older binary alone, and gives agents those routes back. Pipelines and
workflows an agent created on 0.69.0 stay disabled until a person enables
them. 0.68.1 was not deployed anywhere before 0.69.0 either.

0.68.1 and 0.68.0 add no migration: rolling back to 0.67.x is the older
binary alone (the MCP repo tools lose the `pipelines` repo again; files
written through them stay ordinary definition files). 0.68.0 was never
deployed anywhere: 0.68.1 replaces it, adding that a pipeline file written
through the repo tools starts no data flow (docs/mcp.md § "A pipeline as a
file"), so do not roll back to 0.68.0.

0.67.0 (no `oauth.connection_id` copy in the credentials) adds no
migration, but **roll back to 0.66.x only, never straight to 0.65.x or
earlier.** A pipeline 0.67.0 created or saved has its connection in
`pipelines.connection_id` alone, and 0.65.x's startup sync sets that column
from the copy, clearing it: every such Google pipeline (`google_sheets`,
`duckdb` with `gdrive`) would be detached and its runs would fail. 0.66.x
reads the column, and its start writes the copy back into every row; start
it once, and from there 0.65.x is the binary alone. Going up again from
0.66.x needs nothing: the next save of each pipeline strips the copy (its
version moves once; credentials a client once stored in another JSON
layout re-render their `.credentials.age` once).

0.66.0 (the pipeline's connection column is the source of truth) adds no
migration: rolling back to 0.65.x or 0.64.x is the older binary alone, since
0.66.0 still writes the credentials' `oauth.connection_id` copy on every
save, where those releases read the connection. 0.66.0 is itself the release
to roll back to from one that stops writing the copy: it reads the
connection from the column only, its startup sync never clears a column
whose copy is missing (0.65.x's and earlier ones' do, detaching every
pipeline whose credentials have no copy), and at start it writes the copy
back into every row that lacks it. So from a release without the copy,
roll back to 0.66.x first and let it start once; from there 0.65.x is the
binary alone again. A release after it must clear the copy whenever it
clears the column (a detach), since 0.66.x fills an empty column from a
copy naming a connection the workspace has. A pipeline whose copy names a
connection deleted mid-save renders its `.credentials.age` without the
stale reference once, on the way up.

0.65.0 (definition file schemas) adds no migration: rolling back to 0.64.x is
the older binary alone. Its startup converge renders every file without the
`yaml-language-server` line (one commit per file, as the way up made), it
reads every file 0.65.0 wrote, and it leaves `.fairtier/schemas/` where it is,
unread. It takes again what 0.65.0 refuses (unknown keys, `id:`, `name:`,
names in another form) and checks no `expected_version` that is missing.

Down migrations drop what the up migrations added, data included, with one
exception: `000025` (the audit trail, the release after 0.62.0) keeps its
table on the way down, so a rollback never loses the record of what was
done. `down 1` only lowers the recorded version; the older release ignores
the table, its changes go unrecorded while it runs, and going up again
finds the table and the events in it as they were. Every later migration of
`audit_events` must be additive in the same way. The release after 0.63.0
adds `000026` (complete operations): `down 1` drops the push mirror records,
the OAuth client versions and the warehouses' credential fingerprints, and
nothing an older release reads. The mirrors themselves are Gitea's and
stay; going up again reads them at version `0` until the next
`SetPushMirror`, and the warehouses show no fingerprint until their next
rotation. The
release after 0.60.1 adds two. `000023` (durable mirror marks) drops a display
name an imported transformation or workflow still waits for (it keeps its
name as its display name) and the mark of a pipeline whose credential file an
attached connection has not reached (the older release's startup converge
renders it). The release after 0.61.0 adds `000024` (resource versions):
`down 1` drops the versions and the triggers and loses nothing of a
resource; the older release checks no `expected_version` (it ignores the
field). It keeps the sequence, so going up again numbers every row afresh
from where it left off: a version a client kept from before can only
conflict, and the client reads again. `000022` (connection and warehouse names) drops the warehouse
display names and gives each connection its display name back as its name;
the older release's startup converge renders every file's `connection:` line
from it again, and a needs-connection pipeline that names its connection by
slug keeps that slug, which the older release looks up as a name. Rolling
back to 0.60.x is `down 2`. 0.60.0
adds one, `000021` (the pipeline's connection column): rolling back to
0.59.0 is `down 1`, then the older binary. It drops the column and loses
nothing once 0.66.x has started on the database (from 0.67.0 or later, roll
back to 0.66.x first, above): 0.66.x and earlier kept the credentials'
`oauth.connection_id` in step with the column, and that is where an older
release reads it. The down migration's own comment predates 0.67.0. An archived pipeline whose
connection was deleted keeps the name as its `unresolved_connection`
(`000020`'s column). Going up again refills the column at start. Release B
for transformations and workflows (also 0.60.0) needs nothing more. 0.59.0's
startup converge renders pipelines only, so the transformation and workflow
files keep release B's shape until a save of that resource (any target's
save, for workflows) writes them back with `id:`, `name:` and the trigger's
id; meanwhile it reads them (no `id:`, `display_name:`, the trigger by name),
as every release since 0.55.0 does, and takes them for its own renders, so
nothing is adopted or notified. What a rollback does not undo: a file moved
in git while B ran became a new resource with a new uid, and the old one,
its run history with it, stays deleted. `000020`
(connection names) restores the per-type unique key and keeps the names it
gave duplicates (`<name> (<type> <id>)`; none exist while `google` is the only
type), and drops `unresolved_connection`: a pipeline imported as needs
connection keeps running from its `.credentials.age` file, and its file loses
the `connection:` line. The files themselves need nothing: the older release's
startup converge renders every file it owns back into its own shape (`id:`
and `name: <display name>`, no `connection:`), and it reads a file written in
this shape (no `id:`, `display_name:`, `connection:` ignored) as long as it is
0.51.0 or later. `000018`
(transformation and workflow names) rolls back like `000015`: the display
names become the names again, and a transformation or workflow renamed after
it, or one whose file a migration-time slug moved, moves its file once on the
older release (workflow steps follow, as they follow any rename there).
`000017` (pipeline archive) deletes every archived pipeline with its run history, as
the older release's delete would have. `000016`
(access token owners) first revokes every token the workspace owns, reason
`admin`: the older release would otherwise run each as its creator's
personal token. Mint them again after rolling forward. `000015`
(pipeline names) rolls back cleanly: the display name becomes the name again
and the files, which it never moved, are rendered at the paths the older
release derives from it. A pipeline renamed after `000015`, or one whose file
a migration-time slug moved, moves its file once more on the older release
(see the dlt-worker's notes on file moves). `000013`
(the pipelines' dlt names) is safe to roll back only before any pipeline was
created or renamed after it: the older release renders files without
`dlt_name`, so the worker runs such a pipeline under its display name, with no
load state; migrating up again would keep that new name. From a
release without workflows the steps are `000009` (held workflow deletions:
every hold is released, so a workflow whose file is still missing is deleted
by the next sweep of the release that has the guard again — restore the files
before rolling back), `000008` (workflow file render bookkeeping), `000007` (workspace access tokens: every `ftw_…` token stops
working) and `000006` (workflows, their runs and step runs: the run history
is gone; the definitions survive as `workflows/*.yaml` in the repository and
are adopted again after rolling forward). Take a database backup first.

## Development

```bash
make build   # go build ./...
make test    # go test ./...
make lint    # golangci-lint run
make proto   # regenerate the Go stubs after editing proto/*.proto
```

Generated protobuf code is committed and CI never runs codegen. Regenerating
needs `buf`, `protoc-gen-go`, and `protoc-gen-connect-go` on your `PATH`.

## License

[Apache License 2.0](./LICENSE).
