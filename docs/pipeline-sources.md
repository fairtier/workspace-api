# Pipeline sources: the rest_api format

A pipeline's `source_config` (non-secret, stored in plain JSON and rendered into
`pipelines/<slug>.yaml`) and `source_credentials` (encrypted, rendered into
`pipelines/<slug>.credentials.age`) are opaque JSON on the wire. Each source
type gives them a shape. This document owns the shape of the **`rest_api`**
source, the one with the most to get right; the other types are validated in
`workspace/pipeline_schema.go`, and their schemas, with this one inlined, are
in the published pipeline file schema (`schemas/pipeline.schema.json`,
README § "Definition file schemas").

Three repositories read this format and must agree on it:

- **workspace-api** (here) validates it on every path that stores or tests a
  pipeline, and binds the secrets to the hosts they were entered for;
- **dlt-worker** validates it again before a run, resolves the secret
  references and hands the result to dlt's `rest_api_source`;
- **console** writes it, from a guided form or as raw JSON.

## The shape: a dlt `RESTAPIConfig`

`source_config` **is** a [dlt `RESTAPIConfig`](https://dlthub.com/docs/dlt-ecosystem/verified-sources/rest_api/basic)
(dlt 1.34, `dlt/sources/rest_api/typing.py`), with credentials replaced by
references. The top level holds exactly `client` (required), `resources`
(required, at least one) and `resource_defaults` (optional); anything else is
refused. A `resources[]` entry is an endpoint resource object, or a bare
string — dlt's shorthand for a resource whose name is its path.

```json
{
  "client": {
    "base_url": "https://api.example.com/v1/",
    "auth": {"type": "api_key", "name": "X-API-Key", "location": "header", "api_key": {"$secret": "api_key"}},
    "paginator": {"type": "cursor", "cursor_path": "data[-1].id", "cursor_param": "starting_after"}
  },
  "resources": [
    {"name": "orders", "primary_key": "id", "endpoint": {"path": "orders", "data_selector": "data"}},
    {"name": "order_items", "write_disposition": "append",
     "endpoint": {"path": "orders/{resources.orders.id}/items"}}
  ]
}
```

Everything dlt offers in that type is available — auth types, paginators,
`params` with `resolve` and `incremental` bindings, `{resources.<name>.<field>}`
placeholders for child resources, `data_selector`, `response_actions`,
`resource_defaults` — except what is listed under [Refused](#refused).

### Secret references

A credential never appears in `source_config`. In its place goes a reference:

```json
{"$secret": "api_key"}
```

an object with exactly the one key `$secret`, whose value is a name matching
`^[A-Za-z_][A-Za-z0-9_]{0,63}$`. The value behind the name lives in the
pipeline's credentials (below). The worker replaces each reference with its
value after validation, immediately before handing the config to dlt.

A reference may stand wherever dlt takes a string, **except** in
`client.base_url`, a resource `name`, `endpoint.path`, `data_selector`, any
paginator field, `primary_key` and `write_disposition`: those decide where a
request goes and what is stored, and are checked before any secret is
resolved. Inside the free-form `params`, `headers` and `json` objects a
reference may be any value.

dlt's own `{name}` string placeholders are **not** a way to inject secrets:
they collide with dlt's path interpolation (`{resources.orders.id}`).

**Forced references.** In these places a plain string is refused with
`… must be a {"$secret": "<name>"} reference`, so a token cannot be pasted
into the (unencrypted, git-rendered) config by accident:

- the secret field of every auth type, at `client.auth` and at an endpoint's
  `auth`: bearer `token`; api_key `api_key`; http_basic `password`;
  oauth2_client_credentials `client_secret` and `access_token`;
- any header or query param (`client.headers`, and `headers` / `params` of
  every endpoint and of `resource_defaults`) whose **name**, case
  insensitively, is `authorization`, `proxy-authorization` or `cookie`;
  contains `key`, `token`, `secret` or `password`; or has `auth` as a name
  part of its own (parts split on `-`, `_`, `.` and at a lower-to-upper
  case boundary, and spelled with no such boundary inside: `X-Auth`,
  `x_auth_token`, `authKey`, `AUTH`, but not `author`, `authority`, `OAuth`,
  `oauth_callback` or `aUth`). The rule is the schema's `patternProperties`
  key, and the drafter uses the same expression. A header or param name with
  a control character (`Cookie\n`) is refused outright. A param whose value is a dlt binding
  (`{"type": "resolve" | "incremental", …}`) is not a secret and stays allowed
  under such a name.

A bare-string auth (`"auth": "bearer"`) is refused: it carries no credential.

**AI drafts never carry a value.** A person may paste a token into the
drafting prompt, and the model may copy it (or invent a placeholder) into the
draft. Before a draft leaves workspace-api (`workspace/pipeline_assist_secrets.go`):

- every value in a forced-reference position (a string, or a number or any
  other literal) becomes a reference named after its field or header
  (`token`, `x_api_key`; a name the model already used for something else gets
  `_2`). An `Authorization`, `Proxy-Authorization` or `Cookie` header's
  reference holds the whole header value, scheme included, and the notes say so;
- a value that looks pasted in the prompt (after a word such as `token:`,
  `api key=`, `Bearer`, or in a URL query parameter whose name ends in `key`,
  `token`, `secret`, `password` or `signature`, or is `appid`/`auth`; a value
  that is a snake_case identifier such as `next_page_token` is left alone, and
  without `:` or `=` the value needs a digit, mixed case or a symbol; a known token
  shape such as `sk_live_…`, `ghp_…` or a JWT; a URL's password), and any literal the model
  put into a forced position, is cut from every other string of the draft: a
  header or param value holding one becomes a reference as a whole, anywhere
  else (`base_url`, a path, the notes, the name) the value is removed and the
  field named. A literal shorter than six characters is cut only from the
  notes, name and refusal reason, as a whole word;
- the notes say which secrets to enter in the credentials field.

The value itself is never stored, logged or shown. For source types other than
`rest_api` the values are only cut out, and the notes point to the credentials
field: there is no reference to put in their place. A value pasted without any
of those markers (a bare token after the word "key") is not recognised.
Credential words and query parameter names are matched in camelCase too
(`apiToken:`, `?clientSecret=`). After `:` or `=` a value is taken when it
has a digit, an upper-case letter after the first or a symbol, or is a plain
word of ten or more letters, so `api key: example` and `token: Optional` cut
nothing (but `password: placeholder` does).

Known limits, not handled: a value containing `,`, `;`, `&`, `#` or a space
is recognised only up to that character; a value the model re-encodes
(URL-encoded, or base64 it computes itself, as for a Basic header) does not
match the pasted one; a value used as a JSON key is not cut.

**Other source types.** Every source type but `rest_api` refuses a
credential-named key anywhere in `source_config` (`workspace/source_config_credentials.go`):
those configs take no references, and the file is rendered into git in
clear, so the value belongs in `source_credentials`. A name is split into
parts at every character that is not a letter or digit, at lower-to-upper
case boundaries and after an acronym (`AWSAccessKeyId` is `aws`, `access`,
`key`, `id`), and trailing digits are dropped from each part (`password2`);
it is refused when a part is `password`, `passwd`, `pwd`,
`passphrase`, `secret(s)`, `token(s)`, `credential(s)`, `authorization`,
`auth`, `oauth`, `cookie(s)`, `apikey` or `dsn`, when a `key` part follows
`api`, `access`, `secret`, `private`, `client`, `service`, `account`,
`signing`, `encryption`, `master`, `auth`, `app`, `ssh` or `hmac`, or when
`connection` is followed by `string`, `uri` or `url` (`connection_string`,
`connectionURI`). `primary_key`, `merge_key`,
`cursor_path` and the other keys these configs use are not credentials. The
drafter deletes such keys from a draft of those types and names them in the
notes.

### Refused

| What | Why |
| --- | --- |
| any top-level key other than `client`, `resources`, `resource_defaults` | the config is exactly a `RESTAPIConfig` |
| `processing_steps` (anywhere) | dlt's callables have no JSON form, and a step can rewrite rows past every check here |
| `client.session`, `auth.session` | a `requests.Session` is a Python object, not configuration |
| `table_format`, `file_format` | FairTier stores every table as Iceberg |
| `resource_defaults.write_disposition` | injected from the pipeline's own setting, see [Write disposition](#write-disposition) |
| a callable `response_actions[].action` | in JSON an action may only be a string |
| the `json_response` paginator | deprecated in dlt; use `json_link` |
| merge strategies other than `upsert` and `insert-only` | dlt excludes `cdc` for this destination, and `delete-insert` / `scd2` are not supported on Iceberg |

### Checks beyond the schema

Both workspace-api and the worker also check, in code:

- every resource that ends up **merging** has a `primary_key`, its own or
  `resource_defaults.primary_key`;
- resource names are unique (a bare string's name is the string);
- every `{"type": "resolve", "resource": X}` param and every
  `{resources.X.field}` placeholder in an endpoint path names a resource of
  the same config;
- `client.base_url` and every `access_token_url` are absolute `http://` or
  `https://` URLs with no surrounding whitespace and no user or password in
  them; an endpoint's own `access_token_url` is on the origin of `base_url`
  or of `client.auth.access_token_url`;
- (workspace-api only) those URLs name a public host, not an address inside
  the workspace's own network: no private, loopback, link-local or shared
  IP, no single-label, `.svc`, `.local` or `.internal` name, no numeric
  spelling of an address (README, "Stored credentials and where a source
  points");
- every path dlt will request — a bare-string resource, a resource's name
  (dlt requests it when there is no path), the endpoint shorthand string,
  `endpoint.path` and `resource_defaults.endpoint.path` — has no control
  characters and no whitespace at either end, and when Python's `urlsplit`
  finds a scheme in it (any scheme: that is how dlt decides a path is
  absolute) it is an `http(s)` URL on the origin of `client.base_url`, with no
  user or password.

The scheme rule is strict on purpose, and it catches paths with a colon
before the first slash: `users:search` parses as scheme `users`, so it is
refused (dlt would treat it as an absolute URL and request it as is). Write
`/users:search`: a leading slash leaves no scheme, and dlt joins it to
`base_url` like any other path. The same goes for a bare-string resource or
a resource name used as the path.

A refusal comes back as `InvalidArgument` with one `FieldViolation` whose
`field` is the dotted path of the offending value, with `[i]` for list
indices — `resources[0].primary_key`, `client.auth.token`,
`resources[1].endpoint.params.order.resource`. Messages are built from the
schema and never repeat the offending value or a URL, so a token typed into
the wrong field (or into a URL's query) does not come back in an error, a log
line or a notification.

## Write disposition

A pipeline's own `write_disposition` (`append` | `replace` | `merge`) and
`merge_strategy` (`""` | `upsert` | `insert-only`) are not part of
`source_config`. The worker **injects** them as
`resource_defaults.write_disposition` — `"append"`, `"replace"`, `"merge"`, or
`{"disposition": "merge", "strategy": "upsert"}` when a strategy is set — so
they apply to every resource. That is why `source_config` may not set
`resource_defaults.write_disposition` itself.

A resource's own `write_disposition`, in dlt's string or dict form, overrides
the pipeline's for that resource (the merge strategy limited as above). The
primary-key check runs on each resource's effective disposition after this
injection, which is why the save path validates `source_config` together with
the pipeline's `write_disposition` and `merge_strategy`.

For `rest_api` the worker does not pass a `write_disposition` to
`pipeline.run()` — that would override every resource — and runs its nested
merge guard only for the resources that actually merge. Other source types
keep passing the pipeline's disposition to the run.

## Credentials

```json
{"secrets": {"api_key": "s3cr3t"}, "origins": ["https://api.example.com"]}
```

stored in the pipeline's existing encrypted credentials blob (and its
`.credentials.age` file).

- **`secrets`** maps each referenced name to its value, a string.
- **`origins`** is written by workspace-api alone, at save time: the sorted set
  of origins the secrets were entered for — the origin of `client.base_url`,
  plus that of `client.auth.access_token_url` when there is one. An
  endpoint's own OAuth `access_token_url` (a resource's or
  `resource_defaults`') must be on one of those two origins, so it adds
  none. An origin is
  lowercase `scheme://host[:port]` with the default port (80/443) left out.

### What a save does

Every path that stores or tests a `rest_api` pipeline — create, update, a
restore, the connection test, the adoption of a repo edit and the import of a
repo file — runs the same function (`resolveSourceCredentials` in
`workspace/restapi_credentials.go`):

1. A request carries `{"secrets": {...}}` with **only the names the person
   typed**; empty or omitted credentials mean "keep what is stored". A
   request carrying `origins` is refused, and so is the old format (a
   top-level `api_key`, `auth` or `headers`: `credentials must be
   {"secrets": {"<name>": "<value>"}}`).
2. The entered secrets are merged into the stored ones **per name**.
3. Names the config no longer references are **pruned**.
4. Every referenced name must have a value; the error names the missing one
   (`field` `secrets.<name>`).
5. **Origin binding.** If the config would send secrets to an origin that is
   not in the stored `origins`, every referenced secret must be entered again
   in this request; otherwise the save is refused, naming the old and the new
   origin. A stored secret only ever reaches the hosts it was typed in for —
   whether `base_url` was changed in the Console, by an agent over MCP, or by a
   commit to the workspace repository.
6. `origins` is set to the new config's set. A config that references no
   secret stores no credentials at all.

A connection test of an existing pipeline merges the secrets entered in the
form with the stored ones the same way, origin rule included. A repo edit
enters nothing, so adopting it keeps, prunes and checks the stored secrets; an
edit that moves `base_url` to another host is refused, and the notification
says so. A file imported into an empty database cannot be checked here (this
service holds only the box's public age key); the worker checks it before its
first run.

Before every run (and probe) the worker requires every referenced secret to
exist and, when there is any reference, every origin the config sends secrets
to to be in `origins`; otherwise it refuses with "the secrets of this pipeline
were entered for … ; its base_url now points at …".

### Known limits: URLs that exist only during a run

Origin binding covers every URL a save can see. Three can still point
elsewhere at run time, and dlt's client sends its auth with them:

- **Next-page URLs.** A paginator that follows URLs from the response
  (`json_link`, `header_link`) can be handed one on another host.
- **Paths filled from response data.** A path that is only a placeholder
  (`"{resources.parent.url}"`, or a resolve param used as the whole path)
  becomes whatever URL the parent's data holds.
- **Redirects.** `requests` follows a redirect to another host. It drops the
  `Authorization` header there, but keeps other headers and query params, so
  an `api_key` sent as a custom header or param goes along.

None of these is known before a run. An API whose responses you do not trust
with its own credentials should be paged with a paginator that builds URLs
from `base_url` (`cursor`, `offset`, `page_number`) and addressed with fixed
paths.

## The old format: refused, never migrated

The format before this one had `base_url`, `auth_method`, `pagination`,
`params`, `paginator`, `primary_key`, `write_disposition` or `incremental` at
the top level. A config with any of them is refused — by workspace-api on
save, adoption and import, and by the worker before a run — with one message
naming the move:

> rest_api: this pipeline uses the old source_config format (top-level
> base_url). Move base_url to client.base_url, put auth under client.auth with
> {"$secret": "<name>"} references, set a paginator under client.paginator,
> and move incremental under each resource's endpoint.incremental. See
> docs/pipeline-sources.md.

There is no data migration: the old format silently dropped most of what it
was given (auth choices and pagination among them), and a converter would
carry that loss forward. Re-create such a pipeline in the new format. No
schema migration is involved, so nothing needs a downgrade warning.

## Pagination fallback

When no paginator is set and dlt cannot detect one, dlt logs a warning and
falls back to a single page, silently loading only the first page. The
Console's guided form therefore always writes an explicit paginator (never
`auto`), and the worker detects the fallback per resource and reports it as a
run warning with code `paginator_fallback` (see below).

## Run warnings

A run can succeed and still have loaded less than the source holds. The
worker says so in `ReportPipelineRunRequest.warnings`, and every
`PipelineRun` (`GetPipeline`'s recent runs, `TriggerPipeline`'s run, the MCP
`get_pipeline` tool's `recent_runs`) carries them back as `warnings`, a list
of `RunWarning`. They are repeated wherever a run is summarised, read from
that one run rather than stored again:

- `Pipeline.last_run_warnings`: the most recent run's (the run
  `last_run_status` describes), in `ListPipelines` as in `GetPipeline`, so a
  list can mark a pipeline whose last load may be incomplete without a call
  per row. While a newer run is pending or running it is empty, though the
  tables may still hold the earlier partial load;
- `WorkflowStepRun.warnings`: those of the pipeline run a step produced
  (`pipeline_run_id`, read only when that run is one of the step's own
  pipeline), empty for a transformation step;
- `Workflow.last_run_warned_steps` and `last_run_warning_codes`: how many
  steps of the workflow's most recent run had warnings, and their distinct
  codes (at most 10), in `ListWorkflows` as in `GetWorkflow`;
- the MCP tools: `last_run_warnings` on every pipeline in `list_pipelines`,
  `get_pipeline` and `workspace_status` (there the first five, with
  `last_run_warning_count`), whose `attention` names a pipeline
  whose last run had warnings ("its tables may be incomplete"),
  `last_run_warned_steps` and `last_run_warning_codes` (the first five) on
  every workflow in `list_workflows`, `get_workflow` and `workspace_status`,
  whose `attention` names a workflow whose last run had them, and
  `warnings` on `get_workflow`'s and `list_workflow_runs`' step runs.

The fields:

| Field | Meaning |
|---|---|
| `code` | Stable snake_case identifier. A code's meaning and params never change; a new kind of warning gets a new code. |
| `message` | The worker's English text, complete on its own. A client shows it for a code it does not know. |
| `params` | The values the code's description refers to, by name. |

Known codes:

| Code | Params | Meaning |
|---|---|---|
| `paginator_fallback` | `resource`: the resource name | No paginator was set, dlt could not detect one and loaded a single page only. Set the resource's `paginator`. |

Warnings are stored per run in `pipeline_runs.warnings` (migration 000011; a
run recorded before it reads as no warnings). A report replaces the run's
warnings, on the row the worker wrote itself as on a new one. workspace-api
drops a warning whose code is not snake_case rather than refusing the report
(the run's status matters more), keeps at most 100 per run, and cuts a
message to 2000 characters and a param to 500; dlt-worker bounds its
direct write of the column the same way. Reading is lenient, since that
write bypasses workspace-api: an entry without a string `code` is skipped
and logged, a number, bool or null param is read as its text, and a column
that is not a JSON array reads as no warnings. The MCP server redacts
credentials in `message` and `params` as it does in `error_message`.

## Connection-backed OAuth (designed, not built)

The config will not change shape for OAuth apps: an auth field keeps
referencing `{"$secret": "<name>"}`. What changes is the secret's stored
**value**: `{"connection_id": "<workspace Connection id>"}` instead of a
string. workspace-api resolves it server-side when it serves the pipeline to
the worker (as it resolves `oauth.connection_id` for `google_sheets` today)
into `{"oauth_refresh": {"refresh_token", "client_id", "client_secret",
"token_url"}}`, and the worker exchanges that for an access token at the start
of the run and substitutes the token string for the reference. Origin binding
applies unchanged.

Until that is built, a non-string secret value is refused with "connection-backed
secrets are not supported yet".

## Where the schema comes from

The JSON Schema (draft 2020-12) is **generated in dlt-worker**
(`src/dlt_worker/rest_api_schema.py`) by walking dlt's own `RESTAPIConfig`
TypedDicts and Literal enums, then laying the FairTier rules above over the
result. dlt-worker commits the output
(`src/dlt_worker/schemas/rest_api_source_config.schema.json`) and fails a test
when it differs from what the installed dlt generates, so a dlt upgrade that
changes the config type shows up as a schema diff.

This repository vendors that file unchanged into
`workspace/restapischema/` (embedded with `go:embed`, validated with
`github.com/google/jsonschema-go`) together with the shared test corpus —
`tests/fixtures/rest_api/{valid,invalid}/*.json` there,
`workspace/testdata/rest_api/` here — which both repositories run: every valid
case must pass, and every invalid case must fail on the field its
`expect_field` names. The checks a schema cannot express are written twice,
in Go (`workspace/restapi_source.go`) and in Python, and the corpus is what
keeps them in step.

The vendored copy is pinned by `DLT_WORKER_VERSION` in the `Makefile`.
`make rest-api-schema` re-fetches both at the pin, and CI's
"rest_api schema drift" job fails when the committed copy differs. To take a
new schema: move the pin, run `make rest-api-schema`, and commit the result
with whatever the new corpus requires of the Go checks.
