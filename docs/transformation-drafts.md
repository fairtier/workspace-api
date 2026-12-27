# Transformation drafts: models that are safe to run twice

`AssistService.DraftTransformation` asks a model to draft dbt models for the
workspace's `transformations` repository (prompt: `llm/drafter.go`,
`transformationDraftSystemPrompt`). A transformation runs on a schedule, is
retried, and gets triggered by hand, so every drafted model must be **safe to
run twice**: a second run with no new source data leaves every table as it
was and adds no row.

## The rules

The prompt asks for them, and `workspace.CheckIdempotentModels`
(`workspace/assist_idempotent.go`) refuses a draft that breaks the ones it can
see in the text. The draft then fails like any other malformed model output.

| Model | Accepted when |
| --- | --- |
| no `materialized`, or `table` | always: dbt rebuilds it each run. The prompt prefers it |
| `incremental` | it names `incremental_strategy`, and has an `{% if is_incremental() %}` block that compares against `{{ this }}` |
| `incremental_strategy='delete+insert'` or `'merge'` | it also has a `unique_key` |
| `incremental_strategy='append'` | its filter does not compare with `>=` against the largest value `{{ this }}` holds: that adds the newest rows a second time |
| `view`, `ephemeral`, `microbatch`, any other strategy | never |

The check reads a model's `{{ config(...) }}` call and the `config:` of the
model in a drafted `schema.yml` (the call wins, as in dbt). It checks the
shape of the SQL, not what the SQL computes. The prompt also asks for
things the check can't see:

- delete+insert or merge whenever a source row can change or arrive again,
  and for every aggregate, keyed on its grain, recomputing whole every bucket
  that rows of newer loads fall in (a late row can land in an old bucket);
- filtering on what changes when a row is new or changed (`_dlt_load_id`,
  `updated_at`), never on a creation date alone;
- selecting the latest version per key when the source keeps every version
  (a `unique_key` that repeats in one batch inserts both rows);
- `coalesce` on the `max()` of `{{ this }}`, so an empty table still loads;
- only dbt's built-in tests and macros: the project has no packages.

Why delete+insert and merge are allowed: DuckDB 2.0.1, the engine in the
worker's dbt since dlt-worker 0.23.0, deletes correctly from the Iceberg
tables dbt writes, partitioned or not. dlt-worker's `scripts/dbt-read-check`
builds one model of each strategy and has every workspace reader check the
result; a local run passed on dlt-worker 0.42.0 on 2026-12-27 (not in that
script's results table). Before 0.23.0 only append worked,
and the prompt said so. Each delete+insert or merge run leaves position
delete files that every reader plans over until iceberg-maintenance (0.15.0 and
later) compacts the table, applying them and dropping the files; older images
skip such tables. That is one more reason the prompt prefers `table`.

## The check that runs them

`scripts/draft-idempotency/run.sh` (CI job "Drafts are safe to run twice")
starts a local Lakekeeper, object store and token endpoint, and runs
`check.py` inside the dlt-worker image (`DLT_WORKER_IMAGE`, by default the tag
workspace-gitops `charts/dlt/values.yaml` pins). workspace-gitops CI holds the
two equal (`charts/dlt/tests/draft-check-image.sh`, against this repo's
`master`, also daily): when the worker moves, change the default here first,
so this job builds the drafts on the new worker, then the pin there. Every
build goes through the worker's own `build_project`, in the starter project a
workspace seeds (`scripts/draft-idempotency/project/`). For each recorded
draft it:

1. loads batch 1 of the corpus's sources (`shop.customers`, `shop.orders`,
   `shop.order_items`, `web.events`) and builds the draft twice: run 2 must
   leave every table's rows unchanged;
2. loads batch 2 (new orders, a new version of every tenth order, later
   events, and late events in the newest hour batch 1 held and in an hour a
   day older), builds again,
   then drops the models' tables and builds from scratch: the two must hold
   the same rows.

Step 2 is stricter than "safe to run twice": it fails a guard that drops new
or changed rows, which a second run alone does not show. A draft that makes
no model table fails, and rows are compared whole, so a column that changes
every run (a `current_timestamp`) fails run 2 too.

```bash
scripts/draft-idempotency/run.sh                       # the corpus
scripts/draft-idempotency/run.sh path/to/drafts slug   # other drafts, one slug
```

## The corpus

`llm/testdata/transformation_drafts/` holds one file per request,
`{"prompt": ..., "model_output": ...}`, where `model_output` is the model's
JSON for that prompt with `warehouse.txt` appended, as `DraftTransformation`
sends it. `TestTransformationDraftCorpus` passes each through the drafter and
`CheckIdempotentModels`, and wants at least five drafts with files; the CI job
above builds them. When the prompt changes, record the drafts again with the
new prompt: a corpus from an older prompt checks nothing about the new one.

### Before and after (2026-12-27)

Six requests (`prompt` in each corpus file), drafted by an Opus model given
only the system prompt, the output schema and the user message: no
provider key was configured for tests, so this is not the production model.
Both sets were built as above with dlt-worker 0.43.0. The corpus holds the
"new prompt" drafts.

| Request | Old prompt (append only) | New prompt |
| --- | --- | --- |
| `daily_revenue` | table; passes | table; passes |
| `customer_ltv` | table; passes | table; passes |
| `events_incremental` | append, `_dlt_load_id >`; passes | append, `_dlt_load_id >`; passes |
| `hourly_events` | append of closed hours: run 2 changes nothing, but late events in an hour it holds are lost (step 2 fails). `CheckIdempotentModels` accepts it: its `>=` is on `max(event_hour) + interval 1 hour` | delete+insert on `(event_hour, event_type)`, recomputing the buckets a newer load touched; passes |
| `order_lines` | append by order date: run 2 changes nothing, but a changed order's status never reaches the table, and every version of an order joins its lines (step 2 fails: 518 rows against 562) | merge on a line key, a table `stg_orders` with the latest version per order, filter on the newer `_dlt_load_id` of order or line; passes |
| `orders_current` | refused: "only append-only incremental models" | merge on `order_id`, latest version per id, `_dlt_load_id >`; passes |

With the old prompt every draft already passed run 2: what it got wrong was
new and changed rows, and it refused one request the platform can do. A
first version of the new prompt, without the advice to filter on
`_dlt_load_id` or `updated_at` rather than a creation date, gave an
`order_lines` draft that filtered on the order date; step 2 caught it. A
later one gave an `order_lines` draft whose `relationships` test put its
arguments at the top level, which dbt v2 refuses; the prompt now shows the
`arguments:` form.
