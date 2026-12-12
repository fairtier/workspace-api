# Transformation schemas: what dbt may write

A transformation runs customer code: models from a repository anyone with the
Console may edit, and dbt packages from the internet. So dbt's identity in the
catalog does not get the warehouse-wide right to create namespaces. It reads
every table, and it writes only to the **schemas** its transformations list.

Code: `workspace/transformation_schemas.go` (rules, reconcile, import),
`lakekeeper/catalog.go` (the Lakekeeper calls).

## The setting

`Transformation.schemas` (proto field 14; `schemas` in
`transformations/<name>.yaml`) lists catalog namespaces **exactly as the catalog
names them**. Which name a model lands in is decided by the dbt project's
`generate_schema_name` macro:

| Project | `+schema: marts` lands in | no custom schema lands in |
| --- | --- | --- |
| the starter project (its macro uses custom schemas as-is) | `marts` | `main` (fails, see below) |
| dbt's default macro | `main_marts` | `main` (fails, see below) |

A model **without** a custom schema can't be built at all: the profile has no
schema, so dbt targets `main`, and DuckDB reads `main` in an attached Iceberg
catalog as the catalog's default schema, which has no name
(`Catalog Error: Schema with name "" not found`). `main` is therefore refused as
a schema name; give every model a schema of its own in `dbt_project.yml`.

Names are lower-case letters, digits and underscores, at most 63 characters, at
most 50 per transformation. Lakekeeper compares namespace names without case, so
input is lower-cased. Top-level namespaces only.

`UpdateTransformation` takes `SchemaList schemas`: not sent keeps the list (an
older client can't wipe it), sent empty clears it.

## Who may use a name

- A transformation may not list a namespace a **pipeline** loads into (its
  dataset, as dlt names the folder), nor a namespace that **exists and was not
  made for transformations**.
- A pipeline may not use, as its dataset, a name a transformation lists, nor
  one whose namespace was made for transformations, even after every
  transformation dropped it: the tables dbt made there are still dbt's own
  (Lakekeeper ownership), so a pipeline loading into them would hand dbt its
  data. This holds for API saves, adopted edits and imported files, rendered
  ones included (the rendered-file header is only text). A save that needs the
  check while the catalog can't be read fails as unavailable.
- Two transformations may list the same schema (one project split by
  selector).

"Made for transformations" is recorded in two places. The database table
`transformation_namespaces` holds every namespace the workspace created for a
transformation or took over, with the catalog's id of it, and nothing is ever
taken off it; it decides. A recorded name whose namespace was deleted and made
again by someone else (another id) is withheld; one the pass makes again
itself is recorded with its new id. The
catalog carries the namespace property `fairtier.written-by=transformations`
as well. dbt may change that property (its `modify` includes it), so the
reconcile pass puts it back on a recorded namespace that lost it, and a marked
namespace without a record (a database rebuilt from the repos) is recorded.
Anyone who may create namespaces in the warehouse can create one already
marked; that is the catalog administrator, writer service accounts and, while
dbt still runs with the worker's own client, dbt (see below).

The Console, the MCP tools and repo edits (adopt and import) refuse a clash with
a readable message. Pipeline and transformation saves through the API, and the
adopt and import passes over the repos, read, check and write under one lock,
so two saves at once can't both take a name (within one process; the
workspace runs one). The
reconcile pass checks again and grants nothing on a clash, whatever reached the
database (a hand edit, an adopted repo edit): such a schema is logged as
"transformation schema not granted", and a dbt run writing there fails with a
403 naming the namespace.

## What the catalog holds

The Lakekeeper role `transformations` holds `create` and `modify` on each listed
namespace and nothing else (`create` alone can't replace a table dbt didn't make,
`modify` alone can't create one). The workspace creates the namespaces as the
administrator; dbt can't, because its identity has only `describe` and `select`
on the warehouse. One missing schema fails the whole build before any model
runs, which is why a listed schema is created at once rather than on first use.

The role's **members** are not managed here: the machine's grant job makes the
account dbt runs as the role's only member (workspace-gitops `charts/dlt`).

Reconcile runs at startup, every `TRANSFORMATION_SCHEMAS_INTERVAL` (default
`1h`), in the background after every transformation save or delete and every
pipeline create or dataset change, and after an adopt pass took a
transformation from the repo. It creates missing
namespaces, sets exactly `create`+`modify` for the role on listed ones, and
removes every relation of the role from all other top-level namespaces.

Taking a schema off the list stops dbt from creating tables there; the tables
dbt already made there stay its own (Lakekeeper ownership) until they are
dropped, which is why such a namespace stays closed to pipelines.

All transformations run as one catalog account, so a project can write to the
schemas another transformation lists. The setting bounds what dbt as a whole
may write, not one transformation against another. dbt can also delete one of
its own empty schemas or change its properties; the next pass creates it again
or puts the mark back.

`create` on a namespace also lets dbt create namespaces **inside** it, which it
then owns. Reconcile looks at top-level namespaces only, so such a child stays
dbt's after its parent is taken off the list. Pipelines load only into
top-level namespaces, so no pipeline data can land there.

The catalog administrator's client (`lakekeeper-oidc`) is shown to the
workspace's own users in the Console, so a user of the workspace can always
change the catalog directly. These rules keep dbt code and packages, and
mistakes, in bounds; they don't bound the workspace's own administrators.

A workspace data user with `create` on the warehouse (a writer service account)
can still create a namespace before a pipeline does. That is the same class of
problem and not solved here.

## Import of namespaces dbt made itself

Before this setting dbt created its namespaces itself, and it still can while it
runs with the worker's own client (workspace-gitops: `catalogIdentity` off in
container mode), so a machine has some that no transformation lists. Every
reconcile pass that finds at least one transformation, **while the role
`transformations` has no member**, takes such a namespace over when nothing but
dbt can have written it:

- it was never made for transformations (not recorded, not marked): a schema
  someone took off a list doesn't come back;
- no pipeline loads into it, and it holds none of dlt's tables (`_dlt_*`);
- it holds at least one table or view, and every one is named like a model,
  seed or snapshot a transformation built in one of its last 50 successful runs
  (`__dbt_tmp` / `__dbt_backup` leftovers count as their model).

The match is by table name only, not by the schema the model was built in.
That is safe only while dbt runs with the worker's client, which may write to
every namespace anyway, so a name collision gains nothing. The import reads
and writes under the save lock. The first pass that
finds a member in the role closes the import for good (recorded in
`transformation_import_closed`; a role that loses its member later doesn't
reopen it):
otherwise a project could build models named like the tables of someone
else's namespace and have it handed over. Namespaces dbt made before that and
the import didn't take need the operator step below.

It is recorded, marked, added to the schemas of each transformation that built
one of its tables, and the repo files are rewritten. Everything else is left alone (a
run writing there fails with a 403 naming it). To hand such a namespace to a
transformation, an operator sets the property as the catalog administrator and
then lists it:

```
POST <catalog>/catalog/v1/<warehouse-id>/namespaces/<name>/properties
{"updates": {"fairtier.written-by": "transformations"}, "removals": []}
```

The migration (`000010_transformation_schemas`) is additive: an older binary
ignores the column and the table. Rolling back below it with its down migration
drops the record; the marks in the catalog remain and are recorded again.
