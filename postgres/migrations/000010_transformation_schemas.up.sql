-- schemas: the catalog namespaces a transformation's models are written to
-- (workspace/transformation_schemas.go). A JSON array of names; dbt may write
-- only these, and pipelines may not use them as datasets.
ALTER TABLE transformations
    ADD COLUMN schemas JSONB NOT NULL DEFAULT '[]';

-- Every namespace ever made for transformations or handed to them, by lower-
-- case name, with the catalog's id of it. Never deleted: dbt owns the tables
-- it made there, so such a name stays closed to pipelines after every
-- transformation dropped it, whatever the catalog's own mark (a property dbt
-- may change) says. The id tells a namespace made again by someone else.
CREATE TABLE transformation_namespaces (
    customer_slug TEXT NOT NULL,
    name TEXT NOT NULL,
    namespace_id TEXT NOT NULL,
    reserved_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (customer_slug, name)
);

-- One row per workspace once dbt ran with a catalog identity of its own: the
-- import of namespaces dbt made itself is closed for good from then on.
CREATE TABLE transformation_import_closed (
    customer_slug TEXT PRIMARY KEY,
    closed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
