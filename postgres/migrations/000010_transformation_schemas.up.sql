-- schemas: the catalog namespaces a transformation's models are written to
-- (workspace/transformation_schemas.go). A JSON array of names; dbt may write
-- only these, and pipelines may not use them as datasets.
ALTER TABLE transformations
    ADD COLUMN schemas JSONB NOT NULL DEFAULT '[]';

-- Every namespace ever made for transformations or handed to them, by lower-
-- case name. Never deleted: dbt owns the tables it made there, so such a
-- namespace stays closed to pipelines after every transformation dropped it,
-- whatever the catalog's own mark (a property dbt may change) says.
CREATE TABLE transformation_namespaces (
    customer_slug TEXT NOT NULL,
    name TEXT NOT NULL,
    reserved_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (customer_slug, name)
);
