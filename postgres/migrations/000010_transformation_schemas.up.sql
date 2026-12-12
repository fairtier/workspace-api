-- schemas: the catalog namespaces a transformation's models are written to
-- (workspace/transformation_schemas.go). A JSON array of names; dbt may write
-- only these, and pipelines may not use them as datasets.
ALTER TABLE transformations
    ADD COLUMN schemas JSONB NOT NULL DEFAULT '[]';

-- One row per workspace once the namespaces dbt wrote before the setting
-- existed have been taken into its transformations' schemas. Its absence
-- makes the reconcile pass try that import (again, after a failure).
CREATE TABLE transformation_schema_imports (
    customer_slug TEXT PRIMARY KEY,
    done_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
