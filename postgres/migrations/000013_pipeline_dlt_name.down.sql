-- Crossing this downward loses each pipeline's fixed dlt name: a worker then
-- runs a pipeline created after the up migration under its display name, as
-- a new pipeline with no load state.
ALTER TABLE pipelines DROP CONSTRAINT pipelines_customer_slug_dlt_name_key;
DROP TRIGGER pipelines_default_dlt_name ON pipelines;
DROP FUNCTION pipelines_default_dlt_name();
ALTER TABLE pipelines DROP COLUMN dlt_name;
