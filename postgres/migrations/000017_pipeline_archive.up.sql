-- Workspace as code, step 1, for pipelines: deleting a pipeline archives it.
--
-- Until now a delete removed the row, and with it the pipeline's run history
-- (pipeline_runs, ON DELETE CASCADE, migration 000001). An archived pipeline
-- keeps its row and its runs. It is listed apart, readable, and never served
-- to the worker or rendered to the box repo; nothing can edit or run it.
--
-- Its name and display name are free again: a new pipeline may take them.
-- Its dlt_name stays reserved (pipelines_customer_slug_dlt_name_key is left
-- as it is), because dlt_name is the pipeline's load state: a file that comes
-- back carrying it un-archives this row, same id, same history, same state,
-- and a new pipeline under the old name gets a dlt_name of its own and starts
-- with fresh load state.
--
-- Purging an archived pipeline (an administrator's explicit act) deletes the
-- row for real, history included, and frees its dlt_name.
ALTER TABLE pipelines ADD COLUMN archived_at TIMESTAMPTZ;

ALTER TABLE pipelines DROP CONSTRAINT pipelines_customer_slug_name_key;
CREATE UNIQUE INDEX pipelines_customer_slug_name_key
    ON pipelines (customer_slug, name) WHERE archived_at IS NULL;

ALTER TABLE pipelines DROP CONSTRAINT pipelines_customer_slug_display_name_key;
CREATE UNIQUE INDEX pipelines_customer_slug_display_name_key
    ON pipelines (customer_slug, display_name) WHERE archived_at IS NULL;

-- The archived list, newest first.
CREATE INDEX idx_pipelines_archived
    ON pipelines (customer_slug, archived_at DESC) WHERE archived_at IS NOT NULL;

-- A live pipeline's name is still fixed. An archived row has no name in use,
-- so un-archiving it may give it the name of the file that brought it back
-- (a file that returns under another path, or a moved file).
CREATE OR REPLACE FUNCTION pipelines_name_immutable() RETURNS trigger AS $$
BEGIN
    IF NEW.name IS DISTINCT FROM OLD.name AND OLD.archived_at IS NULL THEN
        RAISE EXCEPTION 'a pipeline''s name cannot change (% to %)', OLD.name, NEW.name
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
