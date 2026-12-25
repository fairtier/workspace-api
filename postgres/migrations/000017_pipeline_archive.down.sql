-- Back to deletes that remove the row. A release before archive has no way to
-- show, skip or restore an archived pipeline, so the archived rows are deleted
-- here, run history included, as that release's delete would have done. The
-- full unique constraints come back, which archived rows sharing a name with
-- a live one would otherwise break.
DELETE FROM pipelines WHERE archived_at IS NOT NULL;

CREATE OR REPLACE FUNCTION pipelines_name_immutable() RETURNS trigger AS $$
BEGIN
    IF NEW.name IS DISTINCT FROM OLD.name THEN
        RAISE EXCEPTION 'a pipeline''s name cannot change (% to %)', OLD.name, NEW.name
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP INDEX idx_pipelines_archived;
DROP INDEX pipelines_customer_slug_display_name_key;
ALTER TABLE pipelines ADD CONSTRAINT pipelines_customer_slug_display_name_key
    UNIQUE (customer_slug, display_name);
DROP INDEX pipelines_customer_slug_name_key;
ALTER TABLE pipelines ADD CONSTRAINT pipelines_customer_slug_name_key
    UNIQUE (customer_slug, name);
ALTER TABLE pipelines DROP COLUMN archived_at;
