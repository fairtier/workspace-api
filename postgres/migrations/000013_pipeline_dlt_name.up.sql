-- The name dlt knows a pipeline by: dlt keys the pipeline's working
-- directory, the load state it restores from the lake (incremental cursors
-- included) and, for a source without a schema of its own, the schema by it.
-- Until now the worker used the display name, so a rename started a pipeline
-- over and a name dlt refuses (a dot, say) failed every run.
--
-- It is fixed when a pipeline is created and never updated. A pipeline that
-- exists now keeps the name it has been running under: its display name,
-- when dlt accepts that as a name. dlt (FileStorage.validate_file_name_component)
-- refuses an empty name, a leading or trailing space, control characters,
-- " % * . / : < > ? \ { | } and the Windows device names; such a pipeline never
-- ran, so it gets the name a new pipeline gets. workspace.ValidDltPipelineName
-- is the same rule in Go, for a file imported without one.
ALTER TABLE pipelines ADD COLUMN dlt_name TEXT;

UPDATE pipelines SET dlt_name = CASE
    WHEN name <> ''
     AND name !~ '^ | $'
     AND name !~ '[\x01-\x1f\x7f"%*./:<>?\\{|}]'
     AND upper(name) NOT IN ('CON', 'PRN', 'AUX', 'CLOCK$', 'NUL',
         'COM0', 'COM1', 'COM2', 'COM3', 'COM4', 'COM5', 'COM6', 'COM7', 'COM8', 'COM9',
         'LPT0', 'LPT1', 'LPT2', 'LPT3', 'LPT4', 'LPT5', 'LPT6', 'LPT7', 'LPT8', 'LPT9',
         'COM¹', 'COM²', 'COM³', 'LPT¹', 'LPT²', 'LPT³')
    THEN name
    ELSE 'pipeline_' || replace(id::text, '-', '')
END;

-- A new pipeline is named after its id: a valid dlt name and schema name
-- whatever the display name is, and unique. Set here rather than by the
-- caller, because only Postgres knows the id it mints.
CREATE FUNCTION pipelines_default_dlt_name() RETURNS trigger AS $$
BEGIN
    IF NEW.dlt_name IS NULL OR NEW.dlt_name = '' THEN
        NEW.dlt_name := 'pipeline_' || replace(NEW.id::text, '-', '');
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER pipelines_default_dlt_name
    BEFORE INSERT ON pipelines
    FOR EACH ROW EXECUTE FUNCTION pipelines_default_dlt_name();

ALTER TABLE pipelines ALTER COLUMN dlt_name SET NOT NULL;

-- Two pipelines under one dlt name would share one load state.
ALTER TABLE pipelines ADD CONSTRAINT pipelines_customer_slug_dlt_name_key
    UNIQUE (customer_slug, dlt_name);
