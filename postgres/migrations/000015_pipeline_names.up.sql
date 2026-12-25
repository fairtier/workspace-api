-- Workspace as code, step 1, release A, for pipelines: every pipeline gets an
-- immutable name, and the name it had becomes its display name.
--
-- The name is a lowercase DNS label (^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$),
-- unique per workspace and fixed at create. In the box's pipelines repo it is
-- the path: pipelines/<name>.yaml, with pipelines/<name>.credentials.age
-- beside it. So an existing pipeline takes the stem of the path its file is
-- rendered at now (its render row), and no file moves. A stem that is not a
-- label (a hand-imported file, or one longer than 63 characters) is slugged
-- and cut to 63; a row with no render row gets the name the renderer would
-- give it (workspace.nameFileSlug of the display name, or the first 8
-- characters of its id). Names that still collide get "-<first 8 of the id>",
-- as pipelineFileSlugs did; a row whose file is already at the name keeps it.
--
-- The display name stays unique per workspace for now, as the name was: the
-- down migration turns it back into the name, and must not meet duplicates.
ALTER TABLE pipelines RENAME COLUMN name TO display_name;
ALTER TABLE pipelines RENAME CONSTRAINT pipelines_customer_slug_name_key
    TO pipelines_customer_slug_display_name_key;
ALTER TABLE pipelines ADD COLUMN name TEXT;

CREATE OR REPLACE FUNCTION pg_temp.pipeline_label(s TEXT) RETURNS TEXT
LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE
        WHEN s ~ '^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$' THEN s
        ELSE trim(BOTH '-' FROM left(
            trim(BOTH '-' FROM regexp_replace(lower(s), '[^a-z0-9]+', '-', 'g')), 63))
    END
$$;

UPDATE pipelines p
   SET name = pg_temp.pipeline_label(substring(r.path FROM '^pipelines/(.+)\.yaml$'))
  FROM pipeline_definition_renders r
 WHERE r.pipeline_id = p.id;

UPDATE pipelines SET name = pg_temp.pipeline_label(display_name)
 WHERE name IS NULL OR name = '';

UPDATE pipelines SET name = left(id::text, 8)
 WHERE name IS NULL OR name = '';

-- Collisions: suffix every row that shares its name, except one whose file is
-- already at that path.
UPDATE pipelines p
   SET name = trim(BOTH '-' FROM left(p.name, 54)) || '-' || left(p.id::text, 8)
 WHERE EXISTS (SELECT 1 FROM pipelines o
                WHERE o.customer_slug = p.customer_slug AND o.name = p.name AND o.id <> p.id)
   AND NOT EXISTS (SELECT 1 FROM pipeline_definition_renders r
                    WHERE r.pipeline_id = p.id AND r.path = 'pipelines/' || p.name || '.yaml');

-- Two rows whose render rows both claim the path (stale bookkeeping): the
-- oldest keeps the name.
UPDATE pipelines p
   SET name = trim(BOTH '-' FROM left(p.name, 54)) || '-' || left(p.id::text, 8)
 WHERE EXISTS (SELECT 1 FROM pipelines o
                WHERE o.customer_slug = p.customer_slug AND o.name = p.name
                  AND (o.created_at, o.id) < (p.created_at, p.id));

ALTER TABLE pipelines ALTER COLUMN name SET NOT NULL;
ALTER TABLE pipelines ADD CONSTRAINT pipelines_customer_slug_name_key
    UNIQUE (customer_slug, name);
ALTER TABLE pipelines ADD CONSTRAINT pipelines_name_label
    CHECK (name ~ '^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$');

-- Fixed at create. Rename is replace: delete the pipeline, create another.
CREATE FUNCTION pipelines_name_immutable() RETURNS trigger AS $$
BEGIN
    IF NEW.name IS DISTINCT FROM OLD.name THEN
        RAISE EXCEPTION 'a pipeline''s name cannot change (% to %)', OLD.name, NEW.name
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER pipelines_name_immutable
    BEFORE UPDATE OF name ON pipelines
    FOR EACH ROW EXECUTE FUNCTION pipelines_name_immutable();
