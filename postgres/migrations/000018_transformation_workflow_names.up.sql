-- Workspace as code, step 1, release A, for transformations and workflows (as
-- 000015 did for pipelines): each gets an immutable name, and the name it had
-- becomes its display name.
--
-- The name is a lowercase DNS label (^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$),
-- unique per kind per workspace and fixed at create. In the box's
-- transformations repo it is the path: transformations/<name>.yaml and
-- workflows/<name>.yaml. So an existing row takes the stem of the path its
-- file is rendered at now (its render row), and no file moves. A stem that is
-- not a label (a hand-written file, or one longer than 63 characters) is
-- slugged and cut to 63; a row with no render row gets the name the renderer
-- would have given it (the display name lowercased, each run of other
-- characters one "-"; or, with nothing left, the first 8
-- characters of its id). Names that still collide get "-<first 8 of the id>",
-- as the renderers' collision rule did; a row whose file is already at the
-- name keeps it.
--
-- Display names stay unique per workspace for now, as the names were: the
-- down migration turns them back into the names, and must not meet
-- duplicates.

CREATE OR REPLACE FUNCTION pg_temp.resource_label(s TEXT) RETURNS TEXT
LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE
        WHEN s ~ '^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$' THEN s
        ELSE trim(BOTH '-' FROM left(
            trim(BOTH '-' FROM regexp_replace(lower(s), '[^a-z0-9]+', '-', 'g')), 63))
    END
$$;

-- Fixed at create. Rename is replace: delete the resource, create another.
CREATE FUNCTION resource_name_immutable() RETURNS trigger AS $$
BEGIN
    IF NEW.name IS DISTINCT FROM OLD.name THEN
        RAISE EXCEPTION 'a %''s name cannot change (% to %)', TG_ARGV[0], OLD.name, NEW.name
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- --- transformations ---------------------------------------------------------

ALTER TABLE transformations RENAME COLUMN name TO display_name;
ALTER TABLE transformations RENAME CONSTRAINT transformations_customer_slug_name_key
    TO transformations_customer_slug_display_name_key;
ALTER TABLE transformations ADD COLUMN name TEXT;

UPDATE transformations t
   SET name = pg_temp.resource_label(substring(r.path FROM '^transformations/(.+)\.yaml$'))
  FROM transformation_definition_renders r
 WHERE r.transformation_id = t.id;

UPDATE transformations SET name = pg_temp.resource_label(display_name)
 WHERE name IS NULL OR name = '';

UPDATE transformations SET name = left(id::text, 8)
 WHERE name IS NULL OR name = '';

-- Collisions: suffix every row that shares its name, except one whose file is
-- already at that path.
UPDATE transformations t
   SET name = trim(BOTH '-' FROM left(t.name, 54)) || '-' || left(t.id::text, 8)
 WHERE EXISTS (SELECT 1 FROM transformations o
                WHERE o.customer_slug = t.customer_slug AND o.name = t.name AND o.id <> t.id)
   AND NOT EXISTS (SELECT 1 FROM transformation_definition_renders r
                    WHERE r.transformation_id = t.id AND r.path = 'transformations/' || t.name || '.yaml');

-- Two rows whose render rows both claim the path (stale bookkeeping): the
-- oldest keeps the name.
UPDATE transformations t
   SET name = trim(BOTH '-' FROM left(t.name, 54)) || '-' || left(t.id::text, 8)
 WHERE EXISTS (SELECT 1 FROM transformations o
                WHERE o.customer_slug = t.customer_slug AND o.name = t.name
                  AND (o.created_at, o.id) < (t.created_at, t.id));

ALTER TABLE transformations ALTER COLUMN name SET NOT NULL;
ALTER TABLE transformations ADD CONSTRAINT transformations_customer_slug_name_key
    UNIQUE (customer_slug, name);
ALTER TABLE transformations ADD CONSTRAINT transformations_name_label
    CHECK (name ~ '^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$');

CREATE TRIGGER transformations_name_immutable
    BEFORE UPDATE OF name ON transformations
    FOR EACH ROW EXECUTE FUNCTION resource_name_immutable('transformation');

-- --- workflows -----------------------------------------------------------------

ALTER TABLE workflows RENAME COLUMN name TO display_name;
ALTER TABLE workflows RENAME CONSTRAINT workflows_customer_slug_name_key
    TO workflows_customer_slug_display_name_key;
ALTER TABLE workflows ADD COLUMN name TEXT;

UPDATE workflows w
   SET name = pg_temp.resource_label(substring(r.path FROM '^workflows/(.+)\.yaml$'))
  FROM workflow_definition_renders r
 WHERE r.workflow_id = w.id;

UPDATE workflows SET name = pg_temp.resource_label(display_name)
 WHERE name IS NULL OR name = '';

UPDATE workflows SET name = left(id::text, 8)
 WHERE name IS NULL OR name = '';

UPDATE workflows w
   SET name = trim(BOTH '-' FROM left(w.name, 54)) || '-' || left(w.id::text, 8)
 WHERE EXISTS (SELECT 1 FROM workflows o
                WHERE o.customer_slug = w.customer_slug AND o.name = w.name AND o.id <> w.id)
   AND NOT EXISTS (SELECT 1 FROM workflow_definition_renders r
                    WHERE r.workflow_id = w.id AND r.path = 'workflows/' || w.name || '.yaml');

UPDATE workflows w
   SET name = trim(BOTH '-' FROM left(w.name, 54)) || '-' || left(w.id::text, 8)
 WHERE EXISTS (SELECT 1 FROM workflows o
                WHERE o.customer_slug = w.customer_slug AND o.name = w.name
                  AND (o.created_at, o.id) < (w.created_at, w.id));

ALTER TABLE workflows ALTER COLUMN name SET NOT NULL;
ALTER TABLE workflows ADD CONSTRAINT workflows_customer_slug_name_key
    UNIQUE (customer_slug, name);
ALTER TABLE workflows ADD CONSTRAINT workflows_name_label
    CHECK (name ~ '^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$');

CREATE TRIGGER workflows_name_immutable
    BEFORE UPDATE OF name ON workflows
    FOR EACH ROW EXECUTE FUNCTION resource_name_immutable('workflow');
