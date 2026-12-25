-- Workspace as code, step 1, for connections and warehouses: every connection
-- gets an immutable name (the API's "slug"), and the name it had becomes its
-- display name; warehouses get a display name beside the name they already
-- have in the catalog.
--
-- A connection's name is a lowercase DNS label
-- (^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$), unique per workspace and fixed at
-- create. A pipeline's file names its connection by it (`connection: <name>`;
-- the startup converge rewrites every file's line from the display name it
-- carried until now, and readers still take a display name until the file
-- format is published, plan step 8). An existing connection takes the slug of
-- its display name (an email, usually: tom@example.com -> tom-example-com),
-- cut to 63; nothing usable left gives its type. Names that collide get
-- "-<first 8 of the id>", except the oldest connection of the name.
--
-- The display name stays unique per workspace, as the name was since
-- migration 000020: a file in the old form names its connection by it, and
-- the down migration turns it back into the name.
ALTER TABLE connections RENAME COLUMN name TO display_name;
ALTER TABLE connections RENAME CONSTRAINT connections_customer_slug_name_key
    TO connections_customer_slug_display_name_key;
ALTER TABLE connections ADD COLUMN name TEXT;

CREATE OR REPLACE FUNCTION pg_temp.connection_label(s TEXT) RETURNS TEXT
LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE
        WHEN s ~ '^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$' THEN s
        ELSE trim(BOTH '-' FROM left(
            trim(BOTH '-' FROM regexp_replace(lower(s), '[^a-z0-9]+', '-', 'g')), 63))
    END
$$;

UPDATE connections SET name = pg_temp.connection_label(display_name);
UPDATE connections SET name = pg_temp.connection_label(type) WHERE name = '';
UPDATE connections SET name = 'connection' WHERE name = '';

UPDATE connections c
   SET name = trim(BOTH '-' FROM left(c.name, 54)) || '-'
              || regexp_replace(lower(left(c.id, 8)), '[^a-z0-9]', '0', 'g')
 WHERE EXISTS (SELECT 1 FROM connections o
                WHERE o.customer_slug = c.customer_slug AND o.name = c.name
                  AND (o.display_name <> o.name, o.created_at, o.id)
                    < (c.display_name <> c.name, c.created_at, c.id));

ALTER TABLE connections ALTER COLUMN name SET NOT NULL;
ALTER TABLE connections ADD CONSTRAINT connections_customer_slug_name_key
    UNIQUE (customer_slug, name);
ALTER TABLE connections ADD CONSTRAINT connections_name_label
    CHECK (name ~ '^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$');

-- Fixed at create. Rename is replace: delete the connection, create another.
CREATE FUNCTION connections_name_immutable() RETURNS trigger AS $$
BEGIN
    IF NEW.name IS DISTINCT FROM OLD.name THEN
        RAISE EXCEPTION 'a connection''s name cannot change (% to %)', OLD.name, NEW.name
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER connections_name_immutable
    BEFORE UPDATE OF name ON connections
    FOR EACH ROW EXECUTE FUNCTION connections_name_immutable();

-- A warehouse lives in the workspace's Lakekeeper catalog, which keeps its
-- name (the slug: what a query engine attaches it under) and has nowhere for
-- a label. This table holds the display name, keyed by Lakekeeper's id; a
-- warehouse with no row (made before this release, or outside this service)
-- shows its name. Existence is the catalog's: a row whose warehouse is gone
-- is never shown.
CREATE TABLE warehouses (
    id            TEXT PRIMARY KEY,
    customer_slug TEXT NOT NULL,
    name          TEXT NOT NULL,
    display_name  TEXT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (customer_slug, name)
);
