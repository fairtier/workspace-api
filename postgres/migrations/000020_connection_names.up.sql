-- Workspace as code, step 1 (pipelines, release B): a pipeline file names its
-- connection by a top-level `connection: <name>`, one plain name, so a
-- connection's name is unique per workspace rather than per (workspace,
-- type).
--
-- Existing duplicates (two types sharing a name) are renamed
-- deterministically: the oldest connection of a name keeps it (created_at,
-- then id), every later one becomes "<name> (<type> <id>)", which no other
-- connection can have because the id is the primary key. A connection is
-- referenced by id (oauth.connection_id in a pipeline's stored credentials),
-- so a rename moves no reference.
WITH ranked AS (
    SELECT id,
           row_number() OVER (PARTITION BY customer_slug, name ORDER BY created_at, id) AS n
    FROM connections
)
UPDATE connections c
   SET name = c.name || ' (' || c.type || ' ' || c.id || ')', updated_at = now()
  FROM ranked r
 WHERE r.id = c.id AND r.n > 1;

ALTER TABLE connections DROP CONSTRAINT connections_customer_slug_type_name_key;
ALTER TABLE connections ADD CONSTRAINT connections_customer_slug_name_key UNIQUE (customer_slug, name);

-- The connection a pipeline's file names when this workspace has none of that
-- name ("needs connection"): set by the import pass for a file whose
-- `connection:` does not resolve, so the file keeps the line and the
-- pipeline runs from its .credentials.age file. A connection the pipeline
-- uses is not here: that is oauth.connection_id in its stored credentials.
-- Cleared when the name resolves (the adopt pass attaches it), when a file
-- edit drops the line, or when credentials are entered in the Console.
ALTER TABLE pipelines ADD COLUMN unresolved_connection TEXT NOT NULL DEFAULT '';
