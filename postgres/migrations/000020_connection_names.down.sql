-- The renamed duplicates keep their new names: unique per workspace is
-- also unique per (workspace, type). A pipeline that needs a connection
-- loses the name its file gave it; the older release renders its file
-- without the line and runs it from its .credentials.age file, as before.
ALTER TABLE pipelines DROP COLUMN unresolved_connection;

ALTER TABLE connections DROP CONSTRAINT connections_customer_slug_name_key;
ALTER TABLE connections ADD CONSTRAINT connections_customer_slug_type_name_key UNIQUE (customer_slug, type, name);
