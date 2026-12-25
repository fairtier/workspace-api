-- The workspace connection a pipeline's Google credentials use, in a column of
-- its own (workspace as code: a pipeline file's `connection: <name>` is
-- rendered from it, and a list can show it without decrypting credentials).
-- Until now the only copy was oauth.connection_id inside the encrypted
-- source_credentials, which SQL cannot read: this migration adds the column
-- empty, and the service fills it from the credentials when it starts
-- (Repository.SyncPipelineConnections), and on every write after.
--
-- The credentials keep their copy for now, so a rollback to a release
-- without the column finds every pipeline's connection where it looks.
--
-- ON DELETE SET NULL: deleting a connection is refused while a live pipeline
-- uses it (Repository.DeleteConnection checks under a lock on the connection
-- row); an archived pipeline does not hold a connection, so its reference is
-- cleared here and the connection's name is kept as the pipeline's
-- unresolved_connection, which an un-archive renders as `connection:` and
-- attaches again once the workspace has a connection of that name.
ALTER TABLE pipelines ADD COLUMN connection_id TEXT REFERENCES connections (id) ON DELETE SET NULL;
CREATE INDEX pipelines_connection_id_idx ON pipelines (connection_id) WHERE connection_id IS NOT NULL;
