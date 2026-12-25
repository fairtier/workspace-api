-- The credentials' oauth.connection_id is kept in step with the column on
-- every write, so dropping it loses nothing an older release reads.
DROP INDEX IF EXISTS pipelines_connection_id_idx;
ALTER TABLE pipelines DROP COLUMN connection_id;
