-- The older release has no versions and checks none; a client's etag is
-- simply ignored by it. Going up again numbers every row afresh.
DROP TRIGGER workflow_steps_version ON workflow_steps;
DROP FUNCTION workflow_steps_version_bump();
DROP TRIGGER warehouses_version ON warehouses;
DROP TRIGGER connections_version ON connections;
DROP TRIGGER workflows_version ON workflows;
DROP TRIGGER transformations_version ON transformations;
DROP TRIGGER pipelines_version ON pipelines;
ALTER TABLE pipelines DROP COLUMN credentials_external_sha;
ALTER TABLE warehouses DROP COLUMN version;
ALTER TABLE connections DROP COLUMN version;
ALTER TABLE workflows DROP COLUMN version;
ALTER TABLE transformations DROP COLUMN version;
ALTER TABLE pipelines DROP COLUMN version;
DROP FUNCTION resource_version_bump();
DROP SEQUENCE resource_version_seq;
