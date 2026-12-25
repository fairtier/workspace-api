-- The older release has no versions and checks none; a client's version is
-- simply ignored by it. The sequence stays: going up again numbers every row
-- afresh from where it left off, so no version is handed out twice and a
-- version a client kept from before the rollback can only conflict.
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
