-- Workspace as code, step 2: a version on every resource, so that an update or
-- a delete made against an older read is refused instead of overwriting a
-- change the caller never saw.
--
-- One sequence for every kind: a version is never handed out twice, so a
-- resource deleted and made again under the same name never takes a version
-- an old read still holds, and versions order changes across resources (the
-- audit trail's before and after).
-- IF NOT EXISTS: a rollback keeps the sequence (see the down migration), so
-- going up again continues from where it was and never hands out a version
-- a client may still hold.
CREATE SEQUENCE IF NOT EXISTS resource_version_seq;

-- The version moves on any change to the row except in the columns a
-- trigger names (TG_ARGV): its own, updated_at, and bookkeeping that is not
-- the resource's state. A column added later counts unless it is named
-- there, so forgetting one costs a needless conflict, never a missed change.
-- Writing version at all (any value) asks for a new one: that is how a child
-- row (a workflow step) moves its parent's. Nothing else ever sets it.
CREATE FUNCTION resource_version_bump() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.version IS DISTINCT FROM OLD.version
       OR (to_jsonb(NEW) - TG_ARGV) IS DISTINCT FROM (to_jsonb(OLD) - TG_ARGV) THEN
        NEW.version := nextval('resource_version_seq');
    END IF;
    RETURN NEW;
END;
$$;

-- ADD COLUMN with a volatile default fills every existing row with its own
-- value.
ALTER TABLE pipelines ADD COLUMN version BIGINT NOT NULL DEFAULT nextval('resource_version_seq');
ALTER TABLE transformations ADD COLUMN version BIGINT NOT NULL DEFAULT nextval('resource_version_seq');
ALTER TABLE workflows ADD COLUMN version BIGINT NOT NULL DEFAULT nextval('resource_version_seq');
ALTER TABLE connections ADD COLUMN version BIGINT NOT NULL DEFAULT nextval('resource_version_seq');
ALTER TABLE warehouses ADD COLUMN version BIGINT NOT NULL DEFAULT nextval('resource_version_seq');

-- The blob SHA of a box-managed .credentials.age file (credentials_external)
-- as the adopt pass last saw it, '' while the file is the workspace's own or
-- absent. Those credentials live only in git, so without it a second commit
-- to the file would change the pipeline and not its version.
ALTER TABLE pipelines ADD COLUMN credentials_external_sha TEXT NOT NULL DEFAULT '';

-- credentials_render_pending is the mirror's to-do mark (000023), not state.
CREATE TRIGGER pipelines_version BEFORE UPDATE ON pipelines
    FOR EACH ROW EXECUTE FUNCTION resource_version_bump('version', 'updated_at', 'credentials_render_pending');
CREATE TRIGGER transformations_version BEFORE UPDATE ON transformations
    FOR EACH ROW EXECUTE FUNCTION resource_version_bump('version', 'updated_at');
CREATE TRIGGER workflows_version BEFORE UPDATE ON workflows
    FOR EACH ROW EXECUTE FUNCTION resource_version_bump('version', 'updated_at');
CREATE TRIGGER connections_version BEFORE UPDATE ON connections
    FOR EACH ROW EXECUTE FUNCTION resource_version_bump('version', 'updated_at');
CREATE TRIGGER warehouses_version BEFORE UPDATE ON warehouses
    FOR EACH ROW EXECUTE FUNCTION resource_version_bump('version', 'updated_at');

-- A workflow's steps are part of it: any change to them moves the workflow's
-- version. A delete cascading from the workflow finds no row to move.
CREATE FUNCTION workflow_steps_version_bump() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP IN ('UPDATE', 'DELETE') THEN
        UPDATE workflows SET version = 0 WHERE id = OLD.workflow_id;
    END IF;
    IF TG_OP IN ('INSERT', 'UPDATE') THEN
        UPDATE workflows SET version = 0 WHERE id = NEW.workflow_id;
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER workflow_steps_version AFTER INSERT OR UPDATE OR DELETE ON workflow_steps
    FOR EACH ROW EXECUTE FUNCTION workflow_steps_version_bump();
