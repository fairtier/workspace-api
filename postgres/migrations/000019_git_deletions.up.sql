-- Workspace as code, step 7: a definition file deleted in git deletes its
-- pipeline (archived) or transformation. Two flags on the render bookkeeping,
-- as workflow_definition_renders.deletion_held (migration 000009):
--
--   deletion_held     the file vanished together with others (two or more
--                     definition files of one repository at once); the
--                     resource is kept until the file is back or it is
--                     deleted in the Console.
--   deletion_refused  something still uses the resource (a workflow step, a
--                     transformation's trigger); it is kept, and the deletion
--                     is tried again on every pass.
--
-- A new render (the file written or adopted again) clears both; deleting the
-- resource drops the row.
ALTER TABLE pipeline_definition_renders
    ADD COLUMN deletion_held BOOLEAN NOT NULL DEFAULT false,
    ADD COLUMN deletion_refused BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE transformation_definition_renders
    ADD COLUMN deletion_held BOOLEAN NOT NULL DEFAULT false,
    ADD COLUMN deletion_refused BOOLEAN NOT NULL DEFAULT false;

-- A delete that would leave a dangling reference is refused. Deleting a
-- transformation removes its row, so the foreign keys refuse a reference
-- added concurrently. Archiving a pipeline keeps the row, which the keys
-- still accept; so a new reference to a pipeline must find it live. The row
-- is read FOR KEY SHARE: an archive in progress holds it FOR UPDATE, so this
-- waits for it and then sees it archived.
CREATE FUNCTION references_live_pipeline() RETURNS trigger AS $$
DECLARE
    ref UUID;
BEGIN
    IF TG_TABLE_NAME = 'workflow_steps' THEN
        ref := NEW.pipeline_id;
        IF TG_OP = 'UPDATE' AND NEW.pipeline_id IS NOT DISTINCT FROM OLD.pipeline_id THEN
            RETURN NEW;
        END IF;
    ELSE
        ref := NEW.trigger_after_pipeline_id;
        IF TG_OP = 'UPDATE' AND NEW.trigger_after_pipeline_id IS NOT DISTINCT FROM OLD.trigger_after_pipeline_id THEN
            RETURN NEW;
        END IF;
    END IF;
    IF ref IS NULL THEN
        RETURN NEW;
    END IF;
    PERFORM 1 FROM pipelines WHERE id = ref AND archived_at IS NULL FOR KEY SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'pipeline % is deleted', ref
            USING ERRCODE = 'foreign_key_violation';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER workflow_steps_live_pipeline
    BEFORE INSERT OR UPDATE ON workflow_steps
    FOR EACH ROW EXECUTE FUNCTION references_live_pipeline();
CREATE TRIGGER transformations_live_trigger_pipeline
    BEFORE INSERT OR UPDATE ON transformations
    FOR EACH ROW EXECUTE FUNCTION references_live_pipeline();
