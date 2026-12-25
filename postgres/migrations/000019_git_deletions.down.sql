DROP TRIGGER transformations_live_trigger_pipeline ON transformations;
DROP TRIGGER workflow_steps_live_pipeline ON workflow_steps;
DROP FUNCTION references_live_pipeline();
ALTER TABLE transformation_definition_renders
    DROP COLUMN deletion_refused,
    DROP COLUMN deletion_held;
ALTER TABLE pipeline_definition_renders
    DROP COLUMN deletion_refused,
    DROP COLUMN deletion_held;
