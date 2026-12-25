-- The older release keeps both in memory: a display name still waiting is
-- dropped (the resource keeps its name as its display name), and a pending
-- render is done by its startup converge.
ALTER TABLE pipelines DROP COLUMN credentials_render_pending;
ALTER TABLE workflow_definition_renders DROP COLUMN pending_display_name;
ALTER TABLE transformation_definition_renders DROP COLUMN pending_display_name;
