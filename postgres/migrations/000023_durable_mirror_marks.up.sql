-- What the adopt passes kept in memory until now, so a restart or a failed
-- converge loses neither.
--
-- pending_display_name: the display name an imported transformation's or
-- workflow's file asks for while another one holds it (typically the one
-- whose file the same commit removed, deleted only after the import). The
-- deletion pass gives it out once it is free, and the render keeps the file
-- saying it meanwhile; a name whose holder is not on its way out is reported
-- once and dropped. '' when nothing waits.
ALTER TABLE transformation_definition_renders
    ADD COLUMN pending_display_name TEXT NOT NULL DEFAULT '';
ALTER TABLE workflow_definition_renders
    ADD COLUMN pending_display_name TEXT NOT NULL DEFAULT '';

-- credentials_render_pending: an adopt pass attached a connection to the
-- pipeline, whose .credentials.age file carries the connection's token only
-- once a converge renders it. Set before the attach is written, cleared by
-- the converge that renders the workspace's files.
ALTER TABLE pipelines
    ADD COLUMN credentials_render_pending BOOLEAN NOT NULL DEFAULT false;
