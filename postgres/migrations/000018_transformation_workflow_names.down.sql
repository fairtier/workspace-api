-- Back to one name per transformation and workflow: the display name becomes
-- the name again (it stayed unique for this). A release before names renders
-- each one at the slug of that name, so a file whose stem was not that slug
-- moves.
DROP TRIGGER workflows_name_immutable ON workflows;
ALTER TABLE workflows DROP CONSTRAINT workflows_name_label;
ALTER TABLE workflows DROP CONSTRAINT workflows_customer_slug_name_key;
ALTER TABLE workflows DROP COLUMN name;
ALTER TABLE workflows RENAME CONSTRAINT workflows_customer_slug_display_name_key
    TO workflows_customer_slug_name_key;
ALTER TABLE workflows RENAME COLUMN display_name TO name;

DROP TRIGGER transformations_name_immutable ON transformations;
ALTER TABLE transformations DROP CONSTRAINT transformations_name_label;
ALTER TABLE transformations DROP CONSTRAINT transformations_customer_slug_name_key;
ALTER TABLE transformations DROP COLUMN name;
ALTER TABLE transformations RENAME CONSTRAINT transformations_customer_slug_display_name_key
    TO transformations_customer_slug_name_key;
ALTER TABLE transformations RENAME COLUMN display_name TO name;

DROP FUNCTION resource_name_immutable();
