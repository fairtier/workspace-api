-- Back to one name per pipeline: the display name becomes the name again (it
-- stayed unique for this). A release before names renders each pipeline at
-- the slug of that name, so a file whose stem was not that slug moves.
DROP TRIGGER pipelines_name_immutable ON pipelines;
DROP FUNCTION pipelines_name_immutable();
ALTER TABLE pipelines DROP CONSTRAINT pipelines_name_label;
ALTER TABLE pipelines DROP CONSTRAINT pipelines_customer_slug_name_key;
ALTER TABLE pipelines DROP COLUMN name;
ALTER TABLE pipelines RENAME CONSTRAINT pipelines_customer_slug_display_name_key
    TO pipelines_customer_slug_name_key;
ALTER TABLE pipelines RENAME COLUMN display_name TO name;
