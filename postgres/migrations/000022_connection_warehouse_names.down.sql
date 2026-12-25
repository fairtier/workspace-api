-- Back to one name per connection: the display name becomes the name again
-- (it stayed unique for this). The older release renders every pipeline
-- file's connection: line from it again on its startup converge. A pipeline
-- that needs a connection and names it by slug keeps the slug, which the
-- older release looks up as a name.
DROP TABLE warehouses;

DROP TRIGGER connections_name_immutable ON connections;
DROP FUNCTION connections_name_immutable();
ALTER TABLE connections DROP CONSTRAINT connections_name_label;
ALTER TABLE connections DROP CONSTRAINT connections_customer_slug_name_key;
ALTER TABLE connections DROP COLUMN name;
ALTER TABLE connections RENAME CONSTRAINT connections_customer_slug_display_name_key
    TO connections_customer_slug_name_key;
ALTER TABLE connections RENAME COLUMN display_name TO name;
