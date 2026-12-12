DROP TABLE IF EXISTS transformation_import_closed;
DROP TABLE IF EXISTS transformation_namespaces;
ALTER TABLE transformations DROP COLUMN IF EXISTS schemas;
