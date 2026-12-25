-- Whether the pipeline's saved definition came from a file in the box's
-- pipelines repository (the import pass) rather than through this service.
-- The worker checks a credential file without a binding of its own against
-- the destination of the saved definition; for an imported row that
-- definition is whatever the file said, so it vouches for nothing until the
-- credentials are entered in the Console. Rows that exist now were imported
-- or saved before anybody could rely on this, and stay trusted: marking them
-- would stop pipelines that run today.
ALTER TABLE pipelines ADD COLUMN destination_unverified BOOLEAN NOT NULL DEFAULT false;
