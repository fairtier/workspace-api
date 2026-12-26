-- Workspace as code, step 3: complete the operations. What a read shows and
-- an update checks for the resources whose state was only partly here.

-- A warehouse's storage credential lives in the catalog, which never returns
-- it; a read shows the fingerprint of the one this API last set (at create or
-- on a rotation), '' when it never set one. A column of the row the version
-- trigger (000024) watches, so a rotation moves the warehouse's version.
ALTER TABLE warehouses ADD COLUMN storage_credential_fingerprint TEXT NOT NULL DEFAULT '';

-- The OAuth client pair gets a version like every other resource (000024's
-- sequence and trigger).
ALTER TABLE customer_oauth_clients ADD COLUMN version BIGINT NOT NULL DEFAULT nextval('resource_version_seq');
CREATE TRIGGER customer_oauth_clients_version BEFORE UPDATE ON customer_oauth_clients
    FOR EACH ROW EXECUTE FUNCTION resource_version_bump('version', 'updated_at', 'updated_by');

-- A repository's push mirror lives in the box's Gitea, which keeps neither
-- the username it was set with nor anything a version could be taken from.
-- This row records what SetPushMirror set: the remote, the username, a
-- fingerprint of the password (never the password, which only Gitea holds),
-- and a version. A mirror with no row (set before this release, or in Gitea
-- directly) reads with no username, no fingerprint and version 0.
CREATE TABLE push_mirrors (
    customer_slug        TEXT NOT NULL,
    repo                 TEXT NOT NULL,
    remote_url           TEXT NOT NULL,
    remote_username      TEXT NOT NULL DEFAULT '',
    password_fingerprint TEXT NOT NULL DEFAULT '',
    version              BIGINT NOT NULL DEFAULT nextval('resource_version_seq'),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (customer_slug, repo)
);
CREATE TRIGGER push_mirrors_version BEFORE UPDATE ON push_mirrors
    FOR EACH ROW EXECUTE FUNCTION resource_version_bump('version', 'updated_at');
