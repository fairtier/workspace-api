-- Who pushed (README § "The audit trail", "Git edits";
-- workspace/git_push.go). A git edit's author is what the commit claims; the
-- account that pushed it is what the box's Gitea reports through a signed
-- push webhook on each repository.
--
-- git_pushes is evidence of the audit trail and FORWARD-ONLY like
-- audit_events: the down migration keeps it and its rows, so this creation
-- is idempotent. A later change may only add (nullable or defaulted) columns
-- or indexes, never drop, rename or narrow.
CREATE TABLE IF NOT EXISTS git_pushes (
    id             BIGSERIAL PRIMARY KEY,
    customer_slug  TEXT NOT NULL,
    repo           TEXT NOT NULL,
    -- The ref the push moved (refs/heads/<branch>, refs/tags/<tag>).
    ref            TEXT NOT NULL,
    before_sha     TEXT NOT NULL,
    after_sha      TEXT NOT NULL,
    -- One row per commit the push brought to the ref (listed through the
    -- commits API, never the payload's truncated list); '' for a push that
    -- brought none, which still records the ref's after.
    sha            TEXT NOT NULL DEFAULT '',
    -- ref is the repository's default branch.
    default_branch BOOLEAN NOT NULL DEFAULT false,
    -- The Gitea account that pushed. NULL and '': not known (a missed
    -- delivery whose feed entry the workspace's user cannot see).
    pusher_id      BIGINT,
    pusher_login   TEXT NOT NULL DEFAULT '',
    -- webhook: a signed delivery. feed: a missed delivery filled from the
    -- repository's activity feed (unverified when pusher_login is '').
    source         TEXT NOT NULL CHECK (source IN ('webhook', 'feed')),
    -- X-Gitea-Delivery; '' for a gap's rows.
    delivery       TEXT NOT NULL DEFAULT '',
    received_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (customer_slug, repo, ref, before_sha, after_sha, sha)
);
CREATE INDEX IF NOT EXISTS git_pushes_commit ON git_pushes (customer_slug, repo, sha);
CREATE INDEX IF NOT EXISTS git_pushes_ref ON git_pushes (customer_slug, repo, ref, id DESC);
CREATE INDEX IF NOT EXISTS git_pushes_received ON git_pushes (received_at);

-- The push webhook the workspace made on each repository: the Gitea hook's
-- id, the address it delivers to and the secret it signs with, encrypted
-- with CREDENTIAL_ENCRYPTION_KEY (postgres.WorkspaceEncryptedColumns).
-- Generated here, never in git or anywhere central; Gitea shows it to
-- nobody again.
CREATE TABLE IF NOT EXISTS git_push_webhooks (
    customer_slug TEXT NOT NULL,
    repo          TEXT NOT NULL,
    hook_id       BIGINT NOT NULL,
    url           TEXT NOT NULL,
    secret        TEXT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (customer_slug, repo)
);
