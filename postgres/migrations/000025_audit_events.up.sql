-- Workspace as code, step 6: one audit trail. Every change to the workspace's
-- configuration made through workspace-api, by any client (Console, API,
-- MCP, git), is a row here; so is an MCP tool call made by an agent's
-- credential (category access). README § "The audit trail".
--
-- FORWARD-ONLY, and every later migration of this table must be too: the
-- down migration keeps the table and its rows (a rollback must not delete
-- the audit trail, and an older binary ignores a table it does not know), so
-- this up migration is idempotent and finds the table again after a down. A
-- later change to audit_events may only ADD COLUMN IF NOT EXISTS (nullable or
-- defaulted), CREATE INDEX IF NOT EXISTS or CREATE OR REPLACE the trigger
-- function; never a drop, a rename or a type change.
CREATE TABLE IF NOT EXISTS audit_events (
    -- UUIDv7, made in Go: time-ordered, so it is the page cursor too. The
    -- FairTier-Event trailer of a commit names it.
    id               UUID PRIMARY KEY,
    customer_slug    TEXT NOT NULL,
    -- A commit a request caused for a file other than its own resource (a
    -- converge re-rendering a workflow after a pipeline's save) is its own
    -- event, a child of the request's.
    parent_id        UUID,
    occurred_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at      TIMESTAMPTZ,
    category         TEXT NOT NULL,              -- change | credential | access | system
    action           TEXT NOT NULL,              -- pipeline.update, repo_file.put, mcp.run_query, git.adopt ...
    procedure        TEXT NOT NULL DEFAULT '',   -- the RPC, HTTP route or MCP tool
    outcome          TEXT NOT NULL,              -- pending | ok | denied | invalid | conflict | failed | unknown
    error_code       TEXT NOT NULL DEFAULT '',   -- the Connect code, never an error's text
    actor_kind       TEXT NOT NULL,              -- person | token | git | system
    actor_id         TEXT NOT NULL DEFAULT '',   -- Casdoor sub | ftw-token:<id> | '' | component
    actor_label      TEXT NOT NULL DEFAULT '',   -- the name at the time, copied on purpose
    credential_kind  TEXT NOT NULL,              -- sign_in | access_token | oauth_grant | git_push | none
    credential_id    TEXT NOT NULL DEFAULT '',   -- token id | OAuth client id
    credential_label TEXT NOT NULL DEFAULT '',
    client           TEXT NOT NULL,              -- console | api | mcp | git | system
    user_agent       TEXT NOT NULL DEFAULT '',   -- as sent: claimed, never trusted
    client_ip        INET,                       -- from the trusted proxy's header, when one is configured
    trace_id         TEXT NOT NULL DEFAULT '',
    correlation_id   TEXT NOT NULL DEFAULT '',   -- X-FairTier-Change-Id as sent: claimed
    resource_kind    TEXT NOT NULL DEFAULT '',
    resource_name    TEXT NOT NULL DEFAULT '',   -- the immutable slug, or <repo>:<path> for a file
    resource_uid     TEXT NOT NULL DEFAULT '',
    version_before   TEXT,
    version_after    TEXT,
    commits          TEXT[] NOT NULL DEFAULT '{}',
    detail           JSONB NOT NULL DEFAULT '{}' -- bounded in Go; never a value, a body or SQL text
);

CREATE INDEX IF NOT EXISTS audit_events_recent ON audit_events (customer_slug, id DESC);
CREATE INDEX IF NOT EXISTS audit_events_resource ON audit_events (customer_slug, resource_kind, resource_name, id DESC)
    WHERE resource_kind <> '';
CREATE INDEX IF NOT EXISTS audit_events_uid ON audit_events (customer_slug, resource_uid, id DESC)
    WHERE resource_uid <> '';
CREATE INDEX IF NOT EXISTS audit_events_credential ON audit_events (customer_slug, credential_id, id DESC)
    WHERE credential_id <> '';
CREATE INDEX IF NOT EXISTS audit_events_actor ON audit_events (customer_slug, actor_id, id DESC);
CREATE INDEX IF NOT EXISTS audit_events_parent ON audit_events (parent_id) WHERE parent_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS audit_events_pending ON audit_events (occurred_at) WHERE outcome = 'pending';
-- "Which event made or adopted commit X": the adopt pass asks it before it
-- calls a commit foreign, and a trailer is verified with it.
CREATE INDEX IF NOT EXISTS audit_events_commits ON audit_events USING GIN (commits);
-- The retention sweep deletes by age within a category.
CREATE INDEX IF NOT EXISTS audit_events_age ON audit_events (category, occurred_at);

-- Append-only, enforced here: it guards against this application's own bugs,
-- not against whoever owns the database (a superuser can drop the trigger).
--   * An UPDATE completes a pending row, once: only from outcome 'pending',
--     and only the columns a completion fills in.
--   * A DELETE is the retention sweep's, which sets fairtier.audit_prune
--     ('on', SET LOCAL) in its own transaction.
CREATE OR REPLACE FUNCTION audit_events_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF current_setting('fairtier.audit_prune', true) IS DISTINCT FROM 'on' THEN
            RAISE EXCEPTION 'audit_events is append-only: only the retention sweep deletes';
        END IF;
        RETURN OLD;
    END IF;
    IF OLD.outcome <> 'pending' THEN
        RAISE EXCEPTION 'audit_events is append-only: event % is already complete', OLD.id;
    END IF;
    IF NEW.outcome = 'pending' THEN
        RAISE EXCEPTION 'audit_events is append-only: a completion must end event %', OLD.id;
    END IF;
    IF (to_jsonb(NEW) - ARRAY['outcome', 'finished_at', 'error_code', 'version_before', 'version_after',
                              'commits', 'detail', 'resource_uid', 'resource_name'])
       IS DISTINCT FROM
       (to_jsonb(OLD) - ARRAY['outcome', 'finished_at', 'error_code', 'version_before', 'version_after',
                              'commits', 'detail', 'resource_uid', 'resource_name']) THEN
        RAISE EXCEPTION 'audit_events is append-only: a completion may not change who, what or when';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS audit_events_append_only ON audit_events;
CREATE TRIGGER audit_events_append_only BEFORE UPDATE OR DELETE ON audit_events
    FOR EACH ROW EXECUTE FUNCTION audit_events_guard();

-- TRUNCATE skips row triggers: refused outright.
CREATE OR REPLACE FUNCTION audit_events_no_truncate() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'audit_events is append-only: TRUNCATE is refused';
END;
$$;

DROP TRIGGER IF EXISTS audit_events_no_truncate ON audit_events;
CREATE TRIGGER audit_events_no_truncate BEFORE TRUNCATE ON audit_events
    FOR EACH STATEMENT EXECUTE FUNCTION audit_events_no_truncate();
