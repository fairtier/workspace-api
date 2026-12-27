-- Every push (README § "The audit trail", "Who pushed"; workspace/git_push.go).
-- git_pushes (000034) keeps one row per commit and range, so a push repeated
-- after it was undone (A→B, B→A, A→B, perhaps by another account) adds no row
-- there, and its unique key cannot change (000034's forward-only rule). This
-- table keeps one row per push the workspace took in: each signed delivery
-- and each push a gap filled in from the activity feed. A commit's pushes are
-- the events whose range (repo, ref, before, after) has a git_pushes row of
-- the commit.
--
-- git_push_events is evidence of the audit trail and FORWARD-ONLY like
-- audit_events and git_pushes: the down migration keeps it, its rows and its
-- triggers, so this creation is idempotent. A later change may only add
-- (nullable or defaulted) columns or indexes, never drop, rename or narrow.
CREATE TABLE IF NOT EXISTS git_push_events (
    id             BIGSERIAL PRIMARY KEY,
    customer_slug  TEXT NOT NULL,
    repo           TEXT NOT NULL,
    -- The ref the push moved (refs/heads/<branch>, refs/tags/<tag>).
    ref            TEXT NOT NULL,
    before_sha     TEXT NOT NULL,
    after_sha      TEXT NOT NULL,
    -- ref is the repository's default branch.
    default_branch BOOLEAN NOT NULL DEFAULT false,
    -- The Gitea account that pushed. NULL and '': not known (a feed entry the
    -- workspace's user cannot see).
    pusher_id      BIGINT,
    pusher_login   TEXT NOT NULL DEFAULT '',
    -- webhook: a signed delivery. feed: a missed delivery filled from the
    -- repository's activity feed (unverified when pusher_login is '').
    source         TEXT NOT NULL CHECK (source IN ('webhook', 'feed')),
    -- X-Gitea-Delivery; '' for a feed event.
    delivery       TEXT NOT NULL DEFAULT '',
    received_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- A signed delivery that arrived after a gap filled its push in from the
    -- feed names the feed event it stands for: the feed event is then not
    -- read. Never updated: the late delivery is a row of its own.
    supersedes     BIGINT
);
CREATE INDEX IF NOT EXISTS git_push_events_range ON git_push_events (customer_slug, repo, ref, before_sha, after_sha);
CREATE INDEX IF NOT EXISTS git_push_events_supersedes ON git_push_events (supersedes) WHERE supersedes IS NOT NULL;
CREATE INDEX IF NOT EXISTS git_push_events_received ON git_push_events (received_at);

-- Append-only: no UPDATE at all, a DELETE only from the retention sweep,
-- which sets fairtier.audit_prune ('on', SET LOCAL) in its own transaction,
-- as for audit_events and git_pushes. It guards against this application's
-- own bugs, not against whoever owns the database.
CREATE OR REPLACE FUNCTION git_push_events_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF current_setting('fairtier.audit_prune', true) IS DISTINCT FROM 'on' THEN
            RAISE EXCEPTION 'git_push_events is append-only: only the retention sweep deletes';
        END IF;
        RETURN OLD;
    END IF;
    RAISE EXCEPTION 'git_push_events is append-only: a row is never updated (row %)', OLD.id;
END;
$$;

DROP TRIGGER IF EXISTS git_push_events_append_only ON git_push_events;
CREATE TRIGGER git_push_events_append_only BEFORE UPDATE OR DELETE ON git_push_events
    FOR EACH ROW EXECUTE FUNCTION git_push_events_guard();

-- TRUNCATE skips row triggers: refused outright.
CREATE OR REPLACE FUNCTION git_push_events_no_truncate() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'git_push_events is append-only: TRUNCATE is refused';
END;
$$;

DROP TRIGGER IF EXISTS git_push_events_no_truncate ON git_push_events;
CREATE TRIGGER git_push_events_no_truncate BEFORE TRUNCATE ON git_push_events
    FOR EACH STATEMENT EXECUTE FUNCTION git_push_events_no_truncate();

-- The account that pushed each ref's last push: the same range again by
-- another account (after an undo whose delivery was missed) is a push of its
-- own, not a Resend. Bookkeeping like the rest of git_push_heads; filled
-- below from the push's event.
ALTER TABLE git_push_heads ADD COLUMN IF NOT EXISTS pusher_id BIGINT;

-- The pushes git_pushes already holds, one event per push as 0.101 to 0.103
-- stored them (its rows share the range, the pusher and the delivery), at
-- the time its first row was received. A push repeated after it was undone
-- left no row and has no event. Going up again after a down adds only the
-- pushes stored meanwhile; a signed push whose rows the older release
-- upgraded from a feed event's supersedes that event, as 0.104 records it.
INSERT INTO git_push_events (customer_slug, repo, ref, before_sha, after_sha, default_branch,
                             pusher_id, pusher_login, source, delivery, received_at, supersedes)
SELECT p.customer_slug, p.repo, p.ref, p.before_sha, p.after_sha, bool_or(p.default_branch),
       p.pusher_id, p.pusher_login, p.source, p.delivery, min(p.received_at),
       CASE WHEN p.source = 'webhook' THEN (
           SELECT f.id FROM git_push_events f
            WHERE f.customer_slug = p.customer_slug AND f.repo = p.repo AND f.ref = p.ref
              AND f.before_sha = p.before_sha AND f.after_sha = p.after_sha AND f.source = 'feed'
              AND (f.pusher_id IS NULL OR f.pusher_id = p.pusher_id)
              AND NOT EXISTS (SELECT 1 FROM git_push_events s WHERE s.supersedes = f.id)
            ORDER BY f.id DESC LIMIT 1) END
  FROM git_pushes p
 WHERE NOT EXISTS (
       SELECT 1 FROM git_push_events e
        WHERE e.customer_slug = p.customer_slug AND e.repo = p.repo AND e.ref = p.ref
          AND e.before_sha = p.before_sha AND e.after_sha = p.after_sha
          AND e.pusher_id IS NOT DISTINCT FROM p.pusher_id AND e.pusher_login = p.pusher_login
          AND e.source = p.source AND e.delivery = p.delivery)
 GROUP BY p.customer_slug, p.repo, p.ref, p.before_sha, p.after_sha, p.pusher_id, p.pusher_login, p.source, p.delivery
 ORDER BY min(p.received_at), min(p.id);

-- Every head, also one 0.104 wrote before a down: 0.103.x moves a head
-- without its pusher, which would leave the column naming an older push.
UPDATE git_push_heads h
   SET pusher_id = (SELECT e.pusher_id FROM git_push_events e
                     WHERE e.customer_slug = h.customer_slug AND e.repo = h.repo AND e.ref = h.ref
                       AND e.before_sha = h.before_sha AND e.after_sha = h.after_sha
                       AND e.source = 'webhook' AND e.delivery = h.delivery
                     ORDER BY e.id DESC LIMIT 1)
 WHERE h.delivery <> '';
