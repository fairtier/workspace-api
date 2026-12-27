-- git_pushes (000034) is evidence of the audit trail: append-only like
-- audit_events (000025), enforced here. It guards against this application's
-- own bugs, not against whoever owns the database (a superuser can drop the
-- trigger).
--   * An UPDATE is the one a signed delivery makes to the rows a gap filled
--     in from the activity feed for the same push: only from source 'feed'
--     to 'webhook', and only the pusher and the delivery.
--   * A DELETE is the retention sweep's, which sets fairtier.audit_prune
--     ('on', SET LOCAL) in its own transaction, as for audit_events.
CREATE OR REPLACE FUNCTION git_pushes_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF current_setting('fairtier.audit_prune', true) IS DISTINCT FROM 'on' THEN
            RAISE EXCEPTION 'git_pushes is append-only: only the retention sweep deletes';
        END IF;
        RETURN OLD;
    END IF;
    IF OLD.source <> 'feed' OR NEW.source <> 'webhook' THEN
        RAISE EXCEPTION 'git_pushes is append-only: only a signed delivery replaces a feed row (row %)', OLD.id;
    END IF;
    IF (to_jsonb(NEW) - ARRAY['pusher_id', 'pusher_login', 'source', 'delivery'])
       IS DISTINCT FROM
       (to_jsonb(OLD) - ARRAY['pusher_id', 'pusher_login', 'source', 'delivery']) THEN
        RAISE EXCEPTION 'git_pushes is append-only: a signed delivery may change only who pushed (row %)', OLD.id;
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS git_pushes_append_only ON git_pushes;
CREATE TRIGGER git_pushes_append_only BEFORE UPDATE OR DELETE ON git_pushes
    FOR EACH ROW EXECUTE FUNCTION git_pushes_guard();

-- TRUNCATE skips row triggers: refused outright.
CREATE OR REPLACE FUNCTION git_pushes_no_truncate() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'git_pushes is append-only: TRUNCATE is refused';
END;
$$;

DROP TRIGGER IF EXISTS git_pushes_no_truncate ON git_pushes;
CREATE TRIGGER git_pushes_no_truncate BEFORE TRUNCATE ON git_pushes
    FOR EACH STATEMENT EXECUTE FUNCTION git_pushes_no_truncate();

-- The last push the workspace took in for each ref: what the next delivery's
-- before is compared with (a gap, a redelivery of this push, or a delivery
-- older than it). Bookkeeping, not evidence: it moves with every delivery
-- and is not pruned. Before this table it was the ref's newest git_pushes
-- row, which a repeated push (A→B, B→A, A→B: the third's rows are already
-- stored) or a replayed old delivery left wrong.
CREATE TABLE IF NOT EXISTS git_push_heads (
    customer_slug TEXT NOT NULL,
    repo          TEXT NOT NULL,
    ref           TEXT NOT NULL,
    before_sha    TEXT NOT NULL,
    after_sha     TEXT NOT NULL,
    -- X-Gitea-Delivery of the push.
    delivery      TEXT NOT NULL DEFAULT '',
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (customer_slug, repo, ref)
);

-- Each ref's head as 0.101 read it: its newest row.
INSERT INTO git_push_heads (customer_slug, repo, ref, before_sha, after_sha, delivery, updated_at)
SELECT DISTINCT ON (customer_slug, repo, ref) customer_slug, repo, ref, before_sha, after_sha, delivery, received_at
  FROM git_pushes
 ORDER BY customer_slug, repo, ref, id DESC
ON CONFLICT DO NOTHING;
