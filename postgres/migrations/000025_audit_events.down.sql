-- Deliberately keeps audit_events, its rows, indexes and trigger: a rollback
-- must not delete the audit trail. The older release does not know the
-- table and never touches it; going up again finds it (the up migration is
-- idempotent) and keeps every row. Every later migration of audit_events is
-- forward-only the same way (see the up migration's header). To really drop
-- the trail, do it by hand: DROP TABLE audit_events; DROP FUNCTION
-- audit_events_guard(); DROP FUNCTION audit_events_no_truncate();
SELECT 1;
