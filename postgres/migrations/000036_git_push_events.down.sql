-- Keeps git_push_events, its rows and its triggers: it is evidence of the
-- audit trail (forward-only, like audit_events and git_pushes), and an older
-- release never touches a table it does not know, so nothing of it is in its
-- way. Its rows past the retention wait until a release that knows the table
-- prunes them; going up again adds an event for each push stored meanwhile.
-- To really drop it, do it by hand: DROP TABLE git_push_events;
-- git_push_heads.pusher_id stays too: 0.103.x neither reads nor writes it,
-- and going up again sets it anew on every head.
SELECT 1;
