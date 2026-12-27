-- Keeps git_pushes and its rows (000034's rule). The trigger goes: 0.101.x and
-- 0.102.x prune git_pushes without fairtier.audit_prune, and with the trigger in
-- place its whole retention sweep would fail at that step. The heads go too:
-- they read a ref's head from its newest git_pushes row, and going up
-- again fills the table from there.
DROP TRIGGER IF EXISTS git_pushes_append_only ON git_pushes;
DROP TRIGGER IF EXISTS git_pushes_no_truncate ON git_pushes;
DROP FUNCTION IF EXISTS git_pushes_guard();
DROP FUNCTION IF EXISTS git_pushes_no_truncate();
DROP TABLE IF EXISTS git_push_heads;
