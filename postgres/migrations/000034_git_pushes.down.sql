-- Keeps git_pushes and its rows: it is evidence of the audit trail, and an
-- older release never touches a table it does not know; going up again finds
-- it (the up migration creates it only if it is missing). To really drop it,
-- do it by hand: DROP TABLE git_pushes;
--
-- The webhook records go: the older release serves no push route, so the
-- hooks in Gitea get 404s until it is gone. Going up again finds hooks at its
-- address that no record names, deletes them and makes new ones.
DROP TABLE IF EXISTS git_push_webhooks;
