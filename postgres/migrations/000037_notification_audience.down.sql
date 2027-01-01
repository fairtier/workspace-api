-- Back to 000036: an older release has no audience and shows every row to
-- every member, so the administrators' notifications are deleted first, or
-- the older release would show them (a workspace-owned token's prefix
-- among them) to everyone. What is lost is only those notifications: the
-- older release raises its own token-expiry reminder again, for every
-- member and without the prefix, at its next pass.
DELETE FROM notifications WHERE audience <> 'members';
ALTER TABLE notifications DROP COLUMN IF EXISTS audience;
