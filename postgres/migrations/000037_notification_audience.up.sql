-- Who in the workspace a notification is for. 'members' (every row before
-- this migration, and the default): every member and every client acting
-- for one. 'admins': workspace administrators signed in as themselves only
-- (workspace.AudienceAdmins); the first is the reminder before a
-- workspace-owned access token expires, which names the token's prefix.
-- The read state stays the workspace's, one per row.
ALTER TABLE notifications
    ADD COLUMN audience TEXT NOT NULL DEFAULT 'members'
        CONSTRAINT notifications_audience_check CHECK (audience IN ('members', 'admins'));
