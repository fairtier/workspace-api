-- Why a token was revoked: 'owner' (its owner), 'admin' (a workspace
-- administrator) or 'owner_removed' (its owner left the workspace). Additive
-- and nullable: a revocation recorded before this column existed was always
-- the owner's, and reads as 'owner'.
ALTER TABLE access_tokens ADD COLUMN revoked_reason TEXT;

-- The administrator's list: every token of the workspace, newest first.
CREATE INDEX access_tokens_workspace_idx ON access_tokens (customer_slug, created_at DESC);
