DROP INDEX IF EXISTS access_tokens_workspace_idx;
ALTER TABLE access_tokens DROP COLUMN IF EXISTS revoked_reason;
