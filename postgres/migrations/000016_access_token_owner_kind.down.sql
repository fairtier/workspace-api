-- Rolling back would turn every workspace-owned token into its creator's
-- personal token, acting as them and ending when they leave. Revoke them
-- first, so a rollback never silently changes whom a token acts as.
UPDATE access_tokens SET revoked_at = now(), revoked_reason = 'admin'
    WHERE owner_kind = 'workspace' AND revoked_at IS NULL;
ALTER TABLE access_tokens DROP COLUMN owner_kind;
