-- Who owns an access token: 'person' (user_sub, the person who minted it; the
-- token acts as them and ends when they leave the workspace) or 'workspace'
-- (the workspace itself, for a CI job or an IaC run; user_sub is then only
-- who created it, and the token survives their removal). Every token before
-- this column was a person's.
ALTER TABLE access_tokens
    ADD COLUMN owner_kind TEXT NOT NULL DEFAULT 'person'
        CHECK (owner_kind IN ('person', 'workspace'));
