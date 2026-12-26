-- The workspace's failure webhook (workspace/alert_webhook.go): one address
-- per workspace that a failed pipeline, transformation or workflow run is
-- POSTed to. The address is a secret (a chat webhook's path is its
-- credential), so url holds crypto.Encryptor output, like every other
-- credential column (postgres.WorkspaceEncryptedColumns). It has a version
-- like every other resource (000024's sequence and trigger).
CREATE TABLE alert_webhooks (
    customer_slug TEXT PRIMARY KEY,
    url           TEXT NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_by    TEXT NOT NULL DEFAULT '',
    version       BIGINT NOT NULL DEFAULT nextval('resource_version_seq')
);
CREATE TRIGGER alert_webhooks_version BEFORE UPDATE ON alert_webhooks
    FOR EACH ROW EXECUTE FUNCTION resource_version_bump('version', 'updated_at', 'updated_by');
