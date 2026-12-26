DROP TABLE IF EXISTS push_mirrors;
DROP TRIGGER IF EXISTS customer_oauth_clients_version ON customer_oauth_clients;
ALTER TABLE customer_oauth_clients DROP COLUMN IF EXISTS version;
ALTER TABLE warehouses DROP COLUMN IF EXISTS storage_credential_fingerprint;
