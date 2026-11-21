CREATE TABLE IF NOT EXISTS api_keys (
    system_id TEXT NOT NULL REFERENCES systems(id),
    api_key TEXT NOT NULL PRIMARY KEY,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    last_used_at TIMESTAMP WITH TIME ZONE,
    last_used_ip TEXT,
    description TEXT
);

CREATE INDEX IF NOT EXISTS api_keys_system_id ON api_keys(system_id);

INSERT INTO api_keys (system_id, api_key, description)
SELECT id, api_key, name
FROM systems
WHERE api_key IS NOT NULL AND api_key <> '';

ALTER TABLE systems DROP COLUMN api_key;
