-- Create pg_pair table for storing key-value pairs with prefix
CREATE TABLE IF NOT EXISTS pg_kv (
    prefix VARCHAR(256) NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (prefix, key)
);

-- Create index on prefix for efficient queries by map
CREATE INDEX idx_pg_kv_prefix ON pg_kv(prefix);

