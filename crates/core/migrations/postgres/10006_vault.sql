-- Vault table for storing vault metadata
CREATE TABLE IF NOT EXISTS vault (
    -- Chain/network identifier
    chain VARCHAR(32) NOT NULL,

    -- Vault name
    name VARCHAR(256) NOT NULL,

    -- Vault description
    description TEXT NOT NULL,

    -- Leader address
    leader VARCHAR(128) NOT NULL,

    -- Vault contract address
    vault_address VARCHAR(128) NOT NULL,

    -- Additional info (JSON)
    additional_info JSONB NOT NULL DEFAULT '{}',

    -- Vault creation timestamp in milliseconds
    create_time BIGINT NOT NULL,

    -- Primary key
    PRIMARY KEY (chain, vault_address)
);

-- Index for leader queries
CREATE INDEX IF NOT EXISTS idx_vault_leader
ON vault (chain, leader);

-- Index for time-based queries (newest vaults first)
CREATE INDEX IF NOT EXISTS idx_vault_create_time
ON vault (chain, create_time DESC);

