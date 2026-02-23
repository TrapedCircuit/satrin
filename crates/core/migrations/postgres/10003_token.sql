-- Token table for storing token metadata
CREATE TABLE IF NOT EXISTS token (
    -- Network identifier
    network VARCHAR(32) NOT NULL,

    -- Token identifier (address)
    token_id VARCHAR(128) NOT NULL,

    -- Token name
    name VARCHAR(256) NOT NULL,

    -- Token symbol
    symbol VARCHAR(32) NOT NULL,

    -- Token decimals
    decimals SMALLINT NOT NULL,

    -- Circulating supply
    circulating_supply NUMERIC(38, 18) NOT NULL,

    -- Total supply
    total_supply NUMERIC(38, 18) NOT NULL,

    -- Token creation timestamp in milliseconds
    created_at BIGINT,

    -- Last update timestamp in milliseconds
    updated_at BIGINT,

    -- Token creator address
    creator VARCHAR(128),

    -- Token image URL
    image_url VARCHAR(512),

    -- Additional JSON info
    additional_info JSONB NOT NULL DEFAULT '{}',

    -- Primary key
    PRIMARY KEY (network, token_id)
);

-- Index for symbol queries
CREATE INDEX IF NOT EXISTS idx_token_symbol
ON token (network, symbol);

-- Index for creator queries
CREATE INDEX IF NOT EXISTS idx_token_creator
ON token (network, creator);

