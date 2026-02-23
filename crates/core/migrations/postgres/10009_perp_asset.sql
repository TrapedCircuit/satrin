-- Perp Asset table for storing perpetual contract underlying assets
CREATE TABLE IF NOT EXISTS perp_asset (
    -- Network identifier
    network VARCHAR(32) NOT NULL,

    -- Asset identifier
    asset_id VARCHAR(128) NOT NULL,

    -- Asset name
    name VARCHAR(256) NOT NULL,

    -- Asset symbol
    symbol VARCHAR(32) NOT NULL,

    -- Asset decimals
    decimals SMALLINT NOT NULL,

    -- Circulating supply
    circulating_supply NUMERIC(38, 18) NOT NULL,

    -- Total supply
    total_supply NUMERIC(38, 18) NOT NULL,

    -- Asset creation timestamp in milliseconds
    created_at BIGINT,

    -- Last update timestamp in milliseconds
    updated_at BIGINT,

    -- Asset creator address
    creator VARCHAR(128),

    -- Asset image URL
    image_url VARCHAR(512),

    -- Asset class (crypto, forex, equity, commodity, index)
    asset_class VARCHAR(16) NOT NULL,

    -- Additional JSON info
    additional_info JSONB NOT NULL DEFAULT '{}',

    -- Primary key
    PRIMARY KEY (network, asset_id)
);

-- Index for symbol queries
CREATE INDEX IF NOT EXISTS idx_perp_asset_symbol
ON perp_asset (network, symbol);

-- Index for asset class queries
CREATE INDEX IF NOT EXISTS idx_perp_asset_asset_class
ON perp_asset (network, asset_class);

-- Index for creator queries
CREATE INDEX IF NOT EXISTS idx_perp_asset_creator
ON perp_asset (network, creator);


