-- Perp Asset table for storing perpetual contract underlying assets
CREATE TABLE IF NOT EXISTS perp_asset (
    -- Network identifier
    network String,

    -- Asset identifier
    asset_id String,

    -- Asset name
    name String,

    -- Asset symbol
    symbol String,

    -- Asset decimals
    decimals UInt8,

    -- Circulating supply
    circulating_supply Decimal128(18),

    -- Total supply
    total_supply Decimal128(18),

    -- Asset creation timestamp in milliseconds
    created_at Nullable(Int64),

    -- Last update timestamp in milliseconds
    updated_at Nullable(Int64),

    -- Asset creator address
    creator Nullable(String),

    -- Asset image URL
    image_url Nullable(String),

    -- Asset class (crypto, forex, equity, commodity, index)
    asset_class String,

    -- Additional JSON info
    additional_info String
) ENGINE = ReplacingMergeTree()
ORDER BY (network, asset_id)
SETTINGS index_granularity = 8192;

-- Index for symbol queries
CREATE INDEX IF NOT EXISTS idx_perp_asset_symbol
ON perp_asset (symbol)
TYPE set(0) GRANULARITY 1;

-- Index for asset class queries
CREATE INDEX IF NOT EXISTS idx_perp_asset_asset_class
ON perp_asset (asset_class)
TYPE set(0) GRANULARITY 1;

-- Index for creator queries
CREATE INDEX IF NOT EXISTS idx_perp_asset_creator
ON perp_asset (network, creator)
TYPE bloom_filter GRANULARITY 1;

-- Index for time-based queries
CREATE INDEX IF NOT EXISTS idx_perp_asset_created
ON perp_asset (network, created_at)
TYPE minmax GRANULARITY 1;


