-- Token table for storing token metadata
CREATE TABLE IF NOT EXISTS token (
    -- Network identifier
    network String,

    -- Token identifier (address)
    token_id String,

    -- Token name
    name String,

    -- Token symbol
    symbol String,

    -- Token decimals
    decimals UInt8,

    -- Circulating supply
    circulating_supply Decimal128(18),

    -- Total supply
    total_supply Decimal128(18),

    -- Token creation timestamp in milliseconds
    created_at Nullable(Int64),

    -- Last update timestamp in milliseconds
    updated_at Nullable(Int64),

    -- Token creator address
    creator Nullable(String),

    -- Token image URL
    image_url Nullable(String),

    -- Additional JSON info
    additional_info String
) ENGINE = ReplacingMergeTree()
ORDER BY (network, token_id)
SETTINGS index_granularity = 8192;

-- Index for symbol queries (set index for exact match on low-cardinality field)
CREATE INDEX IF NOT EXISTS idx_token_symbol
ON token (symbol)
TYPE set(0) GRANULARITY 1;

-- Index for creator queries
CREATE INDEX IF NOT EXISTS idx_token_creator
ON token (network, creator)
TYPE bloom_filter GRANULARITY 1;

-- Index for time-based queries (newest tokens)
CREATE INDEX IF NOT EXISTS idx_token_created
ON token (network, created_at)
TYPE minmax GRANULARITY 1;

