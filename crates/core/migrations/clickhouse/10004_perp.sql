-- Perp table for storing perpetual trading pairs
CREATE TABLE IF NOT EXISTS perp (
    -- Network and Exchange identifiers
    network String,
    exchange String,

    -- Pair identifier
    pool_id String,

    -- Base token identifier
    base_id String,

    -- Base token symbol
    base_symbol String,

    -- Quote token identifier
    quote_id String,

    -- Quote token symbol
    quote_symbol String,

    -- Maximum leverage allowed
    max_leverage UInt64,

    -- Whether only isolated margin is supported
    only_isolated Nullable(UInt8),

    -- Funding rate settlement interval (e.g., 1h, 8h)
    funding_interval Nullable(String),

    -- Size decimals for trading
    sz_decimals UInt8,

    -- Pair creation timestamp in milliseconds
    created_at Nullable(Int64),

    -- Last update timestamp in milliseconds
    updated_at Nullable(Int64),

    -- Pair creator address
    creator Nullable(String),

    -- Additional JSON info
    additional_info String
) ENGINE = ReplacingMergeTree()
ORDER BY (network, exchange, pool_id)
SETTINGS index_granularity = 8192;

-- Index for base/quote token queries
CREATE INDEX IF NOT EXISTS idx_perp_tokens
ON perp (network, base_id, quote_id)
TYPE bloom_filter GRANULARITY 1;

-- Index for querying pairs by base token
CREATE INDEX IF NOT EXISTS idx_perp_base
ON perp (network, base_id)
TYPE bloom_filter GRANULARITY 1;

-- Index for querying pairs by quote token
CREATE INDEX IF NOT EXISTS idx_perp_quote
ON perp (network, quote_id)
TYPE bloom_filter GRANULARITY 1;

-- Index for creator queries
CREATE INDEX IF NOT EXISTS idx_perp_creator
ON perp (network, creator)
TYPE bloom_filter GRANULARITY 1;

-- Index for time-based queries
CREATE INDEX IF NOT EXISTS idx_perp_created
ON perp (network, exchange, created_at)
TYPE minmax GRANULARITY 1;


