-- Pool table for storing trading pair/pool data
CREATE TABLE IF NOT EXISTS pool (
    -- Network and Exchange identifiers
    network String,
    exchange String,

    -- Pool/Pair identifier
    pool_id String,

    -- Base token identifier
    base_id String,

    -- Base token symbol
    base_symbol String,

    -- Quote token identifier
    quote_id String,

    -- Quote token symbol
    quote_symbol String,

    -- Pool creation timestamp in milliseconds
    created_at Nullable(Int64),

    -- Last update timestamp in milliseconds
    updated_at Nullable(Int64),

    -- Pool creator address
    creator Nullable(String),

    -- Additional JSON info
    additional_info String
) ENGINE = ReplacingMergeTree()
ORDER BY (network, exchange, pool_id)
SETTINGS index_granularity = 8192;

-- Index for base/quote token queries (combined)
CREATE INDEX IF NOT EXISTS idx_pool_tokens
ON pool (network, base_id, quote_id)
TYPE bloom_filter GRANULARITY 1;

-- Index for querying pools by base token
CREATE INDEX IF NOT EXISTS idx_pool_base
ON pool (network, base_id)
TYPE bloom_filter GRANULARITY 1;

-- Index for querying pools by quote token
CREATE INDEX IF NOT EXISTS idx_pool_quote
ON pool (network, quote_id)
TYPE bloom_filter GRANULARITY 1;

-- Index for creator queries
CREATE INDEX IF NOT EXISTS idx_pool_creator
ON pool (network, creator)
TYPE bloom_filter GRANULARITY 1;

-- Index for time-based queries (newest pools)
CREATE INDEX IF NOT EXISTS idx_pool_created
ON pool (network, exchange, created_at)
TYPE minmax GRANULARITY 1;

