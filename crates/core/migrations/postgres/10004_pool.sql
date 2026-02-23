-- Pool table for storing trading pair/pool data
CREATE TABLE IF NOT EXISTS pool (
    -- Network and Exchange identifiers
    network VARCHAR(32) NOT NULL,
    exchange VARCHAR(32) NOT NULL,

    -- Pool/Pair identifier
    pool_id VARCHAR(128) NOT NULL,

    -- Base token identifier
    base_id VARCHAR(128) NOT NULL,

    -- Base token symbol
    base_symbol VARCHAR(128) NOT NULL,

    -- Quote token identifier
    quote_id VARCHAR(128) NOT NULL,

    -- Quote token symbol
    quote_symbol VARCHAR(128) NOT NULL,

    -- Pool creation timestamp in milliseconds
    created_at BIGINT,

    -- Last update timestamp in milliseconds
    updated_at BIGINT,

    -- Pool creator address
    creator VARCHAR(128),

    -- Additional JSON info
    additional_info JSONB NOT NULL DEFAULT '{}',

    -- Primary key
    PRIMARY KEY (network, exchange, pool_id)
);

-- Index for base/quote token queries (combined)
CREATE INDEX IF NOT EXISTS idx_pool_tokens
ON pool (network, base_id, quote_id);

-- Index for querying pools by base token
-- Useful for finding all pools where a token is the base (e.g., token_with_pools query)
CREATE INDEX IF NOT EXISTS idx_pool_base
ON pool (network, base_id);

-- Index for querying pools by quote token
-- Useful for finding all pools where a token is the quote
CREATE INDEX IF NOT EXISTS idx_pool_quote
ON pool (network, quote_id);

-- Index for creator queries
CREATE INDEX IF NOT EXISTS idx_pool_creator
ON pool (network, creator);

