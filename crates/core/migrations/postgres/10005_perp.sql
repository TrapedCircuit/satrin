-- Perp table for storing perpetual trading pairs
CREATE TABLE IF NOT EXISTS perp (
    -- Network and Exchange identifiers
    network VARCHAR(32) NOT NULL,
    exchange VARCHAR(32) NOT NULL,

    -- Pair identifier
    pool_id VARCHAR(128) NOT NULL,

    -- Base token identifier
    base_id VARCHAR(128) NOT NULL,

    -- Base token symbol
    base_symbol VARCHAR(128) NOT NULL,

    -- Quote token identifier
    quote_id VARCHAR(128) NOT NULL,

    -- Quote token symbol
    quote_symbol VARCHAR(128) NOT NULL,

    -- Maximum leverage allowed
    max_leverage BIGINT NOT NULL,

    -- Whether only isolated margin is supported
    only_isolated BOOLEAN,

    -- Funding rate settlement interval (e.g., 1h, 8h)
    funding_interval VARCHAR(16),

    -- Size decimals for trading
    sz_decimals SMALLINT NOT NULL,

    -- Pair creation timestamp in milliseconds
    created_at BIGINT,

    -- Last update timestamp in milliseconds
    updated_at BIGINT,

    -- Pair creator address
    creator VARCHAR(128),

    -- Additional JSON info
    additional_info JSONB NOT NULL DEFAULT '{}',

    -- Primary key
    PRIMARY KEY (network, exchange, pool_id)
);

-- Index for base/quote token queries
CREATE INDEX IF NOT EXISTS idx_perp_tokens
ON perp (network, base_id, quote_id);

-- Index for querying pairs by base token
CREATE INDEX IF NOT EXISTS idx_perp_base
ON perp (network, base_id);

-- Index for querying pairs by quote token
CREATE INDEX IF NOT EXISTS idx_perp_quote
ON perp (network, quote_id);

-- Index for creator queries
CREATE INDEX IF NOT EXISTS idx_perp_creator
ON perp (network, creator);


