-- Perp Position table for storing perpetual positions
CREATE TABLE IF NOT EXISTS perp_position (
    -- Network and Exchange identifiers
    network VARCHAR(32) NOT NULL,
    exchange VARCHAR(32) NOT NULL,

    -- Perp identifier
    perp_id VARCHAR(128) NOT NULL,

    -- User address
    user_address VARCHAR(128) NOT NULL,

    -- Base token identifier
    base VARCHAR(128) NOT NULL,

    -- Quote token identifier
    quote VARCHAR(128) NOT NULL,

    -- Position size (can be negative for short positions)
    size NUMERIC NOT NULL,

    -- Entry price
    entry_px NUMERIC NOT NULL,

    -- Leverage (optional)
    leverage SMALLINT,

    -- Margin mode (isolated/cross)
    margin_mode VARCHAR(32) NOT NULL,

    -- Liquidation price (optional)
    liq_px NUMERIC DEFAULT NULL,

    -- Funding (optional)
    funding NUMERIC DEFAULT NULL,

    -- Last update timestamp in milliseconds
    updated_at BIGINT NOT NULL,

    -- Primary key
    PRIMARY KEY (network, exchange, perp_id, user_address)
);

-- Index for querying positions by user
CREATE INDEX IF NOT EXISTS idx_perp_position_user
ON perp_position (network, exchange, user_address);

-- Index for querying positions by perp
CREATE INDEX IF NOT EXISTS idx_perp_position_perp
ON perp_position (network, exchange, perp_id);

-- Index for querying positions by base token
CREATE INDEX IF NOT EXISTS idx_perp_position_base
ON perp_position (network, base);

-- Index for querying positions by quote token
CREATE INDEX IF NOT EXISTS idx_perp_position_quote
ON perp_position (network, quote);

-- Index for querying positions by update time
CREATE INDEX IF NOT EXISTS idx_perp_position_updated
ON perp_position (network, updated_at DESC);
