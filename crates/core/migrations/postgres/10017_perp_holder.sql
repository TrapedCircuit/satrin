-- Perp Holder table for storing perpetual position holders
CREATE TABLE IF NOT EXISTS perp_holder (
    -- Network and Exchange identifiers
    network VARCHAR(32) NOT NULL,
    exchange VARCHAR(32) NOT NULL,

    -- Perp identifier
    perp_id VARCHAR(128) NOT NULL,

    -- User address
    user_addr VARCHAR(128) NOT NULL,

    -- Net total value (ntl = size * mark_px)
    ntl DOUBLE PRECISION NOT NULL,

    -- Position size (can be negative for short positions)
    size DOUBLE PRECISION NOT NULL,

    -- Entry price
    entry_px DOUBLE PRECISION NOT NULL,

    -- Liquidation price (optional)
    liq_px DOUBLE PRECISION DEFAULT NULL,

    -- Funding
    funding DOUBLE PRECISION NOT NULL,

    -- Last update timestamp in milliseconds
    updated_at BIGINT NOT NULL,

    -- Primary key
    PRIMARY KEY (network, exchange, perp_id, user_addr)
);

-- Index for querying positions by perp
CREATE INDEX IF NOT EXISTS idx_perp_holder_perp
ON perp_holder (network, exchange, perp_id);

-- Index for sorting by ntl (descending for top holders)
CREATE INDEX IF NOT EXISTS idx_perp_holder_ntl
ON perp_holder (network, exchange, perp_id, ntl DESC);

-- Index for sorting by size (for long/short separation)
CREATE INDEX IF NOT EXISTS idx_perp_holder_size
ON perp_holder (network, exchange, perp_id, size DESC);

-- Index for sorting by long positions (size > 0)
CREATE INDEX IF NOT EXISTS idx_perp_holder_is_long
ON perp_holder (network, exchange, perp_id, (size > 0), size DESC);

-- Index for sorting by entry_px
CREATE INDEX IF NOT EXISTS idx_perp_holder_entry_px
ON perp_holder (network, exchange, perp_id, entry_px DESC);

-- Index for sorting by liq_px (for non-null values)
CREATE INDEX IF NOT EXISTS idx_perp_holder_liq_px
ON perp_holder (network, exchange, perp_id, liq_px DESC NULLS LAST);

-- Index for sorting by funding
CREATE INDEX IF NOT EXISTS idx_perp_holder_funding
ON perp_holder (network, exchange, perp_id, funding DESC);

-- Index for querying by update time
CREATE INDEX IF NOT EXISTS idx_perp_holder_updated
ON perp_holder (network, updated_at DESC);
