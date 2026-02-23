-- Perp Trade table for storing perpetual futures trade data
CREATE TABLE IF NOT EXISTS perp_trade (
    -- Network and Exchange identifiers
    network VARCHAR(32) NOT NULL,
    exchange VARCHAR(32) NOT NULL,

    -- Pool/Pair identifier
    pool_id VARCHAR(128) NOT NULL,

    -- Unique trade identifier
    tid VARCHAR(128) NOT NULL,

    -- Transaction hash
    tx_hash VARCHAR(128) NOT NULL,

    -- Price (Base in USD)
    px NUMERIC(38, 18) NOT NULL,

    -- Price (Base in Quote)
    quote_px NUMERIC(38, 18) NOT NULL,

    -- Size (Base amount)
    sz NUMERIC(38, 18) NOT NULL,

    -- Volume (px * sz)
    volume NUMERIC(38, 18) NOT NULL,

    -- Base token identifier
    base VARCHAR(128) NOT NULL,

    -- Quote token identifier
    quote VARCHAR(128) NOT NULL,

    -- Trader address
    trader VARCHAR(128) NOT NULL,

    -- Maker address (optional)
    maker VARCHAR(128),

    -- Taker address (optional)
    taker VARCHAR(128),

    -- Side: 1 = Bid (Buy), 2 = Ask (Sell)
    side SMALLINT NOT NULL,

    -- Perp specific fields
    -- Leverage (optional)
    leverage SMALLINT,

    -- Direction: open_long, open_short, close_long, close_short
    dir VARCHAR(32),

    -- Margin mode: cross, isolated
    margin_mode VARCHAR(16) NOT NULL,

    -- Fee amount
    fee NUMERIC(38, 18) NOT NULL,

    -- Fee token identifier
    fee_token VARCHAR(128) NOT NULL,

    -- Block number
    block_number BIGINT NOT NULL,

    -- Timestamp in milliseconds
    timestamp_millis BIGINT NOT NULL,

    -- Primary key
    PRIMARY KEY (network, exchange, pool_id, tid)
);

-- Index for time-based queries
CREATE INDEX IF NOT EXISTS idx_perp_trade_pool_timestamp
ON perp_trade (network, exchange, pool_id, timestamp_millis);

-- Index for block-based queries
CREATE INDEX IF NOT EXISTS idx_perp_trade_block
ON perp_trade (network, block_number);

-- Index for trader queries
CREATE INDEX IF NOT EXISTS idx_perp_trade_trader
ON perp_trade (network, trader);

-- Index for transaction hash lookup
CREATE INDEX IF NOT EXISTS idx_perp_trade_tx_hash
ON perp_trade (network, tx_hash);

-- Index for base/quote token queries
CREATE INDEX IF NOT EXISTS idx_perp_trade_tokens
ON perp_trade (network, base, quote);


