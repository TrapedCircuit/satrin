-- Trade table for storing all trade data
CREATE TABLE IF NOT EXISTS trade (
    -- Network and Exchange identifiers
    network String,
    exchange String,

    -- Pool/Pair identifier
    pool_id String,

    -- Unique trade identifier
    tid String,

    -- Transaction hash
    tx_hash String,

    -- Price (Base in USD)
    px Decimal128(18),

    -- Price (Base in Quote)
    quote_px Decimal128(18),

    -- Size (Base amount)
    sz Decimal128(18),

    -- Volume (px * sz)
    volume Decimal128(18),

    -- Base token identifier
    base String,

    -- Quote token identifier
    quote String,

    -- Trader address
    trader String,

    -- Maker address (optional)
    maker Nullable(String),

    -- Taker address (optional)
    taker Nullable(String),

    -- Side: 1 = Bid (Buy), 2 = Ask (Sell)
    side UInt8,

    -- Fee amount
    fee Decimal128(18),

    -- Fee token identifier
    fee_token String,

    -- Block number
    block_number UInt64,

    -- Timestamp in milliseconds
    timestamp_millis Int64
) ENGINE = ReplacingMergeTree()
ORDER BY (network, exchange, pool_id, timestamp_millis, tid)
PARTITION BY toYYYYMM(toDateTime64(timestamp_millis / 1000, 3))
SETTINGS index_granularity = 8192;

-- Index for time-based queries (OHLCV generation)
CREATE INDEX IF NOT EXISTS idx_trade_pool_timestamp
ON trade (network, exchange, pool_id, timestamp_millis)
TYPE minmax GRANULARITY 1;

-- Index for block-based queries
CREATE INDEX IF NOT EXISTS idx_trade_block
ON trade (network, block_number)
TYPE minmax GRANULARITY 1;

-- Index for user queries
CREATE INDEX IF NOT EXISTS idx_trade_trader
ON trade (network, trader)
TYPE bloom_filter GRANULARITY 1;

-- Index for base/quote token queries
CREATE INDEX IF NOT EXISTS idx_trade_tokens
ON trade (network, base, quote)
TYPE bloom_filter GRANULARITY 1;

