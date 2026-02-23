-- Pool Trade Statistic table with 5-minute time buckets
-- Uses AggregatingMergeTree for incremental aggregation from trades
-- Supports efficient time-windowed queries: 15m, 30m, 1h, 4h, 24h, 7d

-- 5-minute aggregated pool trade statistics (auto-updated via Materialized View)
CREATE TABLE IF NOT EXISTS pool_trade_statistic_5m (
    -- Time bucket (5-minute granularity)
    ts DateTime,

    -- Pool identifiers
    network String,
    exchange String,
    pool_id String,

    -- Base and Quote tokens (for cascading to token_trade_statistic_5m)
    base String,
    quote String,

    -- Aggregated stats for this 5-minute bucket
    px AggregateFunction(argMax, Float64, Int64),              -- Base USD price
    quote_px AggregateFunction(argMax, Float64, Int64),        -- Base in Quote price
    quote_usd_px AggregateFunction(argMax, Float64, Int64),    -- Quote USD price (= px / quote_px)
    volume AggregateFunction(sum, Float64),
    volume_for_argmax SimpleAggregateFunction(sum, Float64),  -- Readable value for argMax in token aggregation
    buy_volume AggregateFunction(sum, Float64),
    sell_volume AggregateFunction(sum, Float64),
    txns AggregateFunction(count, UInt64),
    buy_txns AggregateFunction(sum, UInt64),
    sell_txns AggregateFunction(sum, UInt64),
    makers AggregateFunction(uniq, String),
    buyers AggregateFunction(uniq, String),
    sellers AggregateFunction(uniq, String),

    -- Latest update timestamp (milliseconds) for incremental queries
    updated_at AggregateFunction(max, Int64)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(ts)
ORDER BY (network, exchange, pool_id, ts)
TTL ts + INTERVAL 8 DAY  -- Keep 8 days of data (7d + 1 buffer)
SETTINGS index_granularity = 8192;

-- Materialized View: Auto-aggregate trades into 5-minute buckets
-- Step 1 of CASCADE: trade → pool_trade_statistic_5m
CREATE MATERIALIZED VIEW IF NOT EXISTS pool_trade_statistic_5m_mv TO pool_trade_statistic_5m AS
SELECT
    toStartOfFiveMinutes(toDateTime(timestamp_millis / 1000)) AS ts,
    network,
    exchange,
    pool_id,
    base,   -- Include base token for cascading
    quote,  -- Include quote token for cascading
    argMaxState(toFloat64(trade.px), timestamp_millis) AS px,
    argMaxState(toFloat64(trade.quote_px), timestamp_millis) AS quote_px,
    argMaxState(if(trade.quote_px > 0, toFloat64(trade.px) / toFloat64(trade.quote_px), 0.0), timestamp_millis) AS quote_usd_px,
    sumState(toFloat64(trade.volume)) AS volume,
    sum(toFloat64(trade.volume)) AS volume_for_argmax,
    sumState(if(side = 1, toFloat64(trade.volume), 0.0)) AS buy_volume,
    sumState(if(side = 2, toFloat64(trade.volume), 0.0)) AS sell_volume,
    countState() AS txns,
    sumState(if(side = 1, toUInt64(1), toUInt64(0))) AS buy_txns,
    sumState(if(side = 2, toUInt64(1), toUInt64(0))) AS sell_txns,
    uniqState(trader) AS makers,
    uniqState(if(side = 1, trader, '')) AS buyers,
    uniqState(if(side = 2, trader, '')) AS sellers,
    maxState(timestamp_millis) AS updated_at
FROM trade
GROUP BY ts, network, exchange, pool_id, base, quote;

-- Index for time-range queries
CREATE INDEX IF NOT EXISTS idx_pool_trade_stat_5m_ts
ON pool_trade_statistic_5m (ts)
TYPE minmax GRANULARITY 1;

-- Index for base token queries (for token aggregation)
CREATE INDEX IF NOT EXISTS idx_pool_trade_stat_5m_base
ON pool_trade_statistic_5m (network, base)
TYPE bloom_filter GRANULARITY 1;

-- =============================================================================
-- Pool State Statistic: Time-series for px/liquidity/day_volume (external sources)
-- =============================================================================
-- Architecture:
--   pool_state_statistic (source, raw data)
--       └──► pool_state_statistic_5m (MV, 5-minute aggregation)
--                └──► token_state_statistic_5m (MV, per-token aggregation)

-- Source table: Raw state snapshots (data inserted from external sources)
-- ReplacingMergeTree to deduplicate repeated inserts for same (network, exchange, pool_id, ts)
CREATE TABLE IF NOT EXISTS pool_state_statistic (
    ts DateTime64(3) DEFAULT now64(3),
    network String,
    exchange String,
    pool_id String,
    base String,
    quote String,
    px Float64 DEFAULT 0,
    liquidity Float64 DEFAULT 0,
    day_volume Float64 DEFAULT 0
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(toDateTime(ts))
ORDER BY (network, exchange, pool_id, ts)
TTL toDateTime(ts) + INTERVAL 8 DAY
SETTINGS index_granularity = 8192;

CREATE INDEX IF NOT EXISTS idx_pool_state_ts
ON pool_state_statistic (toDateTime(ts))
TYPE minmax GRANULARITY 1;

-- =============================================================================
-- Pool State 5-minute Aggregation (pre-aggregated for fast queries)
-- =============================================================================
CREATE TABLE IF NOT EXISTS pool_state_statistic_5m (
    ts DateTime,
    network String,
    exchange String,
    pool_id String,
    base String,
    quote String,
    -- Use Int64 (milliseconds) for argMax ordering to avoid DateTime type conversion issues
    px AggregateFunction(argMax, Float64, Int64),
    liquidity AggregateFunction(argMax, Float64, Int64),
    day_volume AggregateFunction(argMax, Float64, Int64),
    -- Latest update timestamp (milliseconds) for incremental queries
    updated_at AggregateFunction(max, Int64)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(ts)
ORDER BY (network, exchange, pool_id, ts)
TTL ts + INTERVAL 8 DAY
SETTINGS index_granularity = 8192;

CREATE MATERIALIZED VIEW IF NOT EXISTS pool_state_statistic_5m_mv TO pool_state_statistic_5m AS
SELECT
    toStartOfFiveMinutes(toDateTime(src.ts)) AS ts,
    src.network,
    src.exchange,
    src.pool_id,
    src.base,
    src.quote,
    argMaxState(src.px, toInt64(toUnixTimestamp64Milli(src.ts))) AS px,
    argMaxState(src.liquidity, toInt64(toUnixTimestamp64Milli(src.ts))) AS liquidity,
    argMaxState(src.day_volume, toInt64(toUnixTimestamp64Milli(src.ts))) AS day_volume,
    maxState(toInt64(toUnixTimestamp64Milli(src.ts))) AS updated_at
FROM pool_state_statistic AS src
GROUP BY ts, src.network, src.exchange, src.pool_id, src.base, src.quote;

CREATE INDEX IF NOT EXISTS idx_pool_state_5m_ts
ON pool_state_statistic_5m (ts)
TYPE minmax GRANULARITY 1;

CREATE INDEX IF NOT EXISTS idx_pool_state_5m_base
ON pool_state_statistic_5m (base)
TYPE set(1000) GRANULARITY 4;
