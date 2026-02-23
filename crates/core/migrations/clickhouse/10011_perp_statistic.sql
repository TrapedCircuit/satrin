-- Perp Trade Statistic: 5-minute aggregation from perp_trade
-- Tracks volume, price, txns, traders per perp

CREATE TABLE IF NOT EXISTS perp_trade_statistic_5m (
    ts DateTime,
    network String,
    exchange String,
    pool_id String,  -- perp_id
    base String,
    quote String,

    -- From trades
    px AggregateFunction(argMax, Float64, Int64),
    quote_px AggregateFunction(argMax, Float64, Int64),
    volume AggregateFunction(sum, Float64),
    volume_for_argmax SimpleAggregateFunction(sum, Float64),  -- Readable value for argMax in asset aggregation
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
TTL ts + INTERVAL 8 DAY
SETTINGS index_granularity = 8192;

-- MV: Auto-aggregate perp trades into 5-minute buckets
CREATE MATERIALIZED VIEW IF NOT EXISTS perp_trade_statistic_5m_mv TO perp_trade_statistic_5m AS
SELECT
    toStartOfFiveMinutes(toDateTime(pt.timestamp_millis / 1000)) AS ts,
    pt.network,
    pt.exchange,
    pt.pool_id,
    pt.base,
    pt.quote,
    argMaxState(toFloat64(pt.px), pt.timestamp_millis) AS px,
    argMaxState(toFloat64(pt.quote_px), pt.timestamp_millis) AS quote_px,
    sumState(toFloat64(pt.volume)) AS volume,
    sum(toFloat64(pt.volume)) AS volume_for_argmax,
    sumState(if(pt.side = 1, toFloat64(pt.volume), 0.0)) AS buy_volume,
    sumState(if(pt.side = 2, toFloat64(pt.volume), 0.0)) AS sell_volume,
    countState() AS txns,
    sumState(if(pt.side = 1, toUInt64(1), toUInt64(0))) AS buy_txns,
    sumState(if(pt.side = 2, toUInt64(1), toUInt64(0))) AS sell_txns,
    uniqState(pt.trader) AS makers,
    uniqState(if(pt.side = 1, pt.trader, '')) AS buyers,
    uniqState(if(pt.side = 2, pt.trader, '')) AS sellers,
    maxState(pt.timestamp_millis) AS updated_at
FROM perp_trade AS pt
GROUP BY ts, pt.network, pt.exchange, pt.pool_id, pt.base, pt.quote;

-- Index for time-range queries
CREATE INDEX IF NOT EXISTS idx_perp_trade_stat_5m_ts
ON perp_trade_statistic_5m (ts)
TYPE minmax GRANULARITY 1;

-- Index for base token queries (for asset aggregation)
CREATE INDEX IF NOT EXISTS idx_perp_trade_stat_5m_base
ON perp_trade_statistic_5m (network, base)
TYPE bloom_filter GRANULARITY 1;

-- Index for quote token queries (for asset aggregation)
CREATE INDEX IF NOT EXISTS idx_perp_trade_stat_5m_quote
ON perp_trade_statistic_5m (network, quote)
TYPE bloom_filter GRANULARITY 1;

-- =============================================================================
-- Perp State Statistic: Time-series for OI/liquidity/funding_rate (external sources)
-- =============================================================================
-- Architecture:
--   perp_state_statistic (source, raw data)
--       └──► perp_state_statistic_5m (MV, 5-minute aggregation)
--                └──► perp_asset_state_statistic_5m (MV, per-asset aggregation)

-- Source table: Raw state snapshots (data inserted from external sources)
-- ReplacingMergeTree to deduplicate repeated inserts for same (network, exchange, perp_id, ts)
CREATE TABLE IF NOT EXISTS perp_state_statistic (
    ts DateTime64(3) DEFAULT now64(3),
    network String,
    exchange String,
    perp_id String,
    base String,
    quote String,
    px Float64 DEFAULT 0,
    open_interest Float64,
    liquidity Float64,
    funding_rate Float64,
    day_volume Float64 DEFAULT 0
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(toDateTime(ts))
ORDER BY (network, exchange, perp_id, ts)
TTL toDateTime(ts) + INTERVAL 8 DAY
SETTINGS index_granularity = 8192;

CREATE INDEX IF NOT EXISTS idx_perp_state_ts
ON perp_state_statistic (toDateTime(ts))
TYPE minmax GRANULARITY 1;

-- =============================================================================
-- Perp State 5-minute Aggregation (pre-aggregated for fast queries)
-- =============================================================================
CREATE TABLE IF NOT EXISTS perp_state_statistic_5m (
    ts DateTime,
    network String,
    exchange String,
    perp_id String,
    base String,
    quote String,
    -- Use Int64 (milliseconds) for argMax ordering to avoid DateTime type conversion issues
    px AggregateFunction(argMax, Float64, Int64),
    open_interest AggregateFunction(argMax, Float64, Int64),
    liquidity AggregateFunction(argMax, Float64, Int64),
    funding_rate AggregateFunction(argMax, Float64, Int64),
    day_volume AggregateFunction(argMax, Float64, Int64),
    -- Latest update timestamp (milliseconds) for incremental queries
    updated_at AggregateFunction(max, Int64)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(ts)
ORDER BY (network, exchange, perp_id, ts)
TTL ts + INTERVAL 8 DAY
SETTINGS index_granularity = 8192;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_state_statistic_5m_mv TO perp_state_statistic_5m AS
SELECT
    toStartOfFiveMinutes(toDateTime(src.ts)) AS ts,
    src.network,
    src.exchange,
    src.perp_id,
    src.base,
    src.quote,
    argMaxState(src.px, toInt64(toUnixTimestamp64Milli(src.ts))) AS px,
    argMaxState(src.open_interest, toInt64(toUnixTimestamp64Milli(src.ts))) AS open_interest,
    argMaxState(src.liquidity, toInt64(toUnixTimestamp64Milli(src.ts))) AS liquidity,
    argMaxState(src.funding_rate, toInt64(toUnixTimestamp64Milli(src.ts))) AS funding_rate,
    argMaxState(src.day_volume, toInt64(toUnixTimestamp64Milli(src.ts))) AS day_volume,
    maxState(toInt64(toUnixTimestamp64Milli(src.ts))) AS updated_at
FROM perp_state_statistic AS src
GROUP BY ts, src.network, src.exchange, src.perp_id, src.base, src.quote;

CREATE INDEX IF NOT EXISTS idx_perp_state_5m_ts
ON perp_state_statistic_5m (ts)
TYPE minmax GRANULARITY 1;

CREATE INDEX IF NOT EXISTS idx_perp_state_5m_base
ON perp_state_statistic_5m (base)
TYPE set(1000) GRANULARITY 4;
