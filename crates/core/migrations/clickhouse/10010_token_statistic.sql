-- Token Trade Statistic: per-token 5-minute aggregation
-- CASCADE: pool_trade_statistic_5m → token_trade_statistic_5m via *MergeState

CREATE TABLE IF NOT EXISTS token_trade_statistic_5m (
    ts DateTime,
    network String,
    token_id String,

    px AggregateFunction(argMax, Float64, Int64),
    volume AggregateFunction(sum, Float64),
    buy_volume AggregateFunction(sum, Float64),
    sell_volume AggregateFunction(sum, Float64),
    txns AggregateFunction(count, UInt64),
    buy_txns AggregateFunction(sum, UInt64),
    sell_txns AggregateFunction(sum, UInt64),
    makers AggregateFunction(uniq, String),
    buyers AggregateFunction(uniq, String),
    sellers AggregateFunction(uniq, String),
    updated_at AggregateFunction(max, Int64),
    best_pool_id AggregateFunction(argMax, String, Float64)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(ts)
ORDER BY (network, token_id, ts)
TTL ts + INTERVAL 8 DAY
SETTINGS index_granularity = 8192;

-- MV: BASE token (token as base in pool)
CREATE MATERIALIZED VIEW IF NOT EXISTS token_trade_statistic_5m_base_mv TO token_trade_statistic_5m AS
SELECT
    p.ts, p.network, p.base AS token_id,
    argMaxMergeState(p.px) AS px,
    sumMergeState(p.volume) AS volume,
    sumMergeState(p.buy_volume) AS buy_volume,
    sumMergeState(p.sell_volume) AS sell_volume,
    countMergeState(p.txns) AS txns,
    sumMergeState(p.buy_txns) AS buy_txns,
    sumMergeState(p.sell_txns) AS sell_txns,
    uniqMergeState(p.makers) AS makers,
    uniqMergeState(p.buyers) AS buyers,
    uniqMergeState(p.sellers) AS sellers,
    maxMergeState(p.updated_at) AS updated_at,
    argMaxState(p.pool_id, p.volume_for_argmax) AS best_pool_id
FROM pool_trade_statistic_5m AS p
GROUP BY p.ts, p.network, p.base;

-- MV: QUOTE token (token as quote in pool, buy/sell swapped)
CREATE MATERIALIZED VIEW IF NOT EXISTS token_trade_statistic_5m_quote_mv TO token_trade_statistic_5m AS
SELECT
    p.ts, p.network, p.quote AS token_id,
    argMaxMergeState(p.quote_usd_px) AS px,  -- Quote token's USD price (= px / quote_px)
    sumMergeState(p.volume) AS volume,
    sumMergeState(p.sell_volume) AS buy_volume,
    sumMergeState(p.buy_volume) AS sell_volume,
    countMergeState(p.txns) AS txns,
    sumMergeState(p.sell_txns) AS buy_txns,
    sumMergeState(p.buy_txns) AS sell_txns,
    uniqMergeState(p.makers) AS makers,
    uniqMergeState(p.sellers) AS buyers,
    uniqMergeState(p.buyers) AS sellers,
    maxMergeState(p.updated_at) AS updated_at,
    argMaxState(p.pool_id, p.volume_for_argmax) AS best_pool_id
FROM pool_trade_statistic_5m AS p
GROUP BY p.ts, p.network, p.quote;

CREATE INDEX IF NOT EXISTS idx_token_trade_stat_5m_ts ON token_trade_statistic_5m (ts) TYPE minmax GRANULARITY 1;

-- =============================================================================
-- Token State Statistic: per-token 5-minute aggregation
-- =============================================================================
-- Direct aggregation from pool_state_statistic with 5m buckets

CREATE TABLE IF NOT EXISTS token_state_statistic_5m (
    ts DateTime,
    network String,
    token_id String,

    px AggregateFunction(argMax, Float64, Float64),  -- px from pool with best day_volume
    liquidity AggregateFunction(sum, Float64),
    day_volume AggregateFunction(sum, Float64),
    -- Latest update timestamp (milliseconds) for incremental queries
    updated_at AggregateFunction(max, Int64)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(ts)
ORDER BY (network, token_id, ts)
TTL ts + INTERVAL 8 DAY
SETTINGS index_granularity = 8192;

-- MV: BASE token (token as base in pool) - 5m aggregation from source
CREATE MATERIALIZED VIEW IF NOT EXISTS token_state_statistic_5m_base_mv TO token_state_statistic_5m AS
SELECT
    toStartOfFiveMinutes(toDateTime(s.ts)) AS ts,
    s.network,
    s.base AS token_id,
    argMaxState(s.px, s.day_volume) AS px,  -- px from pool with best day_volume
    sumState(s.liquidity) AS liquidity,
    sumState(s.day_volume) AS day_volume,
    maxState(toInt64(toUnixTimestamp64Milli(s.ts))) AS updated_at
FROM pool_state_statistic AS s
GROUP BY ts, s.network, s.base;

CREATE INDEX IF NOT EXISTS idx_token_state_5m_ts
ON token_state_statistic_5m (ts)
TYPE minmax GRANULARITY 1;
