-- Perp Asset Trade Statistic: per-asset 5-minute aggregation
-- CASCADE: perp_trade_statistic_5m → perp_asset_trade_statistic_5m via *MergeState

CREATE TABLE IF NOT EXISTS perp_asset_trade_statistic_5m (
    ts DateTime,
    network String,
    asset_id String,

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
    best_perp_id AggregateFunction(argMax, String, Float64)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(ts)
ORDER BY (network, asset_id, ts)
TTL ts + INTERVAL 8 DAY
SETTINGS index_granularity = 8192;

CREATE INDEX IF NOT EXISTS idx_perp_asset_trade_stat_5m_ts ON perp_asset_trade_statistic_5m (ts) TYPE minmax GRANULARITY 1;

-- MV: BASE asset (asset as base in perp)
CREATE MATERIALIZED VIEW IF NOT EXISTS perp_asset_trade_statistic_5m_base_mv TO perp_asset_trade_statistic_5m AS
SELECT
    p.ts, p.network, p.base AS asset_id,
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
    argMaxState(p.pool_id, p.volume_for_argmax) AS best_perp_id
FROM perp_trade_statistic_5m AS p
GROUP BY p.ts, p.network, p.base;


-- =============================================================================
-- Perp Asset State Statistic: per-asset 5-minute aggregation
-- =============================================================================
-- Direct aggregation from perp_state_statistic with 5m buckets

CREATE TABLE IF NOT EXISTS perp_asset_state_statistic_5m (
    ts DateTime,
    network String,
    asset_id String,

    px AggregateFunction(argMax, Float64, Float64),  -- px from perp with best day_volume
    open_interest AggregateFunction(sum, Float64),
    liquidity AggregateFunction(sum, Float64),
    funding_rate AggregateFunction(avg, Float64),
    day_volume AggregateFunction(sum, Float64),
    -- Latest update timestamp (milliseconds) for incremental queries
    updated_at AggregateFunction(max, Int64)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(ts)
ORDER BY (network, asset_id, ts)
TTL ts + INTERVAL 8 DAY
SETTINGS index_granularity = 8192;

-- MV: Aggregate perp state to asset state (by base token) - 5m aggregation from source
CREATE MATERIALIZED VIEW IF NOT EXISTS perp_asset_state_statistic_5m_mv TO perp_asset_state_statistic_5m AS
SELECT
    toStartOfFiveMinutes(toDateTime(s.ts)) AS ts,
    s.network,
    s.base AS asset_id,
    argMaxState(s.px, s.day_volume) AS px,  -- px from perp with best day_volume
    sumState(s.open_interest) AS open_interest,
    sumState(s.liquidity) AS liquidity,
    avgState(s.funding_rate) AS funding_rate,
    sumState(s.day_volume) AS day_volume,
    maxState(toInt64(toUnixTimestamp64Milli(s.ts))) AS updated_at
FROM perp_state_statistic AS s
GROUP BY ts, s.network, s.base;

CREATE INDEX IF NOT EXISTS idx_perp_asset_state_5m_ts
ON perp_asset_state_statistic_5m (ts)
TYPE minmax GRANULARITY 1;
