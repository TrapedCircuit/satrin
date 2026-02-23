-- Perp User Position Statistics System (Simplified V2)
--
-- Architecture:
--   perp_user_position_snapshot (source)
--       ├──► perp_position_statistic_5m (MV, perp level, all users)
--       │        └──► perp_asset_position_statistic_5m (MV, asset level, all users)
--       │
--       ├──► perp_leaderboard_statistic_5m (REFRESH MV, perp level, top 10%)
--       └──► perp_asset_leaderboard_statistic_5m (REFRESH MV, asset level, top 10%)
--
-- Changes from V1:
--   - Removed 5 intermediate tables (perp_user_total_ntl, perp_user_*_relation, perp_whale_users_*, perp_*_by_user_5m)
--   - Asset stats now derived from Perp stats (cascaded aggregation)
--   - Leaderboard uses REFRESH MV (auto-refresh every 5 min)
--   - traders field uses uniq() for deduplication across exchanges

-- =============================================================================
-- 1. Base Table: User Position Snapshot (unchanged)
-- =============================================================================
CREATE TABLE IF NOT EXISTS perp_user_position_snapshot (
    updated_at DateTime,
    network String,
    exchange String,
    user_address String,
    perp_id String,
    base String,
    quote String,
    ntl Float64,
    size Float64,  -- negative = short, positive = long
    entry_px Float64,
    mark_px Float64,  -- mark price at snapshot time
    funding Float64,
    upnl Float64,
    liq_px Nullable(Float64)
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(updated_at)
PRIMARY KEY (network, exchange, user_address, perp_id, updated_at)
ORDER BY (network, exchange, user_address, perp_id, updated_at)
TTL updated_at + INTERVAL 20 DAY
SETTINGS index_granularity = 8192;

CREATE INDEX IF NOT EXISTS idx_position_updated_at
ON perp_user_position_snapshot (updated_at)
TYPE minmax GRANULARITY 1;

CREATE INDEX IF NOT EXISTS idx_position_base
ON perp_user_position_snapshot (base)
TYPE set(1000) GRANULARITY 4;

-- =============================================================================
-- 2. Perp Position Statistics (5-minute buckets) - All Users
-- =============================================================================
-- Added: base field for asset aggregation, uniq for traders deduplication
CREATE TABLE IF NOT EXISTS perp_position_statistic_5m (
    ts DateTime,
    network String,
    exchange String,
    perp_id String,
    base String,  -- Added: for asset-level aggregation

    -- Long position stats
    long_ntl AggregateFunction(sum, Float64),
    long_size AggregateFunction(sum, Float64),
    long_traders AggregateFunction(uniq, String),  -- Changed: uniq for dedup
    long_entry_sum AggregateFunction(sum, Float64),
    long_size_for_entry AggregateFunction(sum, Float64),
    long_pnl AggregateFunction(sum, Float64),
    long_liq_px_sum AggregateFunction(sum, Float64),  -- sum(liq_px * size) for liq_px_dist
    long_liq_ntl AggregateFunction(sum, Float64),  -- sum(ntl) where liq_px is not null

    -- Short position stats
    short_ntl AggregateFunction(sum, Float64),
    short_size AggregateFunction(sum, Float64),
    short_traders AggregateFunction(uniq, String),  -- Changed: uniq for dedup
    short_entry_sum AggregateFunction(sum, Float64),
    short_size_for_entry AggregateFunction(sum, Float64),
    short_pnl AggregateFunction(sum, Float64),
    short_liq_px_sum AggregateFunction(sum, Float64),  -- sum(liq_px * abs(size)) for liq_px_dist
    short_liq_ntl AggregateFunction(sum, Float64),  -- sum(ntl) where liq_px is not null

    -- Latest update timestamp (milliseconds) for incremental queries
    updated_at AggregateFunction(max, Int64)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(ts)
PRIMARY KEY (network, exchange, perp_id, ts)
ORDER BY (network, exchange, perp_id, ts)
TTL ts + INTERVAL 20 DAY
SETTINGS index_granularity = 8192;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_position_statistic_5m_mv TO perp_position_statistic_5m AS
SELECT
    toStartOfFiveMinutes(s.updated_at) AS ts,
    s.network,
    s.exchange,
    s.perp_id,
    s.base,

    -- Long positions (size > 0)
    sumStateIf(s.ntl, s.size > 0) AS long_ntl,
    sumStateIf(s.size, s.size > 0) AS long_size,
    uniqStateIf(s.user_address, s.size > 0) AS long_traders,
    sumStateIf(s.entry_px * s.size, s.size > 0) AS long_entry_sum,
    sumStateIf(s.size, s.size > 0) AS long_size_for_entry,
    sumStateIf(s.upnl + s.funding, s.size > 0) AS long_pnl,
    sumStateIf(s.liq_px * s.size, s.size > 0 AND s.liq_px IS NOT NULL) AS long_liq_px_sum,
    sumStateIf(s.ntl, s.size > 0 AND s.liq_px IS NOT NULL) AS long_liq_ntl,

    -- Short positions (size < 0)
    sumStateIf(s.ntl, s.size < 0) AS short_ntl,
    sumStateIf(abs(s.size), s.size < 0) AS short_size,
    uniqStateIf(s.user_address, s.size < 0) AS short_traders,
    sumStateIf(s.entry_px * abs(s.size), s.size < 0) AS short_entry_sum,
    sumStateIf(abs(s.size), s.size < 0) AS short_size_for_entry,
    sumStateIf(s.upnl + s.funding, s.size < 0) AS short_pnl,
    sumStateIf(s.liq_px * abs(s.size), s.size < 0 AND s.liq_px IS NOT NULL) AS short_liq_px_sum,
    sumStateIf(s.ntl, s.size < 0 AND s.liq_px IS NOT NULL) AS short_liq_ntl,

    maxState(toInt64(toUnixTimestamp(s.updated_at)) * 1000) AS updated_at
FROM perp_user_position_snapshot AS s
GROUP BY ts, s.network, s.exchange, s.perp_id, s.base;

-- Index for base (asset) queries
CREATE INDEX IF NOT EXISTS idx_perp_position_base
ON perp_position_statistic_5m (base)
TYPE set(1000) GRANULARITY 4;

-- =============================================================================
-- 3. Asset Position Statistics (5-minute buckets) - All Users
-- =============================================================================
-- Derived from perp_position_statistic_5m (cascaded aggregation)
CREATE TABLE IF NOT EXISTS perp_asset_position_statistic_5m (
    ts DateTime,
    network String,
    asset_id String,

    -- Long position stats
    long_ntl AggregateFunction(sum, Float64),
    long_size AggregateFunction(sum, Float64),
    long_traders AggregateFunction(uniq, String),  -- uniqMerge will deduplicate
    long_entry_sum AggregateFunction(sum, Float64),
    long_size_for_entry AggregateFunction(sum, Float64),
    long_pnl AggregateFunction(sum, Float64),
    long_liq_px_sum AggregateFunction(sum, Float64),  -- sum(liq_px * size) for liq_px_dist
    long_liq_ntl AggregateFunction(sum, Float64),  -- sum(ntl) where liq_px is not null

    -- Short position stats
    short_ntl AggregateFunction(sum, Float64),
    short_size AggregateFunction(sum, Float64),
    short_traders AggregateFunction(uniq, String),
    short_entry_sum AggregateFunction(sum, Float64),
    short_size_for_entry AggregateFunction(sum, Float64),
    short_pnl AggregateFunction(sum, Float64),
    short_liq_px_sum AggregateFunction(sum, Float64),  -- sum(liq_px * abs(size)) for liq_px_dist
    short_liq_ntl AggregateFunction(sum, Float64),  -- sum(ntl) where liq_px is not null

    -- Latest update timestamp (milliseconds) for incremental queries
    updated_at AggregateFunction(max, Int64)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(ts)
PRIMARY KEY (network, asset_id, ts)
ORDER BY (network, asset_id, ts)
TTL ts + INTERVAL 20 DAY
SETTINGS index_granularity = 8192;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_asset_position_statistic_5m_mv TO perp_asset_position_statistic_5m AS
SELECT
    ts,
    network,
    base AS asset_id,

    -- Aggregate from perp level (sumMergeState for sums, uniqMergeState for unique counts)
    sumMergeState(long_ntl) AS long_ntl,
    sumMergeState(long_size) AS long_size,
    uniqMergeState(long_traders) AS long_traders,  -- Deduplicates across exchanges
    sumMergeState(long_entry_sum) AS long_entry_sum,
    sumMergeState(long_size_for_entry) AS long_size_for_entry,
    sumMergeState(long_pnl) AS long_pnl,
    sumMergeState(long_liq_px_sum) AS long_liq_px_sum,
    sumMergeState(long_liq_ntl) AS long_liq_ntl,

    sumMergeState(short_ntl) AS short_ntl,
    sumMergeState(short_size) AS short_size,
    uniqMergeState(short_traders) AS short_traders,
    sumMergeState(short_entry_sum) AS short_entry_sum,
    sumMergeState(short_size_for_entry) AS short_size_for_entry,
    sumMergeState(short_pnl) AS short_pnl,
    sumMergeState(short_liq_px_sum) AS short_liq_px_sum,
    sumMergeState(short_liq_ntl) AS short_liq_ntl,

    maxMergeState(updated_at) AS updated_at
FROM perp_position_statistic_5m
GROUP BY ts, network, base;

-- =============================================================================
-- 4. Perp Leaderboard Statistics (5-minute buckets) - Top 10% Users
-- =============================================================================
-- REFRESH MV: Automatically calculates top 10% users and aggregates their stats
CREATE TABLE IF NOT EXISTS perp_leaderboard_statistic_5m (
    ts DateTime,
    network String,
    exchange String,
    perp_id String,

    -- Long position stats (top 10% users only)
    long_ntl Float64,
    long_size Float64,
    long_traders UInt64,
    long_entry_avg Float64,
    long_pnl Float64,
    long_liq_px_dist Nullable(Float64),  -- (1 - liq_px_sum / liq_ntl) = distance to liquidation

    -- Short position stats (top 10% users only)
    short_ntl Float64,
    short_size Float64,
    short_traders UInt64,
    short_entry_avg Float64,
    short_pnl Float64,
    short_liq_px_dist Nullable(Float64)  -- (liq_px_sum / liq_ntl - 1) = distance to liquidation
) ENGINE = ReplacingMergeTree(ts)
PARTITION BY toYYYYMM(ts)
PRIMARY KEY (network, exchange, perp_id, ts)
ORDER BY (network, exchange, perp_id, ts)
TTL ts + INTERVAL 20 DAY
SETTINGS index_granularity = 8192;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_leaderboard_statistic_5m_mv
REFRESH EVERY 5 MINUTE
TO perp_leaderboard_statistic_5m AS
WITH
-- Calculate total NTL per user per perp
user_ntl AS (
    SELECT
        network, exchange, perp_id, user_address,
        sum(abs(ntl)) AS total_ntl
    FROM perp_user_position_snapshot
    WHERE updated_at >= now() - INTERVAL 20 DAY
    GROUP BY network, exchange, perp_id, user_address
),
-- Find top 10% users (minimum 10) per perp
whales AS (
    SELECT network, exchange, perp_id, user_address
    FROM (
        SELECT *,
            row_number() OVER (PARTITION BY network, exchange, perp_id ORDER BY total_ntl DESC) AS rn,
            count() OVER (PARTITION BY network, exchange, perp_id) AS total
        FROM user_ntl
    )
    WHERE rn <= greatest(ceil(total * 0.1), 10)
)
-- Aggregate stats for whale users only
SELECT
    toStartOfFiveMinutes(s.updated_at) AS ts,
    s.network,
    s.exchange,
    s.perp_id,

    -- Long stats
    sumIf(s.ntl, s.size > 0) AS long_ntl,
    sumIf(s.size, s.size > 0) AS long_size,
    uniqIf(s.user_address, s.size > 0) AS long_traders,
    if(sumIf(s.size, s.size > 0) > 0,
       sumIf(s.entry_px * s.size, s.size > 0) / sumIf(s.size, s.size > 0),
       0) AS long_entry_avg,
    sumIf(s.upnl + s.funding, s.size > 0) AS long_pnl,
    -- long_liq_px_dist = 1 - liq_px_sum / liq_ntl (distance to liquidation as %)
    if(sumIf(s.ntl, s.size > 0 AND s.liq_px IS NOT NULL) > 0,
       1 - sumIf(s.liq_px * s.size, s.size > 0 AND s.liq_px IS NOT NULL) / sumIf(s.ntl, s.size > 0 AND s.liq_px IS NOT NULL),
       NULL) AS long_liq_px_dist,

    -- Short stats
    sumIf(s.ntl, s.size < 0) AS short_ntl,
    sumIf(abs(s.size), s.size < 0) AS short_size,
    uniqIf(s.user_address, s.size < 0) AS short_traders,
    if(sumIf(abs(s.size), s.size < 0) > 0,
       sumIf(s.entry_px * abs(s.size), s.size < 0) / sumIf(abs(s.size), s.size < 0),
       0) AS short_entry_avg,
    sumIf(s.upnl + s.funding, s.size < 0) AS short_pnl,
    -- short_liq_px_dist = liq_px_sum / liq_ntl - 1 (distance to liquidation as %)
    if(sumIf(s.ntl, s.size < 0 AND s.liq_px IS NOT NULL) > 0,
       sumIf(s.liq_px * abs(s.size), s.size < 0 AND s.liq_px IS NOT NULL) / sumIf(s.ntl, s.size < 0 AND s.liq_px IS NOT NULL) - 1,
       NULL) AS short_liq_px_dist
FROM perp_user_position_snapshot s
INNER JOIN whales w ON s.network = w.network
    AND s.exchange = w.exchange
    AND s.perp_id = w.perp_id
    AND s.user_address = w.user_address
WHERE s.updated_at >= now() - INTERVAL 8 DAY
GROUP BY ts, s.network, s.exchange, s.perp_id;

-- =============================================================================
-- 5. Asset Leaderboard Statistics (5-minute buckets) - Top 10% Users
-- =============================================================================
CREATE TABLE IF NOT EXISTS perp_asset_leaderboard_statistic_5m (
    ts DateTime,
    network String,
    asset_id String,

    -- Long position stats (top 10% users only)
    long_ntl Float64,
    long_size Float64,
    long_traders UInt64,
    long_entry_avg Float64,
    long_pnl Float64,
    long_liq_px_dist Nullable(Float64),  -- (1 - liq_px_sum / liq_ntl) = distance to liquidation

    -- Short position stats (top 10% users only)
    short_ntl Float64,
    short_size Float64,
    short_traders UInt64,
    short_entry_avg Float64,
    short_pnl Float64,
    short_liq_px_dist Nullable(Float64)  -- (liq_px_sum / liq_ntl - 1) = distance to liquidation
) ENGINE = ReplacingMergeTree(ts)
PARTITION BY toYYYYMM(ts)
PRIMARY KEY (network, asset_id, ts)
ORDER BY (network, asset_id, ts)
TTL ts + INTERVAL 20 DAY
SETTINGS index_granularity = 8192;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_asset_leaderboard_statistic_5m_mv
REFRESH EVERY 5 MINUTE
TO perp_asset_leaderboard_statistic_5m AS
WITH
-- Calculate total NTL per user per asset
user_ntl AS (
    SELECT
        network, base AS asset_id, user_address,
        sum(abs(ntl)) AS total_ntl
    FROM perp_user_position_snapshot
    WHERE updated_at >= now() - INTERVAL 20 DAY
    GROUP BY network, base, user_address
),
-- Find top 10% users (minimum 10) per asset
whales AS (
    SELECT network, asset_id, user_address
    FROM (
        SELECT *,
            row_number() OVER (PARTITION BY network, asset_id ORDER BY total_ntl DESC) AS rn,
            count() OVER (PARTITION BY network, asset_id) AS total
        FROM user_ntl
    )
    WHERE rn <= greatest(ceil(total * 0.1), 10)
)
-- Aggregate stats for whale users only
SELECT
    toStartOfFiveMinutes(s.updated_at) AS ts,
    s.network,
    s.base AS asset_id,

    -- Long stats
    sumIf(s.ntl, s.size > 0) AS long_ntl,
    sumIf(s.size, s.size > 0) AS long_size,
    uniqIf(s.user_address, s.size > 0) AS long_traders,
    if(sumIf(s.size, s.size > 0) > 0,
       sumIf(s.entry_px * s.size, s.size > 0) / sumIf(s.size, s.size > 0),
       0) AS long_entry_avg,
    sumIf(s.upnl + s.funding, s.size > 0) AS long_pnl,
    -- long_liq_px_dist = 1 - liq_px_sum / liq_ntl (distance to liquidation as %)
    if(sumIf(s.ntl, s.size > 0 AND s.liq_px IS NOT NULL) > 0,
       1 - sumIf(s.liq_px * s.size, s.size > 0 AND s.liq_px IS NOT NULL) / sumIf(s.ntl, s.size > 0 AND s.liq_px IS NOT NULL),
       NULL) AS long_liq_px_dist,

    -- Short stats
    sumIf(s.ntl, s.size < 0) AS short_ntl,
    sumIf(abs(s.size), s.size < 0) AS short_size,
    uniqIf(s.user_address, s.size < 0) AS short_traders,
    if(sumIf(abs(s.size), s.size < 0) > 0,
       sumIf(s.entry_px * abs(s.size), s.size < 0) / sumIf(abs(s.size), s.size < 0),
       0) AS short_entry_avg,
    sumIf(s.upnl + s.funding, s.size < 0) AS short_pnl,
    -- short_liq_px_dist = liq_px_sum / liq_ntl - 1 (distance to liquidation as %)
    if(sumIf(s.ntl, s.size < 0 AND s.liq_px IS NOT NULL) > 0,
       sumIf(s.liq_px * abs(s.size), s.size < 0 AND s.liq_px IS NOT NULL) / sumIf(s.ntl, s.size < 0 AND s.liq_px IS NOT NULL) - 1,
       NULL) AS short_liq_px_dist
FROM perp_user_position_snapshot s
INNER JOIN whales w ON s.network = w.network
    AND s.base = w.asset_id
    AND s.user_address = w.user_address
WHERE s.updated_at >= now() - INTERVAL 8 DAY
GROUP BY ts, s.network, s.base;
