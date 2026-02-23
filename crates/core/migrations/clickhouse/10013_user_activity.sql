-- User activity table for storing user events
CREATE TABLE IF NOT EXISTS user_activity (
    -- Unique event identifier
    id String,

    -- User address
    user_address String,

    -- Transaction hash (optional)
    tx_hash Nullable(String),

    -- Network identifier
    network LowCardinality(String),

    -- Exchange identifier (optional)
    exchange Nullable(String),

    -- Event timestamp (Unix timestamp in seconds)
    created_at Int64,

    -- Event type
    event_type LowCardinality(String),

    -- Event data as JSON string
    event String,

    -- Derived timestamp columns for partitioning and queries
    timestamp DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(created_at * 1000),
    date Date MATERIALIZED toDate(timestamp)
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (user_address, network, created_at, id)
SETTINGS index_granularity = 8192;

-- Index for user queries
CREATE INDEX IF NOT EXISTS idx_user_activity_user
ON user_activity (user_address)
TYPE bloom_filter GRANULARITY 1;

-- Index for network queries
CREATE INDEX IF NOT EXISTS idx_user_activity_network
ON user_activity (network)
TYPE minmax GRANULARITY 4;

-- Index for event type queries
CREATE INDEX IF NOT EXISTS idx_user_activity_event_type
ON user_activity (event_type)
TYPE minmax GRANULARITY 4;

-- Index for time-based queries
CREATE INDEX IF NOT EXISTS idx_user_activity_created_at
ON user_activity (created_at)
TYPE minmax GRANULARITY 1;

-- Index for exchange queries
CREATE INDEX IF NOT EXISTS idx_user_activity_exchange
ON user_activity (exchange)
TYPE bloom_filter GRANULARITY 1;

-- ============================================================================
-- Materialized Views for User Activity Statistics
-- ============================================================================

-- Helper: Extract numeric amount from JSON event.data.amount (stored as string)
-- JSON structure: {"data": {"type": "deposit", "amount": "123.45", ...}, "original_data": {...}}

-- Daily aggregation table for user activity stats
-- Used for 24h/7d/30d queries by filtering on date
CREATE TABLE IF NOT EXISTS user_activity_stats_daily (
    user_address String,
    date Date,

    -- Deposit stats
    deposit_count UInt64,
    deposit_volume Float64,

    -- Withdraw stats
    withdraw_count UInt64,
    withdraw_volume Float64,

    -- Spot trade stats (volume = px * sz)
    spot_trade_count UInt64,
    spot_trade_volume Float64,

    -- Perp trade stats (volume = px * sz)
    perp_trade_count UInt64,
    perp_trade_volume Float64
) ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (user_address, date)
TTL date + INTERVAL 90 DAY DELETE
SETTINGS index_granularity = 8192;

-- MV to populate daily stats from user_activity inserts
CREATE MATERIALIZED VIEW IF NOT EXISTS user_activity_stats_daily_mv
TO user_activity_stats_daily
AS SELECT
    user_address,
    toDate(fromUnixTimestamp(created_at)) as date,

    -- Deposit stats
    countIf(event_type = 'deposit') as deposit_count,
    sumIf(
        toFloat64OrZero(JSONExtractString(event, 'data', 'amount')),
        event_type = 'deposit'
    ) as deposit_volume,

    -- Withdraw stats
    countIf(event_type = 'withdraw') as withdraw_count,
    sumIf(
        toFloat64OrZero(JSONExtractString(event, 'data', 'amount')),
        event_type = 'withdraw'
    ) as withdraw_volume,

    -- Spot trade stats (volume = px * sz)
    countIf(event_type = 'trade') as spot_trade_count,
    sumIf(
        toFloat64OrZero(JSONExtractString(event, 'data', 'px')) *
        toFloat64OrZero(JSONExtractString(event, 'data', 'sz')),
        event_type = 'trade'
    ) as spot_trade_volume,

    -- Perp trade stats (volume = px * sz)
    countIf(event_type = 'perp_trade') as perp_trade_count,
    sumIf(
        toFloat64OrZero(JSONExtractString(event, 'data', 'px')) *
        toFloat64OrZero(JSONExtractString(event, 'data', 'sz')),
        event_type = 'perp_trade'
    ) as perp_trade_volume

FROM user_activity
GROUP BY user_address, date;

-- Total (all-time) aggregation table for user activity stats
CREATE TABLE IF NOT EXISTS user_activity_stats_total (
    user_address String,

    -- Deposit stats
    deposit_count UInt64,
    deposit_volume Float64,

    -- Withdraw stats
    withdraw_count UInt64,
    withdraw_volume Float64,

    -- Spot trade stats
    spot_trade_count UInt64,
    spot_trade_volume Float64,

    -- Perp trade stats
    perp_trade_count UInt64,
    perp_trade_volume Float64
) ENGINE = SummingMergeTree()
ORDER BY (user_address)
SETTINGS index_granularity = 8192;

-- MV to populate total stats from user_activity inserts
CREATE MATERIALIZED VIEW IF NOT EXISTS user_activity_stats_total_mv
TO user_activity_stats_total
AS SELECT
    user_address,

    -- Deposit stats
    countIf(event_type = 'deposit') as deposit_count,
    sumIf(
        toFloat64OrZero(JSONExtractString(event, 'data', 'amount')),
        event_type = 'deposit'
    ) as deposit_volume,

    -- Withdraw stats
    countIf(event_type = 'withdraw') as withdraw_count,
    sumIf(
        toFloat64OrZero(JSONExtractString(event, 'data', 'amount')),
        event_type = 'withdraw'
    ) as withdraw_volume,

    -- Spot trade stats
    countIf(event_type = 'trade') as spot_trade_count,
    sumIf(
        toFloat64OrZero(JSONExtractString(event, 'data', 'px')) *
        toFloat64OrZero(JSONExtractString(event, 'data', 'sz')),
        event_type = 'trade'
    ) as spot_trade_volume,

    -- Perp trade stats
    countIf(event_type = 'perp_trade') as perp_trade_count,
    sumIf(
        toFloat64OrZero(JSONExtractString(event, 'data', 'px')) *
        toFloat64OrZero(JSONExtractString(event, 'data', 'sz')),
        event_type = 'perp_trade'
    ) as perp_trade_volume

FROM user_activity
GROUP BY user_address;

-- ============================================================================
-- Query Views for different time buckets
-- These are regular views that query the materialized data
-- ============================================================================

-- View for 24h stats
CREATE VIEW IF NOT EXISTS user_activity_stats_24h AS
SELECT
    user_address,
    sum(deposit_count) as deposit_count,
    sum(deposit_volume) as deposit_volume,
    sum(withdraw_count) as withdraw_count,
    sum(withdraw_volume) as withdraw_volume,
    sum(spot_trade_count) as spot_trade_count,
    sum(spot_trade_volume) as spot_trade_volume,
    sum(perp_trade_count) as perp_trade_count,
    sum(perp_trade_volume) as perp_trade_volume
FROM user_activity_stats_daily
WHERE date >= today() - 1
GROUP BY user_address;

-- View for 7d stats
CREATE VIEW IF NOT EXISTS user_activity_stats_7d AS
SELECT
    user_address,
    sum(deposit_count) as deposit_count,
    sum(deposit_volume) as deposit_volume,
    sum(withdraw_count) as withdraw_count,
    sum(withdraw_volume) as withdraw_volume,
    sum(spot_trade_count) as spot_trade_count,
    sum(spot_trade_volume) as spot_trade_volume,
    sum(perp_trade_count) as perp_trade_count,
    sum(perp_trade_volume) as perp_trade_volume
FROM user_activity_stats_daily
WHERE date >= today() - 7
GROUP BY user_address;

-- View for 30d stats
CREATE VIEW IF NOT EXISTS user_activity_stats_30d AS
SELECT
    user_address,
    sum(deposit_count) as deposit_count,
    sum(deposit_volume) as deposit_volume,
    sum(withdraw_count) as withdraw_count,
    sum(withdraw_volume) as withdraw_volume,
    sum(spot_trade_count) as spot_trade_count,
    sum(spot_trade_volume) as spot_trade_volume,
    sum(perp_trade_count) as perp_trade_count,
    sum(perp_trade_volume) as perp_trade_volume
FROM user_activity_stats_daily
WHERE date >= today() - 30
GROUP BY user_address

