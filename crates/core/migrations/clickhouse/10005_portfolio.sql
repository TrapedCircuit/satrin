-- User Portfolio table for tracking account values and net deposits over time
CREATE TABLE IF NOT EXISTS user_portfolio (
    user_address String,
    chain LowCardinality(String),

    -- Account Value
    perps Float64,
    spots Float64,
    vaults Float64,

    -- Net Deposit
    net_spots_deposit Float64,
    net_perps_deposit Float64,
    net_vaults_deposit Float64,

    -- Timestamp in milliseconds
    timestamp_millis UInt64,

    timestamp DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(timestamp_millis),
    date Date MATERIALIZED toDate(timestamp),
    hour UInt8 MATERIALIZED toHour(timestamp)
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (user_address, chain, timestamp_millis)
TTL date + INTERVAL 1 YEAR DELETE
SETTINGS
    index_granularity = 8192,
    merge_max_block_size = 8192;

-- Index for chain queries
CREATE INDEX IF NOT EXISTS idx_user_portfolio_chain
ON user_portfolio (chain)
TYPE minmax GRANULARITY 4;

-- Materialized view for 15-second aggregations (for 1h queries)
CREATE MATERIALIZED VIEW IF NOT EXISTS user_portfolio_15s
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(interval_start)
ORDER BY (user_address, chain, interval_start)
TTL toDate(interval_start) + INTERVAL 1 DAY DELETE
AS SELECT
    user_address,
    chain,
    toStartOfInterval(timestamp, INTERVAL 15 SECOND) as interval_start,
    argMaxState(perps, timestamp_millis) as perps_state,
    argMaxState(spots, timestamp_millis) as spots_state,
    argMaxState(vaults, timestamp_millis) as vaults_state,
    argMaxState(net_spots_deposit, timestamp_millis) as net_spots_deposit_state,
    argMaxState(net_perps_deposit, timestamp_millis) as net_perps_deposit_state,
    argMaxState(net_vaults_deposit, timestamp_millis) as net_vaults_deposit_state,
    maxState(timestamp_millis) as timestamp_millis_state
FROM user_portfolio
GROUP BY user_address, chain, interval_start;

-- Materialized view for 1-minute aggregations (for 4h queries)
CREATE MATERIALIZED VIEW IF NOT EXISTS user_portfolio_1m
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(interval_start)
ORDER BY (user_address, chain, interval_start)
TTL toDate(interval_start) + INTERVAL 1 DAY DELETE
AS SELECT
    user_address,
    chain,
    toStartOfMinute(timestamp) as interval_start,
    argMaxState(perps, timestamp_millis) as perps_state,
    argMaxState(spots, timestamp_millis) as spots_state,
    argMaxState(vaults, timestamp_millis) as vaults_state,
    argMaxState(net_spots_deposit, timestamp_millis) as net_spots_deposit_state,
    argMaxState(net_perps_deposit, timestamp_millis) as net_perps_deposit_state,
    argMaxState(net_vaults_deposit, timestamp_millis) as net_vaults_deposit_state,
    maxState(timestamp_millis) as timestamp_millis_state
FROM user_portfolio
GROUP BY user_address, chain, interval_start;

-- Materialized view for 5-minute aggregations (for 1d queries)
CREATE MATERIALIZED VIEW IF NOT EXISTS user_portfolio_5m
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(interval_start)
ORDER BY (user_address, chain, interval_start)
TTL toDate(interval_start) + INTERVAL 2 DAY DELETE
AS SELECT
    user_address,
    chain,
    toStartOfInterval(timestamp, INTERVAL 5 MINUTE) as interval_start,
    argMaxState(perps, timestamp_millis) as perps_state,
    argMaxState(spots, timestamp_millis) as spots_state,
    argMaxState(vaults, timestamp_millis) as vaults_state,
    argMaxState(net_spots_deposit, timestamp_millis) as net_spots_deposit_state,
    argMaxState(net_perps_deposit, timestamp_millis) as net_perps_deposit_state,
    argMaxState(net_vaults_deposit, timestamp_millis) as net_vaults_deposit_state,
    maxState(timestamp_millis) as timestamp_millis_state
FROM user_portfolio
GROUP BY user_address, chain, interval_start;

-- Materialized view for 30-minute aggregations (for 1w queries)
CREATE MATERIALIZED VIEW IF NOT EXISTS user_portfolio_30m
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(interval_start)
ORDER BY (user_address, chain, interval_start)
TTL toDate(interval_start) + INTERVAL 2 WEEK DELETE
AS SELECT
    user_address,
    chain,
    toStartOfInterval(timestamp, INTERVAL 30 MINUTE) as interval_start,
    argMaxState(perps, timestamp_millis) as perps_state,
    argMaxState(spots, timestamp_millis) as spots_state,
    argMaxState(vaults, timestamp_millis) as vaults_state,
    argMaxState(net_spots_deposit, timestamp_millis) as net_spots_deposit_state,
    argMaxState(net_perps_deposit, timestamp_millis) as net_perps_deposit_state,
    argMaxState(net_vaults_deposit, timestamp_millis) as net_vaults_deposit_state,
    maxState(timestamp_millis) as timestamp_millis_state
FROM user_portfolio
GROUP BY user_address, chain, interval_start;

-- Materialized view for 2-hour aggregations (for 1mo queries)
CREATE MATERIALIZED VIEW IF NOT EXISTS user_portfolio_2h
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(interval_start)
ORDER BY (user_address, chain, interval_start)
TTL toDate(interval_start) + INTERVAL 2 MONTH DELETE
AS SELECT
    user_address,
    chain,
    toStartOfInterval(timestamp, INTERVAL 2 HOUR) as interval_start,
    argMaxState(perps, timestamp_millis) as perps_state,
    argMaxState(spots, timestamp_millis) as spots_state,
    argMaxState(vaults, timestamp_millis) as vaults_state,
    argMaxState(net_spots_deposit, timestamp_millis) as net_spots_deposit_state,
    argMaxState(net_perps_deposit, timestamp_millis) as net_perps_deposit_state,
    argMaxState(net_vaults_deposit, timestamp_millis) as net_vaults_deposit_state,
    maxState(timestamp_millis) as timestamp_millis_state
FROM user_portfolio
GROUP BY user_address, chain, interval_start;

-- Materialized view for daily aggregations (for 1yr queries)
CREATE MATERIALIZED VIEW IF NOT EXISTS user_portfolio_1d
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(interval_start)
ORDER BY (user_address, chain, interval_start)
TTL toDate(interval_start) + INTERVAL 1 YEAR DELETE
AS SELECT
    user_address,
    chain,
    toStartOfDay(timestamp) as interval_start,
    argMaxState(perps, timestamp_millis) as perps_state,
    argMaxState(spots, timestamp_millis) as spots_state,
    argMaxState(vaults, timestamp_millis) as vaults_state,
    argMaxState(net_spots_deposit, timestamp_millis) as net_spots_deposit_state,
    argMaxState(net_perps_deposit, timestamp_millis) as net_perps_deposit_state,
    argMaxState(net_vaults_deposit, timestamp_millis) as net_vaults_deposit_state,
    maxState(timestamp_millis) as timestamp_millis_state
FROM user_portfolio
GROUP BY user_address, chain, interval_start;

-- Materialized view for 2-day aggregations (for all/long-term queries)
CREATE MATERIALIZED VIEW IF NOT EXISTS user_portfolio_2d
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(interval_start)
ORDER BY (user_address, chain, interval_start)
TTL toDate(interval_start) + INTERVAL 10 YEAR DELETE
AS SELECT
    user_address,
    chain,
    toStartOfInterval(timestamp, INTERVAL 2 DAY) as interval_start,
    argMaxState(perps, timestamp_millis) as perps_state,
    argMaxState(spots, timestamp_millis) as spots_state,
    argMaxState(vaults, timestamp_millis) as vaults_state,
    argMaxState(net_spots_deposit, timestamp_millis) as net_spots_deposit_state,
    argMaxState(net_perps_deposit, timestamp_millis) as net_perps_deposit_state,
    argMaxState(net_vaults_deposit, timestamp_millis) as net_vaults_deposit_state,
    maxState(timestamp_millis) as timestamp_millis_state
FROM user_portfolio
GROUP BY user_address, chain, interval_start;

-- Materialized view for latest portfolio state (O(1) lookup for each user/chain)
CREATE MATERIALIZED VIEW IF NOT EXISTS user_portfolio_latest
ENGINE = AggregatingMergeTree()
PARTITION BY tuple()
ORDER BY (user_address, chain)
AS SELECT
    user_address,
    chain,
    argMaxState(perps, timestamp_millis) as perps_state,
    argMaxState(spots, timestamp_millis) as spots_state,
    argMaxState(vaults, timestamp_millis) as vaults_state,
    argMaxState(net_spots_deposit, timestamp_millis) as net_spots_deposit_state,
    argMaxState(net_perps_deposit, timestamp_millis) as net_perps_deposit_state,
    argMaxState(net_vaults_deposit, timestamp_millis) as net_vaults_deposit_state,
    maxState(timestamp_millis) as timestamp_millis_state
FROM user_portfolio
WHERE chain != 'all'
GROUP BY user_address, chain;

