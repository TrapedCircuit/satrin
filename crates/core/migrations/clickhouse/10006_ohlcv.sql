-- ===================================================
-- OHLCV Candle Aggregations for Spot and Perp Trades
-- Unified schema with network/exchange/pool_id
-- Full timeframe hierarchy: 1s -> 5s -> 15s -> 30s -> 1m -> 5m -> 15m -> 30m -> 1h -> 4h -> 8h -> 12h -> 1d -> 3d -> 7d -> 30d
-- ===================================================

-- ===================================================
-- SPOT TRADE CANDLES
-- ===================================================

-- 1s candle table (base level from trade)
CREATE TABLE IF NOT EXISTS candle_1s (
    network String,
    exchange String,
    pool_id String,
    start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 1 DAY;

-- MV: trade -> 1s
CREATE MATERIALIZED VIEW IF NOT EXISTS candle_1s_mv TO candle_1s AS
SELECT
    network, exchange, pool_id,
    toStartOfInterval(toDateTime64(timestamp_millis / 1000, 3), INTERVAL 1 SECOND) AS start_time,
    argMinState(toFloat64(px), toDateTime64(timestamp_millis / 1000, 3)) AS open,
    maxState(toFloat64(px)) AS high,
    minState(toFloat64(px)) AS low,
    argMaxState(toFloat64(px), toDateTime64(timestamp_millis / 1000, 3)) AS close,
    sumState(toFloat64(volume)) AS volume,
    countState() AS trade_count
FROM trade
GROUP BY network, exchange, pool_id, start_time;

-- 5s candle table
CREATE TABLE IF NOT EXISTS candle_5s (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 1 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS candle_5s_mv TO candle_5s AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 5 SECOND) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM candle_1s GROUP BY network, exchange, pool_id, start_time;

-- 15s candle table
CREATE TABLE IF NOT EXISTS candle_15s (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 3 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS candle_15s_mv TO candle_15s AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 15 SECOND) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM candle_5s GROUP BY network, exchange, pool_id, start_time;

-- 30s candle table
CREATE TABLE IF NOT EXISTS candle_30s (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 3 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS candle_30s_mv TO candle_30s AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 30 SECOND) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM candle_15s GROUP BY network, exchange, pool_id, start_time;

-- 1m candle table
CREATE TABLE IF NOT EXISTS candle_1m (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 7 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS candle_1m_mv TO candle_1m AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 1 MINUTE) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM candle_30s GROUP BY network, exchange, pool_id, start_time;

-- 5m candle table
CREATE TABLE IF NOT EXISTS candle_5m (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 7 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS candle_5m_mv TO candle_5m AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 5 MINUTE) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM candle_1m GROUP BY network, exchange, pool_id, start_time;

-- 15m candle table
CREATE TABLE IF NOT EXISTS candle_15m (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 14 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS candle_15m_mv TO candle_15m AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 15 MINUTE) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM candle_5m GROUP BY network, exchange, pool_id, start_time;

-- 30m candle table
CREATE TABLE IF NOT EXISTS candle_30m (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 14 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS candle_30m_mv TO candle_30m AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 30 MINUTE) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM candle_15m GROUP BY network, exchange, pool_id, start_time;

-- 1h candle table
CREATE TABLE IF NOT EXISTS candle_1h (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 1 MONTH;

CREATE MATERIALIZED VIEW IF NOT EXISTS candle_1h_mv TO candle_1h AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 1 HOUR) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM candle_30m GROUP BY network, exchange, pool_id, start_time;

-- 4h candle table
CREATE TABLE IF NOT EXISTS candle_4h (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 1 MONTH;

CREATE MATERIALIZED VIEW IF NOT EXISTS candle_4h_mv TO candle_4h AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 4 HOUR) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM candle_1h GROUP BY network, exchange, pool_id, start_time;

-- 8h candle table
CREATE TABLE IF NOT EXISTS candle_8h (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 3 MONTH;

CREATE MATERIALIZED VIEW IF NOT EXISTS candle_8h_mv TO candle_8h AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 8 HOUR) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM candle_4h GROUP BY network, exchange, pool_id, start_time;

-- 12h candle table
CREATE TABLE IF NOT EXISTS candle_12h (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 3 MONTH;

CREATE MATERIALIZED VIEW IF NOT EXISTS candle_12h_mv TO candle_12h AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 12 HOUR) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM candle_8h GROUP BY network, exchange, pool_id, start_time;

-- 1d candle table
CREATE TABLE IF NOT EXISTS candle_1d (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 1 YEAR;

CREATE MATERIALIZED VIEW IF NOT EXISTS candle_1d_mv TO candle_1d AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 1 DAY) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM candle_12h GROUP BY network, exchange, pool_id, start_time;

-- 3d candle table
CREATE TABLE IF NOT EXISTS candle_3d (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 1 YEAR;

CREATE MATERIALIZED VIEW IF NOT EXISTS candle_3d_mv TO candle_3d AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 3 DAY) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM candle_1d GROUP BY network, exchange, pool_id, start_time;

-- 7d candle table
CREATE TABLE IF NOT EXISTS candle_7d (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 2 YEAR;

CREATE MATERIALIZED VIEW IF NOT EXISTS candle_7d_mv TO candle_7d AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 7 DAY) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM candle_1d GROUP BY network, exchange, pool_id, start_time;

-- 30d candle table
CREATE TABLE IF NOT EXISTS candle_30d (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 5 YEAR;

CREATE MATERIALIZED VIEW IF NOT EXISTS candle_30d_mv TO candle_30d AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 30 DAY) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM candle_3d GROUP BY network, exchange, pool_id, start_time;

-- ===================================================
-- PERP TRADE CANDLES
-- ===================================================

-- 1s perp candle table (base level from perp_trade)
CREATE TABLE IF NOT EXISTS perp_candle_1s (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 1 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_candle_1s_mv TO perp_candle_1s AS
SELECT
    network, exchange, pool_id,
    toStartOfInterval(toDateTime64(timestamp_millis / 1000, 3), INTERVAL 1 SECOND) AS start_time,
    argMinState(toFloat64(px), toDateTime64(timestamp_millis / 1000, 3)) AS open,
    maxState(toFloat64(px)) AS high,
    minState(toFloat64(px)) AS low,
    argMaxState(toFloat64(px), toDateTime64(timestamp_millis / 1000, 3)) AS close,
    sumState(toFloat64(volume)) AS volume,
    countState() AS trade_count
FROM perp_trade
GROUP BY network, exchange, pool_id, start_time;

-- 5s perp candle table
CREATE TABLE IF NOT EXISTS perp_candle_5s (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 1 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_candle_5s_mv TO perp_candle_5s AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 5 SECOND) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM perp_candle_1s GROUP BY network, exchange, pool_id, start_time;

-- 15s perp candle table
CREATE TABLE IF NOT EXISTS perp_candle_15s (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 3 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_candle_15s_mv TO perp_candle_15s AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 15 SECOND) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM perp_candle_5s GROUP BY network, exchange, pool_id, start_time;

-- 30s perp candle table
CREATE TABLE IF NOT EXISTS perp_candle_30s (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 3 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_candle_30s_mv TO perp_candle_30s AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 30 SECOND) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM perp_candle_15s GROUP BY network, exchange, pool_id, start_time;

-- 1m perp candle table
CREATE TABLE IF NOT EXISTS perp_candle_1m (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 7 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_candle_1m_mv TO perp_candle_1m AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 1 MINUTE) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM perp_candle_30s GROUP BY network, exchange, pool_id, start_time;

-- 5m perp candle table
CREATE TABLE IF NOT EXISTS perp_candle_5m (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 7 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_candle_5m_mv TO perp_candle_5m AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 5 MINUTE) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM perp_candle_1m GROUP BY network, exchange, pool_id, start_time;

-- 15m perp candle table
CREATE TABLE IF NOT EXISTS perp_candle_15m (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 14 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_candle_15m_mv TO perp_candle_15m AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 15 MINUTE) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM perp_candle_5m GROUP BY network, exchange, pool_id, start_time;

-- 30m perp candle table
CREATE TABLE IF NOT EXISTS perp_candle_30m (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 14 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_candle_30m_mv TO perp_candle_30m AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 30 MINUTE) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM perp_candle_15m GROUP BY network, exchange, pool_id, start_time;

-- 1h perp candle table
CREATE TABLE IF NOT EXISTS perp_candle_1h (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 1 MONTH;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_candle_1h_mv TO perp_candle_1h AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 1 HOUR) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM perp_candle_30m GROUP BY network, exchange, pool_id, start_time;

-- 4h perp candle table
CREATE TABLE IF NOT EXISTS perp_candle_4h (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 1 MONTH;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_candle_4h_mv TO perp_candle_4h AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 4 HOUR) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM perp_candle_1h GROUP BY network, exchange, pool_id, start_time;

-- 8h perp candle table
CREATE TABLE IF NOT EXISTS perp_candle_8h (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 3 MONTH;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_candle_8h_mv TO perp_candle_8h AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 8 HOUR) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM perp_candle_4h GROUP BY network, exchange, pool_id, start_time;

-- 12h perp candle table
CREATE TABLE IF NOT EXISTS perp_candle_12h (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 3 MONTH;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_candle_12h_mv TO perp_candle_12h AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 12 HOUR) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM perp_candle_8h GROUP BY network, exchange, pool_id, start_time;

-- 1d perp candle table
CREATE TABLE IF NOT EXISTS perp_candle_1d (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 1 YEAR;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_candle_1d_mv TO perp_candle_1d AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 1 DAY) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM perp_candle_12h GROUP BY network, exchange, pool_id, start_time;

-- 3d perp candle table
CREATE TABLE IF NOT EXISTS perp_candle_3d (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 1 YEAR;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_candle_3d_mv TO perp_candle_3d AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 3 DAY) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM perp_candle_1d GROUP BY network, exchange, pool_id, start_time;

-- 7d perp candle table
CREATE TABLE IF NOT EXISTS perp_candle_7d (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 2 YEAR;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_candle_7d_mv TO perp_candle_7d AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 7 DAY) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM perp_candle_1d GROUP BY network, exchange, pool_id, start_time;

-- 30d perp candle table
CREATE TABLE IF NOT EXISTS perp_candle_30d (
    network String, exchange String, pool_id String, start_time DateTime64(3),
    open AggregateFunction(argMin, Float64, DateTime64(3)),
    high AggregateFunction(max, Float64),
    low AggregateFunction(min, Float64),
    close AggregateFunction(argMax, Float64, DateTime64(3)),
    volume AggregateFunction(sum, Float64),
    trade_count AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
ORDER BY (network, exchange, pool_id, start_time)
PARTITION BY toYYYYMM(start_time)
TTL toDateTime(start_time) + INTERVAL 5 YEAR;

CREATE MATERIALIZED VIEW IF NOT EXISTS perp_candle_30d_mv TO perp_candle_30d AS
SELECT network, exchange, pool_id,
    toStartOfInterval(start_time, INTERVAL 30 DAY) AS start_time,
    argMinMergeState(open) AS open, maxMergeState(high) AS high,
    minMergeState(low) AS low, argMaxMergeState(close) AS close,
    sumMergeState(volume) AS volume, countMergeState(trade_count) AS trade_count
FROM perp_candle_3d GROUP BY network, exchange, pool_id, start_time;
