-- Pool Statistics Table for PostgreSQL
-- Only stores statistics, metadata is JOINed from pool table
-- Stores current and previous window rows (is_current flag)
CREATE TABLE IF NOT EXISTS pool_statistic (
    -- Pool identifiers (Primary Key)
    network VARCHAR(32) NOT NULL,
    exchange VARCHAR(32) NOT NULL,
    pool_id VARCHAR(128) NOT NULL,
    timeframe VARCHAR(8) NOT NULL,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,

    -- Latest update timestamp (milliseconds)
    updated_at BIGINT NOT NULL DEFAULT 0,

    -- State statistics (from PoolStateStatistic)
    px DOUBLE PRECISION NOT NULL DEFAULT 0,
    liquidity DOUBLE PRECISION NOT NULL DEFAULT 0,
    day_volume DOUBLE PRECISION NOT NULL DEFAULT 0,

    -- Trade statistics (from PoolTradeStatistic)
    latest_px DOUBLE PRECISION NOT NULL DEFAULT 0,
    quote_px DOUBLE PRECISION NOT NULL DEFAULT 0,
    volume DOUBLE PRECISION NOT NULL DEFAULT 0,
    buy_volume DOUBLE PRECISION NOT NULL DEFAULT 0,
    sell_volume DOUBLE PRECISION NOT NULL DEFAULT 0,
    txns BIGINT NOT NULL DEFAULT 0,
    buy_txns BIGINT NOT NULL DEFAULT 0,
    sell_txns BIGINT NOT NULL DEFAULT 0,
    makers BIGINT NOT NULL DEFAULT 0,
    buyers BIGINT NOT NULL DEFAULT 0,
    sellers BIGINT NOT NULL DEFAULT 0,

    PRIMARY KEY (network, exchange, pool_id, timeframe, is_current)
);

-- Volume index moved to 10018_wide_table_indexes.sql (trend index covers this)
-- Additional sort indexes can be added as needed
