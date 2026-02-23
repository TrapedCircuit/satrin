-- Perp Statistics Table for PostgreSQL
-- Only stores statistics, metadata is JOINed from perp table
-- Stores current and previous window rows (is_current flag)
CREATE TABLE IF NOT EXISTS perp_statistic (
    -- Perp identifiers (Primary Key)
    network VARCHAR(32) NOT NULL,
    exchange VARCHAR(32) NOT NULL,
    perp_id VARCHAR(128) NOT NULL,
    timeframe VARCHAR(8) NOT NULL,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,

    -- Latest update timestamp (milliseconds)
    updated_at BIGINT NOT NULL DEFAULT 0,

    -- State statistics (from PerpStateStatistic)
    px DOUBLE PRECISION NOT NULL DEFAULT 0,
    open_interest DOUBLE PRECISION NOT NULL DEFAULT 0,
    liquidity DOUBLE PRECISION NOT NULL DEFAULT 0,
    funding_rate DOUBLE PRECISION NOT NULL DEFAULT 0,
    day_volume DOUBLE PRECISION NOT NULL DEFAULT 0,

    -- Trade statistics (from PerpTradeStatistic)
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

    PRIMARY KEY (network, exchange, perp_id, timeframe, is_current)
);

-- Volume index moved to 10018_wide_table_indexes.sql (trend index covers this)

-- Index for sorting by open_interest (NULLS LAST required to match query ORDER BY)
CREATE INDEX IF NOT EXISTS idx_perp_statistic_oi ON perp_statistic (network, exchange, timeframe, is_current, open_interest DESC NULLS LAST);

-- Index for sorting by funding_rate
CREATE INDEX IF NOT EXISTS idx_perp_statistic_funding ON perp_statistic (network, exchange, timeframe, is_current, funding_rate DESC NULLS LAST);
