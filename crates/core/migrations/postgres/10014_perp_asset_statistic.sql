-- Perp Asset Statistics Table for PostgreSQL
-- Only stores statistics, metadata is JOINed from perp_asset table
-- Stores current and previous window rows (is_current flag)
CREATE TABLE IF NOT EXISTS perp_asset_statistic (
    -- Asset identifiers (Primary Key)
    network VARCHAR(32) NOT NULL,
    asset_id VARCHAR(128) NOT NULL,
    timeframe VARCHAR(8) NOT NULL,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,

    -- Latest update timestamp (milliseconds)
    updated_at BIGINT NOT NULL DEFAULT 0,

    -- State statistics (from PerpAssetStateStatistic)
    px DOUBLE PRECISION NOT NULL DEFAULT 0,
    market_cap DOUBLE PRECISION,
    fdv DOUBLE PRECISION,
    open_interest DOUBLE PRECISION NOT NULL DEFAULT 0,
    liquidity DOUBLE PRECISION NOT NULL DEFAULT 0,
    funding_rate DOUBLE PRECISION NOT NULL DEFAULT 0,
    day_volume DOUBLE PRECISION NOT NULL DEFAULT 0,

    -- Trade statistics (from PerpAssetTradeStatistic)
    best_perp_id VARCHAR(128) NOT NULL DEFAULT '',
    latest_px DOUBLE PRECISION NOT NULL DEFAULT 0,
    volume DOUBLE PRECISION NOT NULL DEFAULT 0,
    buy_volume DOUBLE PRECISION NOT NULL DEFAULT 0,
    sell_volume DOUBLE PRECISION NOT NULL DEFAULT 0,
    txns BIGINT NOT NULL DEFAULT 0,
    buy_txns BIGINT NOT NULL DEFAULT 0,
    sell_txns BIGINT NOT NULL DEFAULT 0,
    makers BIGINT NOT NULL DEFAULT 0,
    buyers BIGINT NOT NULL DEFAULT 0,
    sellers BIGINT NOT NULL DEFAULT 0,

    -- Position statistics (from PerpAssetPositionStatistic)
    long_ntl DOUBLE PRECISION NOT NULL DEFAULT 0,
    long_size DOUBLE PRECISION NOT NULL DEFAULT 0,
    long_traders BIGINT NOT NULL DEFAULT 0,
    long_entry_avg DOUBLE PRECISION NOT NULL DEFAULT 0,
    long_pnl DOUBLE PRECISION NOT NULL DEFAULT 0,
    long_liq_px_dist DOUBLE PRECISION NOT NULL DEFAULT 0,  -- distance to liquidation (%)
    short_ntl DOUBLE PRECISION NOT NULL DEFAULT 0,
    short_size DOUBLE PRECISION NOT NULL DEFAULT 0,
    short_traders BIGINT NOT NULL DEFAULT 0,
    short_entry_avg DOUBLE PRECISION NOT NULL DEFAULT 0,
    short_pnl DOUBLE PRECISION NOT NULL DEFAULT 0,
    short_liq_px_dist DOUBLE PRECISION NOT NULL DEFAULT 0,  -- distance to liquidation (%)

    PRIMARY KEY (network, asset_id, timeframe, is_current)
);

-- Index for sorting by open_interest (NULLS LAST required to match query ORDER BY)
CREATE INDEX IF NOT EXISTS idx_perp_asset_statistic_oi ON perp_asset_statistic (network, timeframe, is_current, open_interest DESC NULLS LAST);

-- Index for sorting by funding_rate
CREATE INDEX IF NOT EXISTS idx_perp_asset_statistic_funding ON perp_asset_statistic (network, timeframe, is_current, funding_rate DESC NULLS LAST);
