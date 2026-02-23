-- Perp Position Statistics table for PostgreSQL (by individual perp)
-- This is a separate table because it has an additional is_leaderboard dimension
-- Stores current and previous window rows (is_current flag)
CREATE TABLE IF NOT EXISTS perp_position_statistic (
    -- Perp identifiers
    network VARCHAR(32) NOT NULL,
    exchange VARCHAR(32) NOT NULL,
    perp_id VARCHAR(128) NOT NULL,
    timeframe VARCHAR(8) NOT NULL,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,

    -- Leaderboard flag (true = top 10% users only, false = all users)
    is_leaderboard BOOLEAN NOT NULL DEFAULT FALSE,

    -- Latest update timestamp (milliseconds)
    updated_at BIGINT NOT NULL,

    -- Current window long position stats
    long_ntl DOUBLE PRECISION NOT NULL DEFAULT 0,
    long_size DOUBLE PRECISION NOT NULL DEFAULT 0,
    long_traders BIGINT NOT NULL DEFAULT 0,
    long_entry_avg DOUBLE PRECISION NOT NULL DEFAULT 0,
    long_pnl DOUBLE PRECISION NOT NULL DEFAULT 0,
    long_liq_px_dist DOUBLE PRECISION NOT NULL DEFAULT 0,  -- distance to liquidation (%)

    -- Current window short position stats
    short_ntl DOUBLE PRECISION NOT NULL DEFAULT 0,
    short_size DOUBLE PRECISION NOT NULL DEFAULT 0,
    short_traders BIGINT NOT NULL DEFAULT 0,
    short_entry_avg DOUBLE PRECISION NOT NULL DEFAULT 0,
    short_pnl DOUBLE PRECISION NOT NULL DEFAULT 0,
    short_liq_px_dist DOUBLE PRECISION NOT NULL DEFAULT 0,  -- distance to liquidation (%)

    PRIMARY KEY (network, exchange, perp_id, timeframe, is_leaderboard, is_current)
);

-- Index for querying by timeframe
CREATE INDEX IF NOT EXISTS idx_perp_position_statistic_timeframe ON perp_position_statistic (timeframe);

-- Index for querying recent updates
CREATE INDEX IF NOT EXISTS idx_perp_position_statistic_updated_at ON perp_position_statistic (updated_at DESC);

-- Index for querying by network, exchange, perp_id, timeframe, is_leaderboard
CREATE INDEX IF NOT EXISTS idx_perp_position_statistic_lookup ON perp_position_statistic (network, exchange, perp_id, timeframe, is_leaderboard);
