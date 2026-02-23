-- Essential indexes for wide table query optimization
-- Only includes indexes that are actually used by query patterns
--
-- IMPORTANT: All DESC indexes MUST use "DESC NULLS LAST" to match query patterns
-- Otherwise PostgreSQL cannot use index ordering and falls back to expensive sort

-- =============================================================================
-- perp_asset_statistic indexes
-- =============================================================================

-- Trend index: volume + day_volume for "sort by volume" queries (most common)
CREATE INDEX IF NOT EXISTS idx_perp_asset_statistic_trend
ON perp_asset_statistic (network, timeframe, is_current, volume DESC NULLS LAST, day_volume DESC NULLS LAST);

-- =============================================================================
-- token_statistic indexes  
-- =============================================================================

-- Trend index: volume + day_volume for "sort by volume" queries
CREATE INDEX IF NOT EXISTS idx_token_statistic_trend
ON token_statistic (network, timeframe, is_current, volume DESC NULLS LAST, day_volume DESC NULLS LAST);

-- =============================================================================
-- pool_statistic indexes
-- =============================================================================

-- Trend index: volume + day_volume for "sort by volume" queries
CREATE INDEX IF NOT EXISTS idx_pool_statistic_trend
ON pool_statistic (network, exchange, timeframe, is_current, volume DESC NULLS LAST, day_volume DESC NULLS LAST);

-- =============================================================================
-- perp_statistic indexes
-- =============================================================================

-- Trend index: volume + day_volume for "sort by volume" queries
CREATE INDEX IF NOT EXISTS idx_perp_statistic_trend
ON perp_statistic (network, exchange, timeframe, is_current, volume DESC NULLS LAST, day_volume DESC NULLS LAST);
