-- Add pre-computed delta fields to statistic tables
-- These fields are calculated during ETL: (current_px - prev_px) / prev_px * 100
-- Stored as percentage (e.g., 5.25 means +5.25%)

-- Token statistic: add price_change
ALTER TABLE token_statistic ADD COLUMN IF NOT EXISTS price_change DOUBLE PRECISION NOT NULL DEFAULT 0;

-- Perp asset statistic: add price_change
ALTER TABLE perp_asset_statistic ADD COLUMN IF NOT EXISTS price_change DOUBLE PRECISION NOT NULL DEFAULT 0;

-- Index for sorting by price_change (top gainers/losers)
CREATE INDEX IF NOT EXISTS idx_token_statistic_price_change
    ON token_statistic (network, timeframe, is_current, price_change DESC NULLS LAST);

CREATE INDEX IF NOT EXISTS idx_perp_asset_statistic_price_change
    ON perp_asset_statistic (network, timeframe, is_current, price_change DESC NULLS LAST);
