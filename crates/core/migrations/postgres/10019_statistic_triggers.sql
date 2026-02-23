-- Triggers to auto-insert default statistic rows when new entities are created
-- Timeframes: 15m, 30m, 1h, 4h, 1d, 7d

-- ============================================================================
-- Perp Asset Statistic Trigger
-- ============================================================================
CREATE OR REPLACE FUNCTION insert_perp_asset_statistic_defaults()
RETURNS TRIGGER AS $$
DECLARE
    tf TEXT;
    tfs TEXT[] := ARRAY['15m', '30m', '1h', '4h', '1d', '7d'];
BEGIN
    FOREACH tf IN ARRAY tfs LOOP
        INSERT INTO perp_asset_statistic (network, asset_id, timeframe, is_current)
        VALUES (NEW.network, NEW.asset_id, tf, true)
        ON CONFLICT (network, asset_id, timeframe, is_current) DO NOTHING;

        INSERT INTO perp_asset_statistic (network, asset_id, timeframe, is_current)
        VALUES (NEW.network, NEW.asset_id, tf, false)
        ON CONFLICT (network, asset_id, timeframe, is_current) DO NOTHING;
    END LOOP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_perp_asset_insert_stats ON perp_asset;
CREATE TRIGGER trg_perp_asset_insert_stats
    AFTER INSERT ON perp_asset
    FOR EACH ROW
    EXECUTE FUNCTION insert_perp_asset_statistic_defaults();

-- ============================================================================
-- Token Statistic Trigger
-- ============================================================================
CREATE OR REPLACE FUNCTION insert_token_statistic_defaults()
RETURNS TRIGGER AS $$
DECLARE
    tf TEXT;
    tfs TEXT[] := ARRAY['15m', '30m', '1h', '4h', '1d', '7d'];
BEGIN
    FOREACH tf IN ARRAY tfs LOOP
        INSERT INTO token_statistic (network, token_id, timeframe, is_current)
        VALUES (NEW.network, NEW.token_id, tf, true)
        ON CONFLICT (network, token_id, timeframe, is_current) DO NOTHING;

        INSERT INTO token_statistic (network, token_id, timeframe, is_current)
        VALUES (NEW.network, NEW.token_id, tf, false)
        ON CONFLICT (network, token_id, timeframe, is_current) DO NOTHING;
    END LOOP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_token_insert_stats ON token;
CREATE TRIGGER trg_token_insert_stats
    AFTER INSERT ON token
    FOR EACH ROW
    EXECUTE FUNCTION insert_token_statistic_defaults();

-- ============================================================================
-- Pool Statistic Trigger
-- ============================================================================
CREATE OR REPLACE FUNCTION insert_pool_statistic_defaults()
RETURNS TRIGGER AS $$
DECLARE
    tf TEXT;
    tfs TEXT[] := ARRAY['15m', '30m', '1h', '4h', '1d', '7d'];
BEGIN
    FOREACH tf IN ARRAY tfs LOOP
        INSERT INTO pool_statistic (network, exchange, pool_id, timeframe, is_current)
        VALUES (NEW.network, NEW.exchange, NEW.pool_id, tf, true)
        ON CONFLICT (network, exchange, pool_id, timeframe, is_current) DO NOTHING;

        INSERT INTO pool_statistic (network, exchange, pool_id, timeframe, is_current)
        VALUES (NEW.network, NEW.exchange, NEW.pool_id, tf, false)
        ON CONFLICT (network, exchange, pool_id, timeframe, is_current) DO NOTHING;
    END LOOP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_pool_insert_stats ON pool;
CREATE TRIGGER trg_pool_insert_stats
    AFTER INSERT ON pool
    FOR EACH ROW
    EXECUTE FUNCTION insert_pool_statistic_defaults();

-- ============================================================================
-- Perp Statistic Trigger
-- ============================================================================
CREATE OR REPLACE FUNCTION insert_perp_statistic_defaults()
RETURNS TRIGGER AS $$
DECLARE
    tf TEXT;
    tfs TEXT[] := ARRAY['15m', '30m', '1h', '4h', '1d', '7d'];
BEGIN
    FOREACH tf IN ARRAY tfs LOOP
        INSERT INTO perp_statistic (network, exchange, perp_id, timeframe, is_current)
        VALUES (NEW.network, NEW.exchange, NEW.pool_id, tf, true)
        ON CONFLICT (network, exchange, perp_id, timeframe, is_current) DO NOTHING;

        INSERT INTO perp_statistic (network, exchange, perp_id, timeframe, is_current)
        VALUES (NEW.network, NEW.exchange, NEW.pool_id, tf, false)
        ON CONFLICT (network, exchange, perp_id, timeframe, is_current) DO NOTHING;
    END LOOP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_perp_insert_stats ON perp;
CREATE TRIGGER trg_perp_insert_stats
    AFTER INSERT ON perp
    FOR EACH ROW
    EXECUTE FUNCTION insert_perp_statistic_defaults();
