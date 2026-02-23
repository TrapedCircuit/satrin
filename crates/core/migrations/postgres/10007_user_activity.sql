-- User activity table for storing user events
CREATE TABLE IF NOT EXISTS user_activity (
    id VARCHAR(128) NOT NULL,
    user_address VARCHAR(128) NOT NULL,
    tx_hash VARCHAR(128),
    network VARCHAR(32) NOT NULL,
    exchange VARCHAR(32),
    created_at BIGINT NOT NULL,
    event_type VARCHAR(32) NOT NULL,
    event JSONB NOT NULL,

    PRIMARY KEY (id)
);

-- Index for user queries with time ordering
-- This single index covers all user-based queries:
--   - user only: uses index directly
--   - user + network/exchange/event_type: uses index + in-memory filter (< 0.5ms for 100 rows)
-- Benchmark: 100K rows, all query patterns < 0.4ms
CREATE INDEX IF NOT EXISTS idx_user_activity_user
ON user_activity (user_address, created_at DESC);

-- Index for global time-based queries (recent activities across all users)
CREATE INDEX IF NOT EXISTS idx_user_activity_created_at
ON user_activity (created_at DESC);
