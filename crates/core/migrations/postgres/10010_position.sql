-- Position table for storing user positions
CREATE TABLE IF NOT EXISTS position (
    -- Network identifier
    network VARCHAR(32) NOT NULL,

    -- Token identifier
    token_id VARCHAR(128) NOT NULL,

    -- User address
    user_address VARCHAR(128) NOT NULL,

    -- Position size (can be negative for short positions)
    size NUMERIC NOT NULL,

    -- Entry price
    entry_px NUMERIC NOT NULL,

    -- Last update timestamp in milliseconds
    updated_at BIGINT NOT NULL,

    -- Primary key
    PRIMARY KEY (network, token_id, user_address)
);

-- Index for querying positions by user
CREATE INDEX IF NOT EXISTS idx_position_user
ON position (network, user_address);

-- Index for querying positions by token
CREATE INDEX IF NOT EXISTS idx_position_token
ON position (network, token_id);

-- Index for querying positions by update time
CREATE INDEX IF NOT EXISTS idx_position_updated
ON position (network, updated_at DESC);
