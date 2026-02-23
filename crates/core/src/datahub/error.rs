#[derive(Debug, thiserror::Error)]
pub enum DataProviderError {
    #[error("ClickHouse error: {0}")]
    ClickHouseError(#[from] clickhouse::error::Error),

    #[cfg(feature = "embeded")]
    #[error("Embedded store error: {0}")]
    EmbeddedStoreError(#[from] crate::datahub::store::error::EmbeddedStoreError),

    #[error("Kafka error: {0}")]
    Kafka(#[from] crate::datahub::kafka::KafkaError),

    #[error("Redis error: {0}")]
    RedisError(#[from] redis::RedisError),

    #[error("Postgres error: {0}")]
    PostgresError(#[from] sqlx::Error),

    #[error("Migrate error: {0}")]
    MigrateError(#[from] sqlx::migrate::MigrateError),

    #[error("JSON serialization error: {0}")]
    JsonError(#[from] serde_json::Error),

    #[error("Self Defined Data Provider Error: {0}")]
    AnyhowError(#[from] anyhow::Error),
}

pub(crate) type Result<T> = core::result::Result<T, DataProviderError>;
