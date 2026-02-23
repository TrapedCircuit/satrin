//! Utility functions and singleton clients.

use std::sync::OnceLock;

use satrin_core::{
    datahub::{clickhouse::ClickHouseClient, postgres::PostgresClient, redis::RedisClient},
    provider::thirdparty::{coinmarketcap::CoinMarketCapProvider, utils as provider_utils},
};
use tokio::sync::OnceCell;

use crate::config::Config;

// =============================================================================
// Postgres Client
// =============================================================================

pub async fn get_postgres() -> &'static PostgresClient {
    static POSTGRES: OnceCell<PostgresClient> = OnceCell::const_new();
    POSTGRES
        .get_or_init(|| async {
            let config = Config::get();
            PostgresClient::new(
                &config.postgres_indexer_database_url,
                config.postgres_indexer_max_connections,
                true,
            )
            .await
            .expect("Failed to initialize postgres")
        })
        .await
}

// =============================================================================
// Redis Client
// =============================================================================

pub async fn get_redis() -> &'static RedisClient {
    static REDIS: OnceCell<RedisClient> = OnceCell::const_new();
    REDIS
        .get_or_init(|| async {
            let config = Config::get();
            RedisClient::new(&config.redis_url).await.expect("Failed to initialize redis")
        })
        .await
}

// =============================================================================
// ClickHouse Client
// =============================================================================

pub async fn get_clickhouse() -> &'static ClickHouseClient {
    static CLICKHOUSE: OnceCell<ClickHouseClient> = OnceCell::const_new();
    CLICKHOUSE
        .get_or_init(|| async {
            let config = Config::get();
            let ch = ClickHouseClient::new(
                &config.clickhouse_url,
                &config.clickhouse_user,
                &config.clickhouse_password,
                &config.clickhouse_database,
            );

            ch.migrator().run().await.expect("Failed to run clickhouse migrations");
            ch
        })
        .await
}

// =============================================================================
// CoinMarketCap Provider
// =============================================================================

pub fn get_cmc_provider() -> &'static CoinMarketCapProvider {
    static PROVIDER: OnceLock<CoinMarketCapProvider> = OnceLock::new();
    PROVIDER.get_or_init(|| {
        let cfg = Config::get();
        CoinMarketCapProvider::from_comma_separated(&cfg.cmc_api_key)
    })
}

// =============================================================================
// Re-export utility functions
// =============================================================================

pub use provider_utils::value_float_to_decimal;
