use std::sync::OnceLock;

use satrin_core::datahub::{
    clickhouse::ClickHouseClient,
    kafka::{KafkaConfig, KafkaProducer},
    postgres::PostgresClient,
};
use tokio::sync::OnceCell;

use crate::config::Config;
use satrin_core::datahub::redis::RedisClient;

pub async fn get_clickhouse() -> &'static ClickHouseClient {
    static CLICKHOUSE: OnceCell<ClickHouseClient> = OnceCell::const_new();
    CLICKHOUSE
        .get_or_init(|| async {
            let config = Config::get();

            // ch.migrator().run().await.expect("Failed to initialize clickhouse schema");

            ClickHouseClient::new(
                &config.clickhouse_url,
                &config.clickhouse_user,
                &config.clickhouse_password,
                &config.clickhouse_database,
            )
        })
        .await
}

pub async fn get_postgres() -> &'static PostgresClient {
    static POSTGRES: OnceCell<PostgresClient> = OnceCell::const_new();
    POSTGRES
        .get_or_init(|| async {
            let config = Config::get();
            PostgresClient::new(&config.pg_url, config.pg_max_connections, false)
                .await
                .expect("Failed to initialize postgres")
        })
        .await
}

pub fn get_kafka_producer() -> &'static KafkaProducer {
    static KAFKA_PRODUCER: OnceLock<KafkaProducer> = OnceLock::new();
    KAFKA_PRODUCER.get_or_init(|| {
        let config = Config::get();
        let kafka_config = KafkaConfig::confluent(
            config.kafka_bootstrap_servers.clone(),
            config.kafka_api_key.clone(),
            config.kafka_api_secret.clone(),
        );
        KafkaProducer::new(&kafka_config).expect("Failed to initialize kafka producer")
    })
}

pub async fn get_redis() -> &'static RedisClient {
    static REDIS: OnceCell<RedisClient> = OnceCell::const_new();
    REDIS
        .get_or_init(|| async {
            let config = Config::get();
            RedisClient::new(&config.redis_url).await.expect("Failed to initialize redis")
        })
        .await
}
