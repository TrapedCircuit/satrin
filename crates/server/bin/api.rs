use satrin_core::{
    datahub::{clickhouse::ClickHouseClient, postgres::PostgresClient, redis::RedisClient},
    tracing::setup_tracing,
};
use satrin_server::{config::ApiConfig, models::Resourcer};

#[tokio::main]
async fn main() {
    setup_tracing();

    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let config = ApiConfig::get();

    let db = PostgresClient::new(
        &config.indexer_database_url,
        config.indexer_max_connections,
        config.indexer_need_migrate,
    )
    .await
    .unwrap();

    // Initialize ClickHouse client
    let clickhouse = ClickHouseClient::new(
        &config.clickhouse_url,
        &config.clickhouse_user,
        &config.clickhouse_password,
        &config.clickhouse_database,
    );

    let redis = RedisClient::new(&config.redis_url).await.unwrap();

    let resourcer = Resourcer::new(db, redis, clickhouse);

    satrin_server::api::spawn_server(resourcer.clone(), config.port).await.unwrap();
}
