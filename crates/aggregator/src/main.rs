use crate::{
    aggregator::{perp_statistic, statistic},
    config::Config,
    consumer::user_activity,
    utils::{get_clickhouse, get_kafka_producer, get_postgres, get_redis},
};

mod aggregator;
mod config;
mod consumer;
mod healthz;
mod utils;

#[tokio::main]
async fn main() {
    dotenv::dotenv().ok();

    // Setup tracing
    satrin_core::tracing::setup_tracing();
    let config = Config::get();

    // Initialize DataHub clients
    let _db = get_postgres().await;
    let _clickhouse_client = get_clickhouse().await;
    let _kafka_producer = get_kafka_producer();
    let _redis_client = get_redis().await;

    // Start healthz server
    let healthz_server = healthz::spawn_server(config.port, "/hz");
    // Start statistic aggregator
    let statistic_aggregator = statistic::SpotStatisticAggregator::run();
    // Start perp statistic aggregator
    let perp_statistic_aggregator = perp_statistic::PerpStatisticAggregator::run();
    // Start user activity consumer
    let user_activity_consumer = user_activity::UserActivityConsumer::run().unwrap();

    tokio::select! {
        _ = healthz_server => {
            tracing::info!("Healthz server completed");
        }
        _ = statistic_aggregator => {
            tracing::info!("Statistic aggregator completed");
        }
        _ = perp_statistic_aggregator => {
            tracing::info!("Perp statistic aggregator completed");
        }
        _ = user_activity_consumer => {
            tracing::info!("User activity consumer completed");
        }
    }
}
