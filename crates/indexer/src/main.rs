use satrin_core::provider::hyperliquid::{HttpClient, WsClient};
use satrin_indexer::{
    config::Config, healthz, hypercore::HypercoreIndexer, lighter::LighterIndexer, utils,
};

#[tokio::main]
async fn main() {
    dotenv::dotenv().ok();

    // Setup datahub
    {
        satrin_core::tracing::setup_tracing();

        // Initialize indexer db
        tracing::info!("Initializing indexer db");
        let _pg = utils::get_postgres().await;

        // Initialize redis indexes
        tracing::info!("Initializing redis");
        let _redis = utils::get_redis().await;

        // initialize clickhouse client
        tracing::info!("Initializing clickhouse client");
        let _clickhouse = utils::get_clickhouse().await;
    }

    // Start healthz server
    let healthz_server = healthz::spawn_server(Config::get().port, "/hz");

    // Start hypercore indexer
    let http_client = HttpClient::mainnet();
    let ws_client = WsClient::mainnet();
    let hypercore = HypercoreIndexer::new(http_client, ws_client)
        .run()
        .await
        .expect("Failed to run hypercore indexer");

    // Start lighter indexer
    let lighter = LighterIndexer::default().run().await;

    tokio::select!(
        _ = healthz_server => {
            tracing::info!("Healthz server exited");
        },
        _ = hypercore => {
            tracing::info!("Hypercore indexer exited");
        },
        _ = lighter => {
            tracing::info!("Lighter indexer exited");
        },
    );
}
