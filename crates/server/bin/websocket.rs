use satrin_core::tracing::setup_tracing;
use satrin_server::{
    config::WsConfig,
    websocket::{core::WebSocketCore, downstream::DownStreams, server::ApiServer},
};
use tokio::sync::mpsc;

#[tokio::main]
async fn main() {
    dotenv::dotenv().ok();
    setup_tracing();

    tracing::info!("Starting superstack-websocket service");
    let config = WsConfig::from_env();
    let (downstream_tx, downstream_rx) = mpsc::channel(1000);
    let core = WebSocketCore::new(&config, downstream_tx).await;
    let downstreams = DownStreams::new(core.router(), &config, downstream_rx)
        .await
        .expect("Failed to create downstreams");
    let server = ApiServer::new(core, config.port);

    tracing::info!("All components initialized");

    tokio::select! {
        _ = server.run() => {
            tracing::warn!("Server exited");
        }
        _ = downstreams.run() => {
            tracing::warn!("Downstreams exited");
        }
    }
}
