use std::net::SocketAddr;

use axum::routing::{Router, get};
use tokio::{net::TcpListener, task::JoinHandle};

async fn health() -> &'static str {
    "OK"
}

pub fn spawn_server(port: u16, router_path: &'static str) -> JoinHandle<()> {
    tokio::spawn(async move {
        let app = Router::new().route(router_path, get(health));
        let addr = SocketAddr::from(([0, 0, 0, 0], port));
        let listener = TcpListener::bind(addr).await.unwrap();

        tracing::info!("Indexer healthz server starting on {}", addr);

        match axum::serve(listener, app).await {
            Ok(_) => {}
            Err(e) => tracing::error!("Server error: {}", e),
        }
    })
}
