use std::{net::SocketAddr, sync::Arc};

use axum::{
    Router,
    extract::{ConnectInfo, State},
    http::StatusCode,
    response::IntoResponse,
    routing::get,
};
use tokio::task::JoinHandle;
use tracing::Instrument;

use crate::websocket::core::WebSocketCore;

pub async fn health_handler() -> impl IntoResponse {
    (StatusCode::OK, "ok")
}

pub async fn ws_handler(
    ws: yawc::IncomingUpgrade,
    State(core): State<Arc<WebSocketCore>>,
    ConnectInfo(info): ConnectInfo<SocketAddr>,
) -> impl IntoResponse {
    // TODO(ethan): auth

    let options = yawc::Options::default();
    let (response, fut) = match ws.upgrade(options) {
        Ok((response, fut)) => (response, fut),
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    };

    tracing::info!("Upgraded connection from {}", info);

    let core_clone = core.clone();
    tokio::spawn(
        async move {
            if let Err(e) = core_clone.handle_socket(fut, info).await {
                tracing::error!("Failed to handle WebSocket connection from {}: {}", info, e);
            }
        }
        .instrument(tracing::info_span!("ws", ip = info.to_string())),
    );

    response.into_response()
}

pub struct ApiServer {
    core: Arc<WebSocketCore>,
    port: u16,
}

impl ApiServer {
    pub fn new(core: Arc<WebSocketCore>, port: u16) -> Self {
        Self { core, port }
    }

    pub fn run(self) -> JoinHandle<()> {
        tracing::info!("Server running on port {}", self.port);
        tokio::spawn(async move {
            let app = Router::new()
                .route("/healthz", get(health_handler))
                .route("/ws", get(ws_handler))
                .with_state(self.core);
            let addr = format!("0.0.0.0:{}", self.port);
            let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();
            axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
                .await
                .unwrap();
        })
    }
}
