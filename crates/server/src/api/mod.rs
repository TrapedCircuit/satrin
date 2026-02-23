pub mod types;
pub mod v1;

use crate::models::Resourcer;
use axum::extract::Request;
use std::net::SocketAddr;
use tokio::{net::TcpListener, task::JoinHandle};
use tower_http::{
    cors::{Any, CorsLayer},
    trace::TraceLayer,
};

pub fn spawn_server(storage_state: Resourcer, port: u16) -> JoinHandle<()> {
    tokio::spawn(async move {
        let api = v1::router(storage_state.clone()).layer(cors_layer()).layer(
            TraceLayer::new_for_http()
                .make_span_with(|req: &Request| {
                    let method = req.method();
                    let uri = req.uri();
                    tracing::info_span!("request", %method, %uri)
                })
                .on_request(|req: &Request, _span: &tracing::Span| {
                    let method = req.method();
                    let uri = req.uri();
                    let path = uri.path();
                    if path == "/api/v1/health" {
                        tracing::debug!("{} {} {}", method, uri, path);
                    } else {
                        tracing::info!("{} {} {}", method, uri, path);
                    }
                }),
        );

        let addr = SocketAddr::from(([0, 0, 0, 0], port));
        let listener = TcpListener::bind(addr).await.unwrap();
        tracing::info!("API server starting on {}", addr);

        match axum::serve(listener, api).await {
            Ok(_) => {}
            Err(e) => tracing::error!("Server error: {}", e),
        }
    })
}

fn cors_layer() -> CorsLayer {
    CorsLayer::new().allow_methods(Any).allow_origin(Any).allow_headers(Any)
}
