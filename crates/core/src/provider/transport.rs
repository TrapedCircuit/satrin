//! Transport abstraction for request/response pattern.

use crate::provider::pubsub;
use serde::{Serialize, de::DeserializeOwned};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("connection: {0}")]
    Connection(String),
    #[error("request: {0}")]
    Request(String),
    #[error("response: {0}")]
    Response(String),
    #[error("timeout")]
    Timeout,
    #[error("pubsub: {0}")]
    Pubsub(#[from] pubsub::WsError),
    #[error("{0}")]
    Other(#[from] anyhow::Error),
}

pub type Result<T> = std::result::Result<T, Error>;

/// Transport trait for request/response pattern.
/// Works for both HTTP and WebSocket.
pub trait Transport {
    fn request<Req, Resp>(
        &self,
        req: &Req,
    ) -> impl std::future::Future<Output = Result<Resp>> + Send
    where
        Req: Serialize + Sync,
        Resp: DeserializeOwned;
}
