use tokio::sync::mpsc;
use uuid::Uuid;

use crate::websocket::types::{
    errors::{WsError, WsResult},
    ws::WsOut,
};

#[derive(Debug, Copy, Clone, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub struct ConnectionId(Uuid);

impl Default for ConnectionId {
    fn default() -> Self {
        Self::new()
    }
}

impl ConnectionId {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl std::fmt::Display for ConnectionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Debug)]
pub struct Connection {
    pub id: ConnectionId,
    pub tx: mpsc::UnboundedSender<WsOut>,
}

impl Connection {
    pub fn send(&self, message: WsOut) -> WsResult<()> {
        self.tx
            .send(message)
            .map_err(|err| WsError::internal(format!("failed to enqueue message: {err}")))?;
        Ok(())
    }

    pub fn id(&self) -> ConnectionId {
        self.id
    }
}
