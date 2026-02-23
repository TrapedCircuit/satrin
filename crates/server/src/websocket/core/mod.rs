use futures::{Sink, SinkExt, StreamExt};
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc;
use yawc::{
    UpgradeFut,
    close::CloseCode,
    frame::{Frame, OpCode},
};

use crate::{
    config::WsConfig,
    websocket::{
        core::router::Router,
        downstream::DownStreamCmd,
        types::{
            connection::ConnectionId,
            errors::{WsError, WsResult},
            ws::{WsIn, WsOut},
        },
    },
};

pub mod auth;
pub mod rate_limit;
pub mod router;

#[derive(Debug, Clone)]
pub struct WebSocketCore {
    router: Router,
    timeout_duration: Duration,
    // TODO(ethan): Add rate limit
    // rate_limiter: RateLimiter,
    // TODO(ethan): Add AuthService
    // auth: AuthService
}

impl WebSocketCore {
    pub async fn new(config: &WsConfig, downstream_tx: mpsc::Sender<DownStreamCmd>) -> Arc<Self> {
        let router = Router::new(downstream_tx);
        let timeout_duration = Duration::from_secs(config.timeout_duration);

        let core = Self { router, timeout_duration };

        Arc::new(core)
    }

    pub fn router(&self) -> &Router {
        &self.router
    }

    pub async fn handle_socket(
        &self,
        fut: UpgradeFut,
        _conn_info: std::net::SocketAddr,
    ) -> anyhow::Result<()> {
        let ws = fut.await?;

        let (tx, mut rx) = mpsc::unbounded_channel::<WsOut>();
        let (mut writer, mut reader) = ws.split();

        let mut timeout = tokio::time::interval(self.timeout_duration);
        // Consume the immediate first tick so the first timeout waits for a full interval
        timeout.tick().await;

        let conn_id = ConnectionId::new();
        let router = self.router.clone();

        router.add_connection(conn_id, tx).await;
        loop {
            tokio::select! {
                // read from websocket
                msg_in = reader.next() => {
                    let msg_in = match msg_in {
                        Some(msg) => msg,
                        None => {
                            tracing::warn!("Connection closed");
                            break;
                        }
                    };
                    match msg_in.opcode() {
                        OpCode::Text | OpCode::Binary => {
                            let wsin = match Self::parse_ws_in(msg_in.payload()) {
                                Ok(ws_in) => ws_in,
                                Err(err) => {
                                    tracing::warn!("invalid ws message: {}", err);
                                    Self::send_frame(&mut writer, err.to_ws_out()).await?;
                                    continue;
                                }
                            };

                            let ws_out = match Self::handle_wsin(&router, conn_id, wsin).await {
                                Ok(ws_out) => ws_out,
                                Err(err) => {
                                    tracing::warn!("ws handler error: {}", err);
                                    err.to_ws_out()
                                }
                            };

                            Self::send_frame(&mut writer, ws_out).await?;

                            timeout.reset();
                        },
                        OpCode::Close => {
                            tracing::warn!("Connection sent closed");
                            break;
                        }
                        OpCode::Pong | OpCode::Ping => {},
                        _ => {
                            if let Err(e) = writer.send(Frame::close(CloseCode::Unsupported, "not supported opcode")).await {
                                tracing::error!("Failed to send close: {}", e);
                            }
                            break;
                        }
                    }
                },
                // write to websocket
                msg_out = rx.recv() => {
                    let ws_out = match msg_out {
                        Some(msg) => msg,
                        None => {
                            tracing::warn!("router tx closed");
                            break;
                        }
                    };

                    if let Err(err) = Self::send_frame(&mut writer, ws_out).await {
                        tracing::error!("Failed to send ws_out: {}", err);
                        break;
                    }
                },
                // timeout
                _ = timeout.tick() => {
                    tracing::warn!("Connection timed out");
                    break;
                }
            }
        }

        router.remove_connection(conn_id).await;

        Ok(())
    }
}

/// handler
impl WebSocketCore {
    async fn handle_wsin(router: &Router, conn_id: ConnectionId, ws_in: WsIn) -> WsResult<WsOut> {
        match ws_in {
            WsIn::Subscribe { subscription } => {
                let subscription_id = router.subscribe(conn_id, &subscription).await?;
                Ok(WsOut::Subscribed {
                    subscription_id,
                    subscription_params: subscription.to_json(),
                })
            }
            WsIn::Unsubscribe { unsubscription } => {
                router.unsubscribe(conn_id, unsubscription.subscription_id).await?;
                Ok(WsOut::Unsubscribed { subscription_id: unsubscription.subscription_id })
            }
            WsIn::Ping => Ok(WsOut::Pong),
        }
    }

    fn parse_ws_in(payload: &[u8]) -> WsResult<WsIn> {
        serde_json::from_slice::<WsIn>(payload).map_err(WsError::from)
    }

    async fn send_frame<W>(writer: &mut W, message: WsOut) -> WsResult<()>
    where
        W: Sink<Frame, Error = yawc::WebSocketError> + Unpin,
    {
        let frame = message.to_frame()?;
        writer
            .send(frame)
            .await
            .map_err(|err| WsError::internal(format!("failed to send frame: {err}")))
    }
}
