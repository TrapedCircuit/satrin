//! WebSocket PubSub client with shared connection.

use std::{collections::HashMap, sync::Arc, time::Duration};

use serde::{Serialize, de::DeserializeOwned};
use tokio::sync::{mpsc, oneshot};

use crate::provider::transport::{self, Transport};

#[derive(Debug, thiserror::Error)]
pub enum WsError {
    #[error("connection: {0}")]
    Connection(String),
    #[error("disconnected")]
    Disconnected,
    #[error("{0}")]
    Other(#[from] anyhow::Error),
}

pub type Result<T> = std::result::Result<T, WsError>;

pub struct Subscription<T> {
    rx: mpsc::Receiver<T>,
}

impl<T> Subscription<T> {
    pub async fn recv(&mut self) -> Option<T> {
        self.rx.recv().await
    }

    pub fn into_receiver(self) -> mpsc::Receiver<T> {
        self.rx
    }
}

type RawSender = mpsc::Sender<Vec<u8>>;
type OneshotSender = oneshot::Sender<Vec<u8>>;

struct ChannelSubs {
    subs: HashMap<u64, RawSender>,
    unsub_payload: Option<Vec<u8>>,
}

impl ChannelSubs {
    fn new(unsub_payload: Option<Vec<u8>>) -> Self {
        Self { subs: HashMap::new(), unsub_payload }
    }

    fn add(&mut self, id: u64, tx: RawSender) {
        self.subs.insert(id, tx);
    }

    fn remove(&mut self, id: u64) -> bool {
        self.subs.remove(&id);
        self.subs.is_empty()
    }

    async fn broadcast(&self, data: &[u8]) {
        for tx in self.subs.values() {
            let _ = tx.send(data.to_vec()).await;
        }
    }
}

enum Cmd {
    Subscribe {
        id: u64,
        channel: String,
        payload: Vec<u8>,
        unsub_payload: Option<Vec<u8>>,
        tx: RawSender,
    },
    Unsubscribe {
        id: u64,
        channel: String,
    },
    Send {
        payload: Vec<u8>,
    },
    Request {
        id: u64,
        payload: Vec<u8>,
        tx: OneshotSender,
    },
}

/// WebSocket PubSub client with shared connection.
pub struct PubSubClient {
    cmd_tx: mpsc::Sender<Cmd>,
    next_id: std::sync::atomic::AtomicU64,
    url: String,
}

impl PubSubClient {
    #[cfg(all(feature = "yawc", feature = "futures"))]
    pub async fn connect(url: impl Into<String>) -> Result<Arc<Self>> {
        Self::builder(url).connect().await
    }

    pub fn builder(url: impl Into<String>) -> PubSubClientBuilder {
        PubSubClientBuilder {
            url: url.into(),
            ping_interval: Duration::from_secs(10),
            skip_initial: 0,
        }
    }

    fn next_id(&self) -> u64 {
        self.next_id.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    }

    pub async fn subscribe<T, S, F>(
        &self,
        channel: &str,
        sub_msg: S,
        filter: F,
    ) -> Result<Subscription<T>>
    where
        T: Send + 'static,
        S: Serialize,
        F: Fn(&serde_json::Value) -> Option<T> + Send + 'static,
    {
        self.subscribe_with_unsub(channel, sub_msg, None::<()>, filter).await
    }

    pub async fn subscribe_with_unsub<T, S, U, F>(
        &self,
        channel: &str,
        sub_msg: S,
        unsub_msg: Option<U>,
        filter: F,
    ) -> Result<Subscription<T>>
    where
        T: Send + 'static,
        S: Serialize,
        U: Serialize,
        F: Fn(&serde_json::Value) -> Option<T> + Send + 'static,
    {
        let id = self.next_id();
        let payload = serde_json::to_vec(&sub_msg).unwrap_or_default();
        let unsub_payload = unsub_msg.and_then(|m| serde_json::to_vec(&m).ok());
        let (raw_tx, mut raw_rx) = mpsc::channel::<Vec<u8>>(1000);

        self.cmd_tx
            .send(Cmd::Subscribe {
                id,
                channel: channel.to_string(),
                payload,
                unsub_payload,
                tx: raw_tx,
            })
            .await
            .map_err(|_| WsError::Disconnected)?;

        let (typed_tx, typed_rx) = mpsc::channel::<T>(1000);
        let cmd_tx = self.cmd_tx.clone();
        let ch = channel.to_string();

        tokio::spawn(async move {
            while let Some(bytes) = raw_rx.recv().await {
                if let Ok(val) = serde_json::from_slice::<serde_json::Value>(&bytes) &&
                    let Some(data) = filter(&val) &&
                    typed_tx.send(data).await.is_err()
                {
                    break;
                }
            }
            let _ = cmd_tx.send(Cmd::Unsubscribe { id, channel: ch }).await;
        });

        Ok(Subscription { rx: typed_rx })
    }

    pub async fn send<S: Serialize>(&self, msg: &S) -> Result<()> {
        let payload = serde_json::to_vec(msg).map_err(|e| WsError::Other(e.into()))?;
        self.cmd_tx.send(Cmd::Send { payload }).await.map_err(|_| WsError::Disconnected)
    }

    async fn request_raw(&self, id: u64, payload: Vec<u8>) -> Result<Vec<u8>> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(Cmd::Request { id, payload, tx })
            .await
            .map_err(|_| WsError::Disconnected)?;
        rx.await.map_err(|_| WsError::Disconnected)
    }

    pub fn url(&self) -> &str {
        &self.url
    }
}

impl Transport for PubSubClient {
    async fn request<Req, Resp>(&self, req: &Req) -> transport::Result<Resp>
    where
        Req: Serialize + Sync,
        Resp: DeserializeOwned,
    {
        let id = self.next_id();
        let wrapped = serde_json::json!({ "id": id, "request": req });
        let payload =
            serde_json::to_vec(&wrapped).map_err(|e| transport::Error::Request(e.to_string()))?;

        let resp = self.request_raw(id, payload).await.map_err(|e| match e {
            WsError::Disconnected => transport::Error::Connection("disconnected".into()),
            e => transport::Error::Other(e.into()),
        })?;

        serde_json::from_slice(&resp).map_err(|e| transport::Error::Response(e.to_string()))
    }
}

impl Transport for Arc<PubSubClient> {
    async fn request<Req, Resp>(&self, req: &Req) -> transport::Result<Resp>
    where
        Req: Serialize + Sync,
        Resp: DeserializeOwned,
    {
        (**self).request(req).await
    }
}

pub struct PubSubClientBuilder {
    url: String,
    ping_interval: Duration,
    skip_initial: usize,
}

impl PubSubClientBuilder {
    pub fn ping_interval(mut self, d: Duration) -> Self {
        self.ping_interval = d;
        self
    }

    pub fn skip_initial(mut self, n: usize) -> Self {
        self.skip_initial = n;
        self
    }

    #[cfg(all(feature = "yawc", feature = "futures"))]
    pub async fn connect(self) -> Result<Arc<PubSubClient>> {
        use futures::StreamExt;
        use yawc::WebSocket;

        let url_parsed = self.url.parse().map_err(|e| WsError::Connection(format!("{e}")))?;
        let mut ws =
            WebSocket::connect(url_parsed).await.map_err(|e| WsError::Connection(e.to_string()))?;

        for _ in 0..self.skip_initial {
            if ws.next().await.is_none() {
                return Err(WsError::Connection("closed during init".into()));
            }
        }

        let (cmd_tx, cmd_rx) = mpsc::channel(100);
        let client = Arc::new(PubSubClient {
            cmd_tx,
            next_id: std::sync::atomic::AtomicU64::new(1),
            url: self.url,
        });

        tokio::spawn(run_connection(ws, self.ping_interval, cmd_rx));
        Ok(client)
    }
}

#[cfg(all(feature = "yawc", feature = "futures"))]
async fn run_connection(
    mut ws: yawc::TcpWebSocket,
    ping_interval: Duration,
    mut cmd_rx: mpsc::Receiver<Cmd>,
) {
    use futures::{SinkExt, StreamExt};
    use yawc::frame::{Frame, OpCode};

    let mut channels: HashMap<String, ChannelSubs> = HashMap::new();
    let mut pending: HashMap<u64, OneshotSender> = HashMap::new();
    let mut ping = tokio::time::interval(ping_interval);

    loop {
        tokio::select! {
            frame = ws.next() => {
                let Some(frame) = frame else { return };
                match frame.opcode() {
                    OpCode::Text | OpCode::Binary => {
                        if let Ok(val) = serde_json::from_slice::<serde_json::Value>(frame.payload()) {
                            if let Some(id) = val.get("id").and_then(|v| v.as_u64())
                                && let Some(tx) = pending.remove(&id) {
                                    let _ = tx.send(frame.payload().to_vec());
                                    continue;
                                }
                            if let Some(ch) = val.get("channel").and_then(|c| c.as_str()) {
                                if let Some(subs) = channels.get(ch) {
                                    subs.broadcast(frame.payload()).await;
                                }
                            } else {
                                for subs in channels.values() {
                                    subs.broadcast(frame.payload()).await;
                                }
                            }
                        }
                    }
                    OpCode::Close => return,
                    OpCode::Ping => { let _ = ws.send(Frame::pong(frame.payload().to_vec())).await; }
                    _ => {}
                }
            }
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(Cmd::Subscribe { id, channel, payload, unsub_payload, tx }) => {
                        let is_new = !channels.contains_key(&channel);
                        channels.entry(channel).or_insert_with(|| ChannelSubs::new(unsub_payload)).add(id, tx);
                        if is_new { let _ = ws.send(Frame::text(payload)).await; }
                    }
                    Some(Cmd::Unsubscribe { id, channel }) => {
                        if let Some(subs) = channels.get_mut(&channel)
                            && subs.remove(id) {
                                // Last subscriber removed, send unsubscribe message if available
                                if let Some(unsub) = channels.remove(&channel).and_then(|s| s.unsub_payload) {
                                    let _ = ws.send(Frame::text(unsub)).await;
                                }
                            }
                    }
                    Some(Cmd::Send { payload }) => { let _ = ws.send(Frame::text(payload)).await; }
                    Some(Cmd::Request { id, payload, tx }) => {
                        pending.insert(id, tx);
                        let _ = ws.send(Frame::text(payload)).await;
                    }
                    None => return,
                }
            }
            _ = ping.tick() => {
                if ws.send(Frame::ping(Vec::new())).await.is_err() { return; }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_builder() {
        let b = PubSubClient::builder("wss://example.com/ws")
            .skip_initial(1)
            .ping_interval(Duration::from_secs(30));
        assert_eq!(b.url, "wss://example.com/ws");
        assert_eq!(b.skip_initial, 1);
    }
}

#[cfg(all(test, feature = "yawc", feature = "futures"))]
mod integration_tests {
    use super::*;

    #[tokio::test]
    #[ignore]
    async fn test_hyperliquid_subscribe() {
        let client = PubSubClient::connect("wss://api.hyperliquid.xyz/ws").await.unwrap();
        let sub_msg = serde_json::json!({ "method": "subscribe", "subscription": { "type": "allDexsAssetCtxs" } });
        let mut sub = client
            .subscribe("allDexsAssetCtxs", sub_msg, |v| v.get("data").cloned())
            .await
            .unwrap();
        let msg = tokio::time::timeout(Duration::from_secs(10), sub.recv()).await;
        assert!(msg.is_ok() && msg.unwrap().is_some());
    }

    #[tokio::test]
    #[ignore]
    async fn test_lighter_subscribe() {
        let client = PubSubClient::builder("wss://mainnet.zklighter.elliot.ai/stream")
            .skip_initial(1)
            .connect()
            .await
            .unwrap();
        let sub_msg = serde_json::json!({ "type": "subscribe", "channel": "market_stats/all" });
        let mut sub = client
            .subscribe("market_stats:all", sub_msg, |v| v.get("market_stats").cloned())
            .await
            .unwrap();
        let msg = tokio::time::timeout(Duration::from_secs(10), sub.recv()).await;
        assert!(msg.is_ok() && msg.unwrap().is_some());
    }
}
