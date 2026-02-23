pub mod explorer;
pub mod info;
pub mod subscribe;
pub mod types;

use std::sync::Arc;

use backon::{ExponentialBuilder, Retryable};

use crate::provider::{
    pubsub::{self, PubSubClient, Subscription},
    transport::{self, Result, Transport},
};

use types::{HLRequest, HLSubscription};

/// Hyperliquid HTTP client.
pub struct HttpClient {
    base_url: String,
    explorer_url: String,
    client: reqwest::Client,
}

impl HttpClient {
    pub fn new(base_url: impl Into<String>, explorer_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into(),
            explorer_url: explorer_url.into(),
            client: reqwest::Client::new(),
        }
    }

    pub fn mainnet() -> Self {
        Self::new(types::MAINNET_API_URL, types::MAINNET_RPC_URL)
    }

    pub fn testnet() -> Self {
        Self::new(types::TESTNET_API_URL, types::TESTNET_RPC_URL)
    }

    /// Send a typed request implementing HLRequest trait
    pub async fn info<R: HLRequest>(&self, req: R) -> transport::Result<R::Response> {
        let url = format!("{}/info", self.base_url);

        let resp = self
            .client
            .post(&url)
            .json(&req.to_request())
            .send()
            .await
            .map_err(|e| transport::Error::Request(e.to_string()))?;
        if !resp.status().is_success() {
            return Err(transport::Error::Response(format!("HTTP {}", resp.status())));
        }
        resp.json().await.map_err(|e| transport::Error::Response(e.to_string()))
    }

    pub async fn explorer<R: HLRequest>(&self, req: R) -> transport::Result<R::Response> {
        let url = format!("{}/explorer", self.explorer_url);
        let resp = self
            .client
            .post(&url)
            .json(&req.to_request())
            .send()
            .await
            .map_err(|e| transport::Error::Request(e.to_string()))?;
        if !resp.status().is_success() {
            return Err(transport::Error::Response(format!("HTTP {}", resp.status())));
        }
        resp.json().await.map_err(|e| transport::Error::Response(e.to_string()))
    }

    pub async fn exchange<R: HLRequest>(&self, req: R) -> transport::Result<R::Response> {
        let url = format!("{}/exchange", self.base_url);
        let resp = self
            .client
            .post(&url)
            .json(&req.to_request())
            .send()
            .await
            .map_err(|e| transport::Error::Request(e.to_string()))?;
        if !resp.status().is_success() {
            return Err(transport::Error::Response(format!("HTTP {}", resp.status())));
        }
        resp.json().await.map_err(|e| transport::Error::Response(e.to_string()))
    }
}

/// Hyperliquid WebSocket client.
pub struct WsClient {
    ws_url: String,
    explorer_url: String,
    pubsub: Option<Arc<PubSubClient>>,
    explorer_pubsub: Option<Arc<PubSubClient>>,
}

impl WsClient {
    pub fn new(url: impl Into<String>, explorer_url: impl Into<String>) -> Self {
        Self {
            ws_url: url.into(),
            explorer_url: explorer_url.into(),
            pubsub: None,
            explorer_pubsub: None,
        }
    }

    pub fn mainnet() -> Self {
        Self::new(types::MAINNET_API_WS_URL, types::MAINNET_RPC_WS_URL)
    }
    pub fn testnet() -> Self {
        Self::new(types::TESTNET_API_WS_URL, types::TESTNET_RPC_WS_URL)
    }

    pub fn pubsub(&self) -> Option<&Arc<PubSubClient>> {
        self.pubsub.as_ref()
    }

    pub fn explorer_pubsub(&self) -> Option<&Arc<PubSubClient>> {
        self.explorer_pubsub.as_ref()
    }

    pub async fn connect(&mut self) -> Result<()> {
        let url = self.ws_url.clone();
        let pubsub = (|| async { PubSubClient::builder(url.clone()).connect().await })
            .retry(ExponentialBuilder::default().with_max_times(10))
            .notify(|err, dur| {
                tracing::warn!("WsClient connect failed: {}, retrying in {:?}", err, dur);
            })
            .await?;
        self.pubsub = Some(pubsub);
        Ok(())
    }

    pub async fn connect_explorer(&mut self) -> Result<()> {
        let url = self.explorer_url.clone();
        let pubsub = (|| async { PubSubClient::builder(url.clone()).connect().await })
            .retry(ExponentialBuilder::default().with_max_times(10))
            .notify(|err, dur| {
                tracing::warn!("WsClient connect_explorer failed: {}, retrying in {:?}", err, dur);
            })
            .await?;
        self.explorer_pubsub = Some(pubsub);
        Ok(())
    }

    /// Send a typed request implementing HLRequest trait
    pub async fn info<R: HLRequest>(&self, req: R) -> Result<R::Response> {
        self.pubsub()
            .ok_or(pubsub::WsError::Connection("pubsub not connected".into()))?
            .request(&req.to_request())
            .await
    }

    pub async fn explorer<R: HLRequest>(&self, req: R) -> Result<R::Response> {
        self.explorer_pubsub()
            .ok_or(pubsub::WsError::Connection("explorer pubsub not connected".into()))?
            .request(&req.to_request())
            .await
    }

    /// Subscribe to a typed subscription implementing HLSubscription trait
    pub async fn subscribe<S: HLSubscription>(
        &self,
        sub: S,
    ) -> pubsub::Result<Subscription<S::Message>> {
        let channel = S::channel();
        let unsub_msg = sub.to_unsubscription();
        self.pubsub()
            .ok_or(pubsub::WsError::Connection("pubsub not connected".into()))?
            .subscribe_with_unsub(channel, sub.to_subscription(), Some(unsub_msg), move |val| {
                if val.get("channel")?.as_str()? == channel {
                    serde_json::from_value(val.get("data")?.clone()).ok()
                } else {
                    None
                }
            })
            .await
    }

    /// Unsubscribe by sending unsubscribe message directly
    pub async fn unsubscribe<S: HLSubscription>(&self, sub: S) -> pubsub::Result<()> {
        self.pubsub()
            .ok_or(pubsub::WsError::Connection("pubsub not connected".into()))?
            .send(&sub.to_unsubscription())
            .await
    }

    pub async fn subscribe_explorer<S: HLSubscription>(
        &self,
        sub: S,
    ) -> pubsub::Result<Subscription<S::Message>> {
        let channel = S::channel();
        let unsub_msg = sub.to_unsubscription();
        self.explorer_pubsub()
            .ok_or(pubsub::WsError::Connection("explorer pubsub not connected".into()))?
            .subscribe_with_unsub(channel, sub.to_subscription(), Some(unsub_msg), move |val| {
                // Filter out subscriptionResponse messages
                if val.get("channel").and_then(|c| c.as_str()) == Some("subscriptionResponse") {
                    return None;
                }
                serde_json::from_value(val.clone()).ok()
            })
            .await
    }

    /// Unsubscribe from explorer by sending unsubscribe message directly
    pub async fn unsubscribe_explorer<S: HLSubscription>(&self, sub: S) -> pubsub::Result<()> {
        self.explorer_pubsub()
            .ok_or(pubsub::WsError::Connection("explorer pubsub not connected".into()))?
            .send(&sub.to_unsubscription())
            .await
    }
}
