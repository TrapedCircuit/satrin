pub mod subscribe;

use std::{collections::HashMap, sync::Arc};

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use backon::{ExponentialBuilder, Retryable};

use crate::provider::{
    pubsub::{self, PubSubClient, Subscription},
    transport::{self, Transport},
};

const DEFAULT_BASE_URL: &str = "https://mainnet.zklighter.elliot.ai";
const DEFAULT_WS_URL: &str = "wss://mainnet.zklighter.elliot.ai/stream";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderBookDetail {
    pub symbol: String,
    pub market_id: u64,
    pub status: String,
    pub size_decimals: u32,
    pub min_initial_margin_fraction: u32,
    pub last_trade_price: f64,
    pub daily_trades_count: u64,
    pub daily_quote_token_volume: f64,
    pub daily_price_change: f64,
    pub open_interest: f64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct FundingRate {
    pub market_id: u64,
    pub exchange: String,
    pub symbol: String,
    pub rate: f64,
}

#[derive(Debug, thiserror::Error)]
pub enum LighterError {
    #[error("HTTP: {0}")]
    Http(#[from] reqwest::Error),
    #[error("API: {0}")]
    Api(String),
}

pub type Result<T> = std::result::Result<T, LighterError>;

#[derive(Debug, Deserialize)]
struct ApiResp<T> {
    code: u32,
    message: Option<String>,
    #[serde(flatten)]
    data: T,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct OrderBookResp {
    #[allow(dead_code)]
    pub code: u32,
    /// Perps order book details
    #[serde(default)]
    pub order_book_details: Vec<OrderBookDetail>,
    /// Spot order book details
    #[serde(default)]
    pub spot_order_book_details: Vec<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct FundingData {
    funding_rates: Vec<FundingRate>,
}

/// Lighter HTTP client.
pub struct HttpClient {
    client: reqwest::Client,
    base_url: String,
}

impl HttpClient {
    pub fn new() -> Self {
        Self { client: reqwest::Client::new(), base_url: DEFAULT_BASE_URL.to_string() }
    }

    pub fn with_base_url(base_url: impl Into<String>) -> Self {
        Self { client: reqwest::Client::new(), base_url: base_url.into() }
    }

    async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<ApiResp<T>> {
        let url = format!("{}{}", self.base_url, path);
        let resp = self.client.get(&url).header("accept", "application/json").send().await?;
        if !resp.status().is_success() {
            return Err(LighterError::Api(format!("HTTP {}", resp.status())));
        }
        let data: ApiResp<T> = resp.json().await?;
        if data.code != 200 {
            return Err(LighterError::Api(format!(
                "Code {}: {}",
                data.code,
                data.message.unwrap_or_default()
            )));
        }
        Ok(data)
    }

    pub async fn get_order_book_details(&self) -> Result<OrderBookResp> {
        let url = format!("{}/api/v1/orderBookDetails", self.base_url);
        let resp = self.client.get(&url).header("accept", "application/json").send().await?;
        if !resp.status().is_success() {
            return Err(LighterError::Api(format!("HTTP {}", resp.status())));
        }
        let data: OrderBookResp = resp.json().await?;
        if data.code != 200 {
            return Err(LighterError::Api(format!("Code {}", data.code)));
        }
        Ok(data)
    }

    pub async fn get_order_book_detail_by_market_id(
        &self,
        market_id: &str,
    ) -> Result<OrderBookDetail> {
        let url = format!("{}/api/v1/orderBookDetails?market_id={}", self.base_url, market_id);
        let resp = self.client.get(&url).header("accept", "application/json").send().await?;
        if !resp.status().is_success() {
            return Err(LighterError::Api(format!("HTTP {}", resp.status())));
        }
        let data: OrderBookResp = resp.json().await?;
        if data.code != 200 {
            return Err(LighterError::Api(format!("Code {}", data.code)));
        }
        data.order_book_details
            .into_iter()
            .next()
            .ok_or_else(|| LighterError::Api(format!("Market {market_id} not found")))
    }

    pub async fn get_funding_rates(&self) -> Result<HashMap<String, FundingRate>> {
        Ok(self
            .get::<FundingData>("/api/v1/funding-rates")
            .await?
            .data
            .funding_rates
            .into_iter()
            .filter(|r| r.exchange == "lighter")
            .map(|r| (r.symbol.clone(), r))
            .collect())
    }
}

impl Default for HttpClient {
    fn default() -> Self {
        Self::new()
    }
}

impl Transport for HttpClient {
    async fn request<Req, Resp>(&self, req: &Req) -> transport::Result<Resp>
    where
        Req: Serialize + Sync,
        Resp: DeserializeOwned,
    {
        let resp = self
            .client
            .post(&self.base_url)
            .json(req)
            .send()
            .await
            .map_err(|e| transport::Error::Request(e.to_string()))?;
        if !resp.status().is_success() {
            return Err(transport::Error::Response(format!("HTTP {}", resp.status())));
        }
        resp.json().await.map_err(|e| transport::Error::Response(e.to_string()))
    }
}

/// Lighter WebSocket client.
pub struct WsClient {
    pubsub: Arc<PubSubClient>,
}

impl WsClient {
    pub async fn connect() -> crate::provider::pubsub::Result<Self> {
        Self::connect_with_url(DEFAULT_WS_URL).await
    }

    pub async fn connect_with_url(url: impl Into<String>) -> crate::provider::pubsub::Result<Self> {
        let url: String = url.into();
        let pubsub =
            (|| async { PubSubClient::builder(url.clone()).skip_initial(1).connect().await })
                .retry(ExponentialBuilder::default().with_max_times(10))
                .notify(|err, dur| {
                    tracing::warn!(
                        "Lighter WsClient connect failed: {}, retrying in {:?}",
                        err,
                        dur
                    );
                })
                .await?;
        Ok(Self { pubsub })
    }

    pub fn pubsub(&self) -> &Arc<PubSubClient> {
        &self.pubsub
    }

    pub async fn subscribe_market_stats(
        &self,
    ) -> pubsub::Result<Subscription<HashMap<String, subscribe::MarketStats>>> {
        self.pubsub
            .subscribe(
                "market_stats:all",
                serde_json::json!({ "type": "subscribe", "channel": "market_stats/all" }),
                |val| val.get("market_stats").and_then(|v| serde_json::from_value(v.clone()).ok()),
            )
            .await
    }
}

impl Transport for WsClient {
    async fn request<Req, Resp>(&self, req: &Req) -> transport::Result<Resp>
    where
        Req: Serialize + Sync,
        Resp: DeserializeOwned,
    {
        self.pubsub.request(req).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_get_market_stats() {
        let stats = HttpClient::new();
        let stats = stats.get_order_book_details().await.unwrap();

        let mut file = std::fs::File::create("order_book_details.json").unwrap();
        serde_json::to_writer_pretty(&mut file, &stats).unwrap();
        println!("got {} markets", stats.order_book_details.len());
        assert!(!stats.order_book_details.is_empty());
    }
}
