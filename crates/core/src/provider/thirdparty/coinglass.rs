use serde::{Deserialize, de::DeserializeOwned};

const BASE_URL: &str = "https://open-api-v4.coinglass.com/api";

#[derive(Debug, Clone)]
pub struct CoinglassClient {
    client: reqwest::Client,
}

#[derive(Debug, Clone, Deserialize)]
struct ApiResponse<T> {
    code: String,
    #[serde(default)]
    msg: Option<String>,
    data: Option<T>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct HyperliquidPosition {
    pub user: String,
    pub symbol: String,
    pub position_size: f64,
    pub entry_price: f64,
    pub mark_price: f64,
    #[serde(default)]
    pub liq_price: Option<f64>,
    #[serde(default)]
    pub leverage: Option<i16>,
    pub position_value_usd: f64,
    pub unrealized_pnl: f64,
    pub funding_fee: f64,
    #[serde(default)]
    pub margin_mode: String, // "cross" or "isolated"
    pub update_time: i64,
}

impl HyperliquidPosition {
    /// Format user address to EIP55 checksum format using alloy
    #[cfg(feature = "coinglass")]
    pub fn format_eip55(&mut self) {
        use alloy::primitives::Address;
        use std::str::FromStr;

        if let Ok(addr) = Address::from_str(&self.user) {
            self.user = addr.to_checksum(None);
        }
    }
}

impl CoinglassClient {
    pub fn new(api_key: &str) -> Self {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("CG-API-KEY", api_key.parse().unwrap());
        let client = reqwest::Client::builder().default_headers(headers).build().unwrap();
        Self { client }
    }

    async fn get<T: DeserializeOwned>(&self, url: &str) -> anyhow::Result<Option<T>> {
        let resp = self.client.get(url).send().await?;

        if !resp.status().is_success() {
            anyhow::bail!("HTTP error: {} | {}", resp.status(), resp.text().await?);
        }

        let text = resp.text().await?;
        let api_resp: ApiResponse<T> = serde_json::from_str(&text)?;

        if api_resp.code != "0" {
            anyhow::bail!(
                "API error: code={} | {}",
                api_resp.code,
                api_resp.msg.unwrap_or_default()
            );
        }

        Ok(api_resp.data)
    }

    pub async fn get_hyperliquid_whales(&self) -> anyhow::Result<Vec<HyperliquidPosition>> {
        let url = format!("{BASE_URL}/hyperliquid/whale-position");
        Ok(self.get(&url).await?.unwrap_or_default())
    }

    pub async fn get_hyperliquid_positions(
        &self,
        perp_id: &str,
        page: usize,
    ) -> anyhow::Result<(Vec<HyperliquidPosition>, usize)> {
        #[derive(Debug, Deserialize)]
        struct PagedResponse {
            total_pages: usize,
            list: Vec<HyperliquidPosition>,
        }

        let url = format!("{BASE_URL}/hyperliquid/position?symbol={perp_id}&current_page={page}");
        let data = self.get::<PagedResponse>(&url).await?;

        match data {
            Some(mut resp) => {
                #[cfg(feature = "coinglass")]
                resp.list.iter_mut().for_each(|p| p.format_eip55());
                Ok((resp.list, resp.total_pages))
            }
            None => Ok((Vec::new(), 0)),
        }
    }

    pub async fn get_hyperliquid_positions_all(
        &self,
        perp_id: &str,
    ) -> anyhow::Result<Vec<HyperliquidPosition>> {
        let mut all = Vec::new();
        let mut page = 1;

        loop {
            let (positions, total_pages) = self.get_hyperliquid_positions(perp_id, page).await?;
            all.extend(positions);

            if page >= total_pages {
                break;
            }
            page += 1;
        }

        Ok(all)
    }
}
