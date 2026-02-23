use anyhow::Result;
use backon::{ExponentialBuilder, Retryable};
use cmc::async_api::CmcBuilder;
use rand::seq::SliceRandom;

use super::{
    types::{CMCSearchResult, CMCToken},
    utils,
};

const SEARCH_URL: &str = "https://pro-api.coinmarketcap.com/v1/cryptocurrency/map";

/// CoinMarketCap API provider
pub struct CoinMarketCapProvider {
    http_client: reqwest::Client,
    api_keys: Vec<String>,
}

impl CoinMarketCapProvider {
    pub fn new(api_keys: Vec<String>) -> Self {
        Self { http_client: reqwest::Client::new(), api_keys }
    }

    pub fn from_comma_separated(keys: &str) -> Self {
        Self::new(keys.split(',').map(|s| s.trim().to_string()).collect())
    }

    fn select_key(&self) -> &str {
        self.api_keys.choose(&mut rand::thread_rng()).expect("no API key")
    }

    /// Search for a token by symbol
    pub async fn search_token(&self, symbol: &str) -> Result<Option<CMCToken>> {
        let tokens = (|| async {
            self.http_client
                .get(SEARCH_URL)
                .header("X-CMC_PRO_API_KEY", self.select_key())
                .query(&[("symbol", symbol)])
                .send()
                .await?
                .json::<CMCSearchResult>()
                .await
                .map(|r| r.data)
        })
        .retry(ExponentialBuilder::default())
        .await?;

        let best = tokens
            .iter()
            .find(|c| c.symbol.eq_ignore_ascii_case(symbol))
            .or(tokens.first())
            .cloned();
        Ok(best)
    }

    /// Search for tokens by symbol (returns all matches)
    pub async fn search_tokens(&self, symbol: &str) -> Result<Vec<CMCToken>> {
        let tokens = (|| async {
            self.http_client
                .get(SEARCH_URL)
                .header("X-CMC_PRO_API_KEY", self.select_key())
                .query(&[("symbol", symbol)])
                .send()
                .await?
                .json::<CMCSearchResult>()
                .await
                .map(|r| r.data)
        })
        .retry(ExponentialBuilder::default())
        .await?;

        Ok(tokens)
    }

    /// Get token metadata by id
    pub async fn get_token_info(&self, id: u64) -> Result<TokenInfo> {
        let client = CmcBuilder::new(self.select_key()).pass(cmc::Pass::Id).build();
        let id_str = id.to_string();

        let metadata = (|| async { client.metadata(id_str.clone()).await })
            .retry(ExponentialBuilder::default())
            .await?;

        let quotes = (|| async {
            let mut resp = client.quotes_latest_by_id(id_str.clone()).await?;
            anyhow::ensure!(
                resp.status.error_code == 0,
                "CMC error: {}",
                resp.status.error_message
            );
            resp.data.remove(&id_str).ok_or_else(|| anyhow::anyhow!("Token not found"))
        })
        .retry(ExponentialBuilder::default())
        .await?;

        let (is_native_token, network, address) = match metadata.platform {
            Some(p) => (false, Some(p.name), Some(p.token_address)),
            None => (true, None, None),
        };

        let total_supply = utils::value_float_to_decimal(&quotes.total_supply).unwrap_or_default();
        let circulating_supply =
            utils::value_float_to_decimal(&quotes.circulating_supply).unwrap_or_default();

        let urls = metadata.urls;
        Ok(TokenInfo {
            id,
            is_native_token,
            network,
            address,
            name: metadata.name,
            symbol: metadata.symbol,
            total_supply,
            circulating_supply,
            update_timestamp_millis: utils::str_to_timestamp_millis(&quotes.last_updated)
                .unwrap_or_default(),
            website_url: urls.website.first().and_then(|v| v.as_str()).map(String::from),
            x_url: urls.twitter.first().and_then(|v| v.as_str()).map(String::from),
            telegram_url: urls
                .chat
                .iter()
                .flat_map(|v| v.as_str())
                .find(|s| s.starts_with("https://t.me/"))
                .map(String::from),
        })
    }

    /// Get latest quotes by id
    pub async fn quotes_latest_by_id(
        &self,
        id: &str,
    ) -> Result<cmc::api::cryptocurrency::quotes_latest_v2::CryptoCurrency> {
        let client = CmcBuilder::new(self.select_key()).pass(cmc::Pass::Id).build();
        let mut resp = client.quotes_latest_by_id(id).await?;
        resp.data.remove(id).ok_or_else(|| anyhow::anyhow!("Token {id} quote not found"))
    }

    /// Search and get token info in one call
    pub async fn search_and_get_info(&self, symbol: &str) -> Result<Option<TokenInfo>> {
        match self.search_token(symbol).await? {
            Some(token) => Ok(Some(self.get_token_info(token.id).await?)),
            None => Ok(None),
        }
    }
}

/// Token info from CoinMarketCap
#[derive(Debug, Clone, Default)]
pub struct TokenInfo {
    pub id: u64,
    pub is_native_token: bool,
    pub network: Option<String>,
    pub address: Option<String>,
    pub name: String,
    pub symbol: String,
    pub total_supply: bigdecimal::BigDecimal,
    pub circulating_supply: bigdecimal::BigDecimal,
    pub update_timestamp_millis: i64,
    pub website_url: Option<String>,
    pub x_url: Option<String>,
    pub telegram_url: Option<String>,
}

impl TokenInfo {
    pub fn additioinal_info(&self) -> serde_json::Value {
        let mut info = serde_json::Map::new();
        if let Some(website_url) = self.website_url.clone() {
            info.insert("website_url".to_string(), serde_json::Value::String(website_url));
        }
        if let Some(x_url) = self.x_url.clone() {
            info.insert("x_url".to_string(), serde_json::Value::String(x_url));
        }
        if let Some(telegram_url) = self.telegram_url.clone() {
            info.insert("telegram_url".to_string(), serde_json::Value::String(telegram_url));
        }
        serde_json::Value::Object(info)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_search_and_get_info() {
        dotenv::dotenv().ok();
        let api_keys = std::env::var("CMC_API_KEY").expect("CMC_API_KEY not set");
        let provider = CoinMarketCapProvider::from_comma_separated(&api_keys);

        let info = provider.search_and_get_info("BONK").await.unwrap();
        println!("{info:?}");
    }
}
