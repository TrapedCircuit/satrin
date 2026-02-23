use anyhow::Result;
use backon::{ExponentialBuilder, Retryable};
use coingecko::CoinGeckoClient;

use super::{types::CoinGeckoCoin, utils};

const SEARCH_URL: &str = "https://api.coingecko.com/api/v3/search";

/// CoinGecko API provider
pub struct CoinGeckoProvider {
    http_client: reqwest::Client,
    api_client: CoinGeckoClient,
    api_key: String,
}

impl CoinGeckoProvider {
    pub fn new(api_key: impl Into<String>) -> Self {
        let api_key = api_key.into();
        Self {
            http_client: reqwest::Client::new(),
            api_client: CoinGeckoClient::new_with_demo_api_key(&api_key),
            api_key,
        }
    }

    /// Search for a token by symbol
    pub async fn search_token(&self, symbol: &str) -> Result<Option<CoinGeckoCoin>> {
        let coins = (|| async {
            let resp = self
                .http_client
                .get(SEARCH_URL)
                .query(&[("x_cg_demo_api_key", &self.api_key), ("query", &symbol.to_string())])
                .send()
                .await?;

            if resp.status().is_success() {
                Ok(resp.json::<super::types::CoinGeckoSearchResult>().await?.coins)
            } else {
                Err(anyhow::anyhow!("CoinGecko error: {} | {}", resp.status(), resp.text().await?))
            }
        })
        .retry(ExponentialBuilder::default())
        .await?;

        Ok(coins.iter().find(|c| c.symbol.eq_ignore_ascii_case(symbol)).or(coins.first()).cloned())
    }

    /// Get token info by id
    pub async fn get_token_info(&self, id: &str) -> Result<TokenInfo> {
        let res =
            (|| async { self.api_client.coin(id, false, false, true, false, false, false).await })
                .retry(ExponentialBuilder::default())
                .await?;

        let (is_native_token, network, address) = match res.platforms.iter().next() {
            Some((k, v)) if !k.is_empty() && !v.is_empty() => {
                (false, Some(k.clone()), Some(v.clone()))
            }
            _ => (true, None, None),
        };

        let (total_supply, circulating_supply) = res
            .market_data
            .map(|m| {
                (
                    utils::value_float_to_decimal(&m.total_supply),
                    utils::value_float_to_decimal(&m.circulating_supply),
                )
            })
            .unwrap_or((None, None));

        Ok(TokenInfo {
            id: res.id,
            is_native_token,
            network,
            address,
            name: res.name,
            symbol: res.symbol,
            total_supply: total_supply.unwrap_or_default(),
            circulating_supply: circulating_supply.unwrap_or_default(),
            update_timestamp_millis: serde_json::from_value::<chrono::DateTime<chrono::Utc>>(
                res.last_updated,
            )
            .map(|dt| dt.timestamp_millis())
            .unwrap_or_default(),
            website_url: res.links.homepage.first().cloned(),
            x_url: utils::value_to_x_url(&res.links.twitter_screen_name),
            telegram_url: utils::value_to_tg_url(&res.links.telegram_channel_identifier),
        })
    }

    /// Search and get token info in one call
    pub async fn search_and_get_info(&self, symbol: &str) -> Result<Option<TokenInfo>> {
        match self.search_token(symbol).await? {
            Some(coin) => Ok(Some(self.get_token_info(&coin.id).await?)),
            None => Ok(None),
        }
    }
}

/// Token info from CoinGecko
#[derive(Debug, Clone)]
pub struct TokenInfo {
    pub id: String,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore]
    async fn test_search_and_get_info() {
        dotenv::dotenv().ok();
        let api_key = std::env::var("COINGECKO_API_KEY").expect("COINGECKO_API_KEY not set");
        let provider = CoinGeckoProvider::new(api_key);

        let info = provider.search_and_get_info("BTC").await.unwrap();
        println!("{info:?}");
    }
}
