use serde::{Deserialize, Serialize};

// CoinGecko types
#[derive(Debug, Clone, Deserialize)]
pub struct CoinGeckoCoin {
    pub id: String,
    pub name: String,
    pub symbol: String,
    pub large: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct CoinGeckoSearchResult {
    pub coins: Vec<CoinGeckoCoin>,
}

// CoinMarketCap types
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CMCToken {
    pub id: u64,
    pub name: String,
    pub symbol: String,
}

#[derive(Debug, Deserialize)]
pub struct CMCSearchResult {
    pub data: Vec<CMCToken>,
}
