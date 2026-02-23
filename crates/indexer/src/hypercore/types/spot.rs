use bigdecimal::BigDecimal;
use satrin_core::{
    schema::network::hyperliquid::{HyperCore, Hyperliquid},
    types::{pool::Pool, token::Token},
};

#[derive(Debug)]
pub struct SpotToken {
    pub token_id: String,
    pub symbol: String,
    pub name: String,
    pub decimals: u8,
    pub circulating_supply: BigDecimal,
    pub total_supply: BigDecimal,
    pub created_at: Option<i64>,
    pub creator: Option<String>,
    pub image_url: Option<String>,
    pub additional_info: serde_json::Value,
}

impl Token for SpotToken {
    type Network = HyperCore;

    type TokenID = String;

    fn network(&self) -> Self::Network {
        HyperCore
    }

    fn token_id(&self) -> Self::TokenID {
        self.token_id.clone()
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn symbol(&self) -> &str {
        &self.symbol
    }

    fn decimals(&self) -> u8 {
        self.decimals
    }

    fn circulating_supply(&self) -> bigdecimal::BigDecimal {
        self.circulating_supply.clone()
    }

    fn total_supply(&self) -> bigdecimal::BigDecimal {
        self.total_supply.clone()
    }

    fn created_at(&self) -> Option<i64> {
        self.created_at
    }

    fn creator(&self) -> Option<&str> {
        self.creator.as_deref()
    }

    fn image_url(&self) -> Option<&str> {
        self.image_url.as_deref()
    }

    fn additional_info(&self) -> &serde_json::Value {
        &self.additional_info
    }
}

pub struct SpotPool {
    pub pool_id: String,
    pub base_token_id: String,
    pub base_token_symbol: String,
    pub quote_token_id: String,
    pub quote_token_symbol: String,
    pub created_at: Option<i64>,
    pub creator: Option<String>,
    pub additional_info: serde_json::Value,
}

impl Pool for SpotPool {
    type Network = HyperCore;

    type Exchange = Hyperliquid;

    type PoolID = String;

    type TokenID = String;

    fn exchange(&self) -> Self::Exchange {
        Hyperliquid
    }

    fn network(&self) -> Self::Network {
        HyperCore
    }

    fn pool_id(&self) -> Self::PoolID {
        self.pool_id.clone()
    }

    fn base_id(&self) -> Self::TokenID {
        self.base_token_id.clone()
    }

    fn base_symbol(&self) -> String {
        self.base_token_symbol.clone()
    }

    fn quote_id(&self) -> Self::TokenID {
        self.quote_token_id.clone()
    }

    fn quote_symbol(&self) -> String {
        self.quote_token_symbol.clone()
    }

    fn created_at(&self) -> Option<i64> {
        self.created_at
    }

    fn creator(&self) -> Option<&str> {
        self.creator.as_deref()
    }

    fn additional_info(&self) -> &serde_json::Value {
        &self.additional_info
    }
}
