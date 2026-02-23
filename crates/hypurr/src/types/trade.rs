use bigdecimal::BigDecimal;
use satrin_core::{
    schema::network::hyperliquid::{HyperCore, Hyperliquid},
    types::{
        perp::{MarginMode, PerpTrade},
        trade::{Side, Trade},
    },
};
use serde::{Deserialize, Serialize};

/// Hyperliquid Spot Token Trade
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HlSpotTrade {
    pub token_address: String,
    pub tid: i64,
    pub tx_hash: String,
    pub is_buy: bool,
    pub maker: String,
    pub taker: String,
    pub px: f64,
    pub sz: f64,
    pub volume: f64,
    pub block_number: u64,
    pub timestamp_millis: i64,
    pub pool_address: String,
    pub quote_token_address: String,
    pub quote_token_px: f64,
    pub fee: BigDecimal,
    pub fee_token: String,
}

impl Trade for HlSpotTrade {
    type Network = HyperCore;
    type Exchange = Hyperliquid;
    type PoolID = String;
    type TokenID = String;

    fn network(&self) -> Self::Network {
        HyperCore
    }

    fn exchange(&self) -> Self::Exchange {
        Hyperliquid
    }

    fn pool_id(&self) -> Self::PoolID {
        self.pool_address.clone()
    }

    fn tid(&self) -> &str {
        // Use tid as string
        Box::leak(self.tid.to_string().into_boxed_str())
    }

    fn tx_hash(&self) -> &str {
        &self.tx_hash
    }

    fn timestamp_millis(&self) -> i64 {
        self.timestamp_millis
    }

    fn block_number(&self) -> u64 {
        self.block_number
    }

    fn base(&self) -> Self::TokenID {
        self.token_address.clone()
    }

    fn quote(&self) -> Self::TokenID {
        self.quote_token_address.clone()
    }

    fn trader(&self) -> &str {
        &self.taker
    }

    fn maker(&self) -> Option<&str> {
        Some(&self.maker)
    }

    fn taker(&self) -> Option<&str> {
        Some(&self.taker)
    }

    fn px(&self) -> BigDecimal {
        BigDecimal::try_from(self.px).unwrap_or_default()
    }

    fn quote_px(&self) -> BigDecimal {
        BigDecimal::try_from(self.quote_token_px).unwrap_or_default()
    }

    fn sz(&self) -> BigDecimal {
        BigDecimal::try_from(self.sz).unwrap_or_default()
    }

    fn volume(&self) -> BigDecimal {
        BigDecimal::try_from(self.volume).unwrap_or_default()
    }

    fn side(&self) -> Side {
        if self.is_buy { Side::Bid } else { Side::Ask }
    }

    fn fee(&self) -> BigDecimal {
        self.fee.clone()
    }

    fn fee_token(&self) -> Self::TokenID {
        self.fee_token.clone()
    }
}

/// Hyperliquid Perpetual Trade
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HlPerpTrade {
    pub perp_id: String,
    pub tid: i64,
    pub tx_hash: String,
    pub is_buy: bool,
    pub px: f64,
    pub sz: f64,
    pub vol: f64,
    pub block_number: u64,
    pub timestamp_millis: i64,
    pub buyer: String,
    pub seller: String,
    pub fee: BigDecimal,
    pub fee_token: String,
}

impl Trade for HlPerpTrade {
    type Network = HyperCore;
    type Exchange = Hyperliquid;
    type PoolID = String;
    type TokenID = String;

    fn network(&self) -> Self::Network {
        HyperCore
    }

    fn exchange(&self) -> Self::Exchange {
        Hyperliquid
    }

    fn pool_id(&self) -> Self::PoolID {
        self.perp_id.clone()
    }

    fn tid(&self) -> &str {
        Box::leak(self.tid.to_string().into_boxed_str())
    }

    fn tx_hash(&self) -> &str {
        &self.tx_hash
    }

    fn timestamp_millis(&self) -> i64 {
        self.timestamp_millis
    }

    fn block_number(&self) -> u64 {
        self.block_number
    }

    fn base(&self) -> Self::TokenID {
        match self.perp_id.split_once(':') {
            Some((_, base)) => base.to_string(),
            None => self.perp_id.clone(),
        }
    }

    fn quote_px(&self) -> BigDecimal {
        BigDecimal::from(1)
    }

    fn quote(&self) -> Self::TokenID {
        self.fee_token.clone()
    }

    fn trader(&self) -> &str {
        if self.is_buy { &self.buyer } else { &self.seller }
    }

    fn maker(&self) -> Option<&str> {
        Some(if self.is_buy { &self.seller } else { &self.buyer })
    }

    fn taker(&self) -> Option<&str> {
        Some(if self.is_buy { &self.buyer } else { &self.seller })
    }

    fn px(&self) -> BigDecimal {
        BigDecimal::try_from(self.px).unwrap_or_default()
    }

    fn sz(&self) -> BigDecimal {
        BigDecimal::try_from(self.sz).unwrap_or_default()
    }

    fn volume(&self) -> BigDecimal {
        BigDecimal::try_from(self.vol).unwrap_or_default()
    }

    fn side(&self) -> Side {
        if self.is_buy { Side::Bid } else { Side::Ask }
    }

    fn fee(&self) -> BigDecimal {
        self.fee.clone()
    }

    fn fee_token(&self) -> Self::TokenID {
        self.fee_token.clone()
    }
}

impl PerpTrade for HlPerpTrade {
    fn leverage(&self) -> Option<u8> {
        None // Leverage info not available from fill events
    }

    fn dir(&self) -> Option<&str> {
        None // Direction info not available from fill events
    }

    fn margin_mode(&self) -> MarginMode {
        MarginMode::Cross // Default to cross margin
    }
}
