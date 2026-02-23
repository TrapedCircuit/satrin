use std::{fmt::Display, str::FromStr};

use bigdecimal::BigDecimal;
use serde::{Deserialize, Serialize};

use crate::types::{Exchange, Network};

/// Trade Data Trait
pub trait Trade {
    type Network: Network;
    type Exchange: Exchange<Network = Self::Network>;
    /// Pair/Pool ID Type e.g solana/eth is address but hyperliquid pair id like "BTC" or "xyz:BTC"
    /// or "@142"
    type PoolID: FromStr + Display;
    /// Token ID Type e.g solana/eth is address but hyperliquid token id is symbol like "UBTC"/"BTC"
    type TokenID: FromStr + Display;

    /// Exchange
    fn exchange(&self) -> Self::Exchange;

    /// Network
    fn network(&self) -> Self::Network;

    /// Pool/Pair ID
    fn pool_id(&self) -> Self::PoolID;

    /// Unique trade identifier, if in solana, it's the transaction hash + ix_idx, if in
    /// hyperliquid, it's the transaction hash, in ethereum, it's the transaction hash
    fn tid(&self) -> &str;

    /// Transaction hash
    fn tx_hash(&self) -> &str;

    /// Trade timestamp in milliseconds
    fn timestamp_millis(&self) -> i64;

    /// Block number
    fn block_number(&self) -> u64;

    /// Base token(e.g SOL/USDC's SOL)
    fn base(&self) -> Self::TokenID;

    /// Quote token(e.g SOL/USDC's USDC)
    fn quote(&self) -> Self::TokenID;

    /// Trader Address
    fn trader(&self) -> &str;

    /// Maker Address
    fn maker(&self) -> Option<&str>;

    /// Taker Address
    fn taker(&self) -> Option<&str>;

    /// Price(Base in USD)
    fn px(&self) -> BigDecimal;

    /// Price(Base in Quote)
    fn quote_px(&self) -> BigDecimal;

    /// Size(Base's amount e.g SOL/USDC's SOL size)
    fn sz(&self) -> BigDecimal;

    /// Volume
    fn volume(&self) -> BigDecimal {
        self.sz() * self.px()
    }

    /// Side(Bid or Ask)
    fn side(&self) -> Side;

    /// Fee
    fn fee(&self) -> BigDecimal;

    /// Fee token
    fn fee_token(&self) -> Self::TokenID;
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[repr(u8)]
pub enum Side {
    #[serde(rename = "B")]
    Bid = 1,
    #[serde(rename = "A")]
    Ask = 2,
}

impl Display for Side {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Bid => write!(f, "bid"),
            Self::Ask => write!(f, "ask"),
        }
    }
}

impl Side {
    pub const fn is_buy(&self) -> bool {
        matches!(self, Self::Bid)
    }

    pub const fn is_sell(&self) -> bool {
        matches!(self, Self::Ask)
    }

    pub const fn from_u8(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::Bid),
            2 => Some(Self::Ask),
            _ => None,
        }
    }
}
