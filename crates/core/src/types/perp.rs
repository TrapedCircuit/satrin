use crate::types::{
    Exchange, Network, pool::Pool, timeframe::Timeframe, token::Token, trade::Trade,
};
use bigdecimal::BigDecimal;
use serde::{Deserialize, Serialize};
use std::{fmt::Display, str::FromStr};

/// Perpetual contract asset class
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PerpAssetClass {
    /// Cryptocurrency (BTC, ETH, SOL, etc.)
    #[serde(rename = "crypto")]
    Crypto,
    /// Foreign exchange / Fiat (EUR/USD, GBP/USD, etc.)
    #[serde(rename = "forex")]
    Forex,
    /// Real World Asset - Equities (AAPL, TSLA, etc.)
    #[serde(rename = "equity")]
    Equity,
    /// Real World Asset - Commodities (Gold, Oil, etc.)
    #[serde(rename = "commodities")]
    Commodities,
    /// Real World Asset - Stocks (S&P500, NASDAQ, etc.)
    #[serde(rename = "stocks")]
    Stocks,
}

impl Display for PerpAssetClass {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Crypto => write!(f, "crypto"),
            Self::Forex => write!(f, "forex"),
            Self::Equity => write!(f, "equity"),
            Self::Commodities => write!(f, "commodities"),
            Self::Stocks => write!(f, "stocks"),
        }
    }
}

impl FromStr for PerpAssetClass {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "crypto" => Ok(Self::Crypto),
            "forex" => Ok(Self::Forex),
            "equity" => Ok(Self::Equity),
            "commodities" => Ok(Self::Commodities),
            "stocks" => Ok(Self::Stocks),
            _ => Err(format!("Invalid perp asset class: {}", s)),
        }
    }
}

/// Perp Token Trait - Underlying asset for perpetual contracts
pub trait PerpAsset: Token {
    /// Returns the asset class of the perpetual contract
    fn asset_class(&self) -> PerpAssetClass;
}

/// Perp Pair Data Extension Trait
pub trait Perp: Pool {
    /// Size decimals for trading on the exchange
    fn sz_decimals(&self) -> i16;
    /// Max leverage for trading on the exchange
    fn max_leverage(&self) -> i64;
    /// Whether only isolated margin is supported
    fn only_isolated(&self) -> Option<bool>;
    /// Funding rate settlement interval
    fn funding_interval(&self) -> Option<Timeframe>;
}

/// Perp Trade Data Extension Trait
pub trait PerpTrade: Trade {
    /// Leverage
    fn leverage(&self) -> Option<u8>;

    /// Direction(Open L/S or Close L/S)
    fn dir(&self) -> Option<&str>;

    /// Margin mode(Cross/Isolated)
    fn margin_mode(&self) -> MarginMode;
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, Deserialize, Serialize)]
pub enum MarginMode {
    #[serde(rename = "cross")]
    Cross,
    #[serde(rename = "isolated")]
    Isolated,
}

impl Display for MarginMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cross => write!(f, "cross"),
            Self::Isolated => write!(f, "isolated"),
        }
    }
}

impl MarginMode {
    pub const fn is_cross(&self) -> bool {
        matches!(self, Self::Cross)
    }

    pub const fn is_isolated(&self) -> bool {
        matches!(self, Self::Isolated)
    }
}

pub trait PerpPosition {
    type Network: Network;
    type Exchange: Exchange<Network = Self::Network>;
    type PerpID: FromStr + Display;
    type AssetID: FromStr + Display;

    /// Network
    fn network(&self) -> Self::Network;

    /// Exchange
    fn exchange(&self) -> Self::Exchange;

    /// Perp ID
    fn perp_id(&self) -> Self::PerpID;

    /// User address
    fn user(&self) -> &str;

    /// Base Asset
    fn base(&self) -> Self::AssetID;

    /// Quote Asset
    fn quote(&self) -> Self::AssetID;

    /// Position size
    fn size(&self) -> BigDecimal;

    fn leverage(&self) -> Option<u8>;

    /// Margin mode(Cross/Isolated)
    fn margin_mode(&self) -> MarginMode;

    /// Position entry price
    fn entry_px(&self) -> BigDecimal;

    /// Position unrealized PNL
    /// final pnl = upnl + funding
    fn upnl(&self, current_price: BigDecimal) -> BigDecimal {
        self.size() * (current_price - self.entry_px())
    }

    /// Liquidation price
    fn liq_px(&self) -> Option<BigDecimal>;

    /// Funding
    fn funding(&self) -> Option<BigDecimal>;

    /// Last update timestamp in milliseconds
    fn updated_at(&self) -> i64;
}
