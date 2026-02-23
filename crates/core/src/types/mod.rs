pub mod activity;
pub mod orderbook;
pub mod perp;
pub mod pool;
pub mod position;
pub mod timeframe;
pub mod token;
pub mod trade;
pub mod vault;

use std::{fmt::Display, str::FromStr};

pub trait Network: Default + Copy + Sync + Send + 'static {
    type Address: FromStr + Display;
    type Signature: FromStr + Display;
    type TransactionHash: FromStr + Display;
    type TokenID: FromStr + Display;

    const CHAIN_NAME: &'static str;
    const CHAIN_ID: u32;

    fn from_str(s: &str) -> anyhow::Result<Self> {
        if s == Self::CHAIN_NAME {
            Ok(Self::default())
        } else {
            Err(anyhow::anyhow!("Invalid network: {}", s))
        }
    }

    fn as_str(&self) -> &str {
        Self::CHAIN_NAME
    }

    fn native_token() -> Self::TokenID;

    // we can add more info here like description, logo, etc.
    // fn description(&self) -> &str;
    // fn logo(&self) -> &str;
    // fn website(&self) -> &str;
}

pub trait Exchange: Default + Copy + Sync + Send + 'static {
    type Network: Network;

    const EXCHANGE_NAME: &'static str;
    const EXCHANGE_ID: u32;

    fn from_str(s: &str) -> anyhow::Result<Self> {
        if s == Self::EXCHANGE_NAME {
            Ok(Self::default())
        } else {
            Err(anyhow::anyhow!("Invalid exchange: {}", s))
        }
    }

    fn as_str(&self) -> &str {
        Self::EXCHANGE_NAME
    }

    // we can add more info here like description, logo, etc.
    // fn description(&self) -> &str;
    // fn logo(&self) -> &str;
    // fn website(&self) -> &str;
}
