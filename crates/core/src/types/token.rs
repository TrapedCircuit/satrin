use crate::types::Network;
use bigdecimal::BigDecimal;
use serde_json::Value;
use std::{fmt::Display, str::FromStr};

/// Token Data Trait
pub trait Token {
    type Network: Network;
    type TokenID: FromStr + Display;

    /// Network
    fn network(&self) -> Self::Network;

    /// Token ID/Address
    fn token_id(&self) -> Self::TokenID;

    /// Token name
    fn name(&self) -> &str;

    /// Token symbol
    fn symbol(&self) -> &str;

    /// Token decimals
    fn decimals(&self) -> u8;

    /// Token circulating supply
    fn circulating_supply(&self) -> BigDecimal;

    /// Token total supply
    fn total_supply(&self) -> BigDecimal;

    /// Token creation timestamp in milliseconds
    fn created_at(&self) -> Option<i64>;

    /// Token Creator Address
    fn creator(&self) -> Option<&str>;

    /// Token image URL
    fn image_url(&self) -> Option<&str>;

    /// Immutable additional info
    fn additional_info(&self) -> &Value;
}

/// Launch Pad Token Extension Trait
/// e.g pumpfun.so
#[cfg(feature = "solana")]
pub trait LaunchPadToken: Token {
    type Pool: crate::types::pool::Pool;
    /// Launch pad pool address e.g in pumpfun.so, it's bonding curve address
    fn launch_pad_pool(&self) -> Option<<Self::Pool as crate::types::pool::Pool>::PoolID>;
}
