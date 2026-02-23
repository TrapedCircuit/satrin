use std::{fmt::Display, str::FromStr};

use serde_json::Value;

use crate::types::{Exchange, Network};

/// Pool/Pair Data Trait
pub trait Pool {
    type Network: Network;
    type Exchange: Exchange<Network = Self::Network>;
    type PoolID: FromStr + Display;
    type TokenID: FromStr + Display;

    /// Exchange
    fn exchange(&self) -> Self::Exchange;

    /// Network
    fn network(&self) -> Self::Network;

    /// Pool/Pair ID
    fn pool_id(&self) -> Self::PoolID;

    /// Base token ID
    ///
    /// token ID is unique "ID" sematic for token, like address
    fn base_id(&self) -> Self::TokenID;

    /// Base token symbol
    ///
    /// symbol is the human readable name for token, like "BTC", "ETH", "USDC", etc.
    fn base_symbol(&self) -> String;

    /// Quote token ID
    /// Note: we only index the whitelisted quote token like: stablecoins, native tokens, etc.
    /// For other tokens, we can control if we want to index them or not in individual network and
    /// exchange.
    fn quote_id(&self) -> Self::TokenID;

    /// Quote token symbol
    fn quote_symbol(&self) -> String;

    /// Pool creation timestamp in milliseconds
    fn created_at(&self) -> Option<i64>;

    /// Pool creator address
    fn creator(&self) -> Option<&str>;

    /// Immutable additional info
    fn additional_info(&self) -> &Value;
}
