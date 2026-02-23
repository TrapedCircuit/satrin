use std::{fmt::Display, str::FromStr};

use bigdecimal::BigDecimal;

use crate::types::Network;

pub trait Position {
    type Network: Network;
    type TokenID: FromStr + Display;

    /// Network
    fn network(&self) -> Self::Network;

    /// Token ID
    fn token_id(&self) -> Self::TokenID;

    /// User address
    fn user(&self) -> &str;

    /// Position size
    fn size(&self) -> BigDecimal;

    /// Position entry price
    fn entry_px(&self) -> BigDecimal;

    /// Position PNL
    fn pnl(&self, current_price: BigDecimal) -> BigDecimal {
        self.size() * (current_price - self.entry_px())
    }

    fn updated_at(&self) -> i64;
}
