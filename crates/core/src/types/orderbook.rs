use std::{fmt::Display, hash::Hash, str::FromStr};

use crate::types::trade::Side;
use bigdecimal::BigDecimal;

pub trait InnerOrder: Clone {
    type Oid: FromStr + Display + Clone + Eq + Hash;

    fn user(&self) -> &str;
    fn side(&self) -> Side;
    fn limit_px(&self) -> BigDecimal;
    fn sz(&self) -> BigDecimal;
    fn oid(&self) -> Self::Oid;
    fn timestamp(&self) -> u64;
}

pub trait InnerOrderExt: InnerOrder {
    fn decrement_sz(&mut self, dec: BigDecimal);
    fn fill(&mut self, maker_order: &mut Self) -> BigDecimal;
    fn modify_sz(&mut self, sz: BigDecimal);
}
