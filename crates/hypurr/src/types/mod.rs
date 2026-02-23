pub mod actions;
pub mod activity;
pub mod block;
pub mod common;
pub mod liquidation;
pub mod state;
pub mod trade;

use std::str::FromStr;

use bigdecimal::BigDecimal;
use serde::Deserialize;

pub fn deserialize_string_to_f64<'de, D>(deserializer: D) -> Result<f64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    s.parse::<f64>().map_err(serde::de::Error::custom)
}

pub fn deserialize_string_to_bigdecimal<'de, D>(deserializer: D) -> Result<BigDecimal, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    BigDecimal::from_str(&s).map_err(serde::de::Error::custom)
}

pub trait BatchableBlock: Sized {
    fn batch_from_bytes(data: &mut [u8]) -> (Vec<Self>, usize);

    fn block_number(&self) -> u64;
}
