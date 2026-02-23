use alloy::primitives::Address;
use bigdecimal::{BigDecimal, ToPrimitive};
// use num_traits::ToPrimitive;
use serde::{Deserialize, Serialize};
use std::str::FromStr;

#[derive(Clone, Copy, Debug, PartialEq, Deserialize, Serialize)]
pub enum Side {
    #[serde(rename = "B")]
    Bid,
    #[serde(rename = "A")]
    Ask,
}

impl From<Side> for satrin_core::types::trade::Side {
    fn from(val: Side) -> Self {
        match val {
            Side::Bid => satrin_core::types::trade::Side::Bid,
            Side::Ask => satrin_core::types::trade::Side::Ask,
        }
    }
}

pub fn hlp_sub_addrs() -> Vec<Address> {
    vec![
        Address::from_str("0x010461c14e146ac35fe42271bdc1134ee31c703a").unwrap(),
        Address::from_str("0x2e3d94f0562703b25c83308a05046ddaf9a8dd14").unwrap(),
        Address::from_str("0x31ca8395cf837de08b24da3f660e77761dfb974b").unwrap(),
        Address::from_str("0xb0a55f13d22f66e6d495ac98113841b2326e9540").unwrap(),
    ]
}

pub fn hlp_leader() -> Address {
    Address::from_str("0xdfc24b077bc1425ad1dea75bcb6f8158e10df303").unwrap()
}

/// Helper function to convert BigDecimal to integer with proper scaling
/// Multiplies by 10^decimals and rounds to nearest integer
pub fn bigdecimal_to_scaled_i64(value: &BigDecimal, decimals: u8) -> anyhow::Result<i64> {
    let scale_factor = BigDecimal::from(10_i64.pow(decimals as u32));
    let scaled = value * scale_factor;
    scaled.to_i64().ok_or_else(|| anyhow::anyhow!("overflow converting BigDecimal to i64"))
}

/// Helper function to convert BigDecimal to u64 with proper scaling
pub fn bigdecimal_to_scaled_u64(value: &BigDecimal, decimals: u8) -> anyhow::Result<u64> {
    let scale_factor = BigDecimal::from(10_i64.pow(decimals as u32));
    let scaled = value * scale_factor;
    scaled.to_u64().ok_or_else(|| anyhow::anyhow!("overflow converting BigDecimal to u64"))
}
