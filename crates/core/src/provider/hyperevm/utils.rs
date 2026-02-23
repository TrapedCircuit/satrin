//! Utility functions for HyperEVM

use alloy::primitives::U256;
use serde::{Deserialize, Deserializer, Serializer};

/// Convert U256 amount to UI display amount (f64)
pub fn to_ui_amount(amount: U256, decimals: u8) -> f64 {
    if amount.is_zero() {
        return 0.0;
    }

    let amount_str = amount.to_string();
    let decimals = decimals as usize;

    if amount_str.len() <= decimals {
        let zeros = "0".repeat(decimals - amount_str.len());
        format!("0.{zeros}{amount_str}").parse().unwrap_or(0.0)
    } else {
        let (integer, fraction) = amount_str.split_at(amount_str.len() - decimals);
        format!("{integer}.{fraction}").parse().unwrap_or(0.0)
    }
}

/// Convert decimals between different precisions
pub mod decimals {
    use alloy::primitives::U256;

    /// Convert amount from one decimal precision to another
    pub fn convert(amount: U256, from_decimals: u8, to_decimals: u8) -> U256 {
        if amount.is_zero() || from_decimals == to_decimals {
            return amount;
        }

        if from_decimals > to_decimals {
            amount / U256::from(10).pow(U256::from(from_decimals - to_decimals))
        } else {
            amount * U256::from(10).pow(U256::from(to_decimals - from_decimals))
        }
    }

    /// Convert from base 18 decimals to target decimals
    pub fn from_base18(amount: U256, to_decimals: u8) -> U256 {
        convert(amount, 18, to_decimals)
    }

    /// Convert from source decimals to base 18
    pub fn to_base18(amount: U256, from_decimals: u8) -> U256 {
        convert(amount, from_decimals, 18)
    }
}

/// Serde module for U256 as decimal string
pub mod u256_string {
    use super::*;

    pub fn serialize<S: Serializer>(value: &U256, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&value.to_string())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<U256, D::Error> {
        let s = String::deserialize(deserializer)?;
        U256::from_str_radix(&s, 10).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_to_ui_amount() {
        // 1 ETH = 1e18 wei
        let amount = U256::from(1_000_000_000_000_000_000u64);
        assert!((to_ui_amount(amount, 18) - 1.0).abs() < 0.0001);

        // 1 USDC = 1e6
        let amount = U256::from(1_000_000u64);
        assert!((to_ui_amount(amount, 6) - 1.0).abs() < 0.0001);

        // Zero
        assert_eq!(to_ui_amount(U256::ZERO, 18), 0.0);
    }

    #[test]
    fn test_decimals_convert() {
        // 1e18 with 18 decimals -> 6 decimals = 1e6
        let amount = U256::from(1_000_000_000_000_000_000u64);
        let converted = decimals::convert(amount, 18, 6);
        assert_eq!(converted, U256::from(1_000_000u64));

        // 1e6 with 6 decimals -> 18 decimals = 1e18
        let amount = U256::from(1_000_000u64);
        let converted = decimals::convert(amount, 6, 18);
        assert_eq!(converted, U256::from(1_000_000_000_000_000_000u64));
    }
}
