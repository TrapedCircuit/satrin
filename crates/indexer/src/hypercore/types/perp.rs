use std::{collections::HashMap, sync::OnceLock};

use crate::hypercore::utils;
use bigdecimal::BigDecimal;
use satrin_core::{
    schema::network::hyperliquid::{
        HyperCore, Hyperliquid, TradeCash, TradeFLX, TradeHYNA, TradeKM, TradeVNTL, TradeXYZ,
    },
    types::{
        perp::{Perp, PerpAsset, PerpAssetClass},
        pool::Pool,
        timeframe::Timeframe,
        token::Token,
    },
};

#[derive(Debug, Clone, Default)]
pub struct Asset {
    pub token_id: String, // address or symbol
    pub name: String,
    pub symbol: String,
    pub decimals: u8,
    pub circulating_supply: BigDecimal,
    pub total_supply: BigDecimal,
    pub created_at: Option<i64>,
    pub creator: Option<String>,
    pub image_url: Option<String>,
    pub additional_info: serde_json::Value,
}

impl Token for Asset {
    type Network = HyperCore;

    type TokenID = String;

    fn network(&self) -> Self::Network {
        HyperCore
    }

    fn token_id(&self) -> Self::TokenID {
        self.token_id.clone()
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn symbol(&self) -> &str {
        &self.symbol
    }

    fn decimals(&self) -> u8 {
        self.decimals
    }

    fn circulating_supply(&self) -> BigDecimal {
        self.circulating_supply.clone()
    }

    fn total_supply(&self) -> BigDecimal {
        self.total_supply.clone()
    }

    fn created_at(&self) -> Option<i64> {
        self.created_at
    }

    fn creator(&self) -> Option<&str> {
        self.creator.as_deref()
    }

    fn image_url(&self) -> Option<&str> {
        self.image_url.as_deref()
    }

    fn additional_info(&self) -> &serde_json::Value {
        &self.additional_info
    }
}

const HYPER_PERP_CLASS_JSON: &str = include_str!("../../../../../assets/hyper_perp_class.json");

impl PerpAsset for Asset {
    fn asset_class(&self) -> PerpAssetClass {
        extract_perp_class(&self.token_id)
    }
}

pub fn extract_perp_class(asset_id: &String) -> PerpAssetClass {
    static PERP_CLASS: OnceLock<HashMap<PerpAssetClass, Vec<String>>> = OnceLock::new();
    let mapping = PERP_CLASS.get_or_init(|| {
        let json: HashMap<PerpAssetClass, Vec<String>> =
            serde_json::from_str(HYPER_PERP_CLASS_JSON).unwrap();
        json
    });

    for (class, assets) in mapping {
        if assets.contains(asset_id) {
            return *class;
        }
    }

    // fallback to "crypto"
    PerpAssetClass::Crypto
}

#[derive(Debug, Clone)]
pub struct LegacyPerp {
    pub perp_id: String,
    pub base: String,
    pub socials: serde_json::Value,
    pub sz_decimals: i16,
    pub max_leverage: i64,
    pub only_isolated: Option<bool>,
}

impl LegacyPerp {
    pub fn new(
        perp_id: String,
        sz_decimals: i16,
        max_leverage: i64,
        only_isolated: Option<bool>,
    ) -> Self {
        let symbol = utils::extract_perp_symbol(&perp_id);
        Self {
            perp_id,
            base: symbol,
            socials: Default::default(),
            sz_decimals,
            max_leverage,
            only_isolated,
        }
    }
}

impl Pool for LegacyPerp {
    type Network = HyperCore;

    type Exchange = Hyperliquid;

    type PoolID = String;

    type TokenID = String;

    fn exchange(&self) -> Self::Exchange {
        Hyperliquid
    }

    fn network(&self) -> Self::Network {
        HyperCore
    }

    fn pool_id(&self) -> Self::PoolID {
        self.perp_id.clone()
    }

    fn base_id(&self) -> Self::TokenID {
        self.base.clone()
    }

    fn quote_id(&self) -> Self::TokenID {
        "USDC".to_string() // always USDC for legacy perps
    }

    fn base_symbol(&self) -> String {
        self.base_id().to_string()
    }

    fn quote_symbol(&self) -> String {
        self.quote_id().to_string()
    }

    fn created_at(&self) -> Option<i64> {
        None
    }

    fn creator(&self) -> Option<&str> {
        None
    }

    fn additional_info(&self) -> &serde_json::Value {
        &self.socials
    }
}

impl Perp for LegacyPerp {
    fn sz_decimals(&self) -> i16 {
        self.sz_decimals
    }

    fn max_leverage(&self) -> i64 {
        self.max_leverage
    }

    fn only_isolated(&self) -> Option<bool> {
        self.only_isolated
    }

    fn funding_interval(&self) -> Option<Timeframe> {
        Some(Timeframe::H8)
    }
}

/// HIP-3 Perps (wraps legacy perp)
macro_rules! define_hip3_perp {
    ($name:ident, $exchange:ident, $quote:literal) => {
        pub struct $name(pub LegacyPerp);

        impl Pool for $name {
            type Network = HyperCore;
            type Exchange = $exchange;
            type PoolID = String;
            type TokenID = String;

            fn exchange(&self) -> Self::Exchange {
                $exchange
            }

            fn network(&self) -> Self::Network {
                HyperCore
            }

            fn pool_id(&self) -> Self::PoolID {
                self.0.perp_id.clone()
            }

            fn base_id(&self) -> Self::TokenID {
                self.0.base.clone()
            }

            fn quote_id(&self) -> Self::TokenID {
                $quote.to_string()
            }

            fn base_symbol(&self) -> String {
                self.base_id().to_string()
            }

            fn quote_symbol(&self) -> String {
                self.quote_id().to_string()
            }

            fn created_at(&self) -> Option<i64> {
                None
            }

            fn creator(&self) -> Option<&str> {
                None
            }

            fn additional_info(&self) -> &serde_json::Value {
                &self.0.socials
            }
        }

        impl Perp for $name {
            fn sz_decimals(&self) -> i16 {
                self.0.sz_decimals
            }

            fn max_leverage(&self) -> i64 {
                self.0.max_leverage
            }

            fn only_isolated(&self) -> Option<bool> {
                self.0.only_isolated
            }

            fn funding_interval(&self) -> Option<Timeframe> {
                Some(Timeframe::H8) // not provided
            }
        }
    };
}

define_hip3_perp!(XyzPerp, TradeXYZ, "USDC");
define_hip3_perp!(FlxPerp, TradeFLX, "USDH");
define_hip3_perp!(VntlPerp, TradeVNTL, "USDH");
define_hip3_perp!(HynaPerp, TradeHYNA, "USDE");
define_hip3_perp!(KmPerp, TradeKM, "USDH");

define_hip3_perp!(AbcdPerp, TradeCash, "USDT");

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hypercore_perp_asset_class() {
        let asset = Asset {
            token_id: "0x1234567890abcdef".to_string(),
            name: "Test Asset".to_string(),
            symbol: "CL".to_string(),
            decimals: 18,
            circulating_supply: Default::default(),
            total_supply: Default::default(),
            created_at: None,
            creator: None,
            image_url: None,
            additional_info: Default::default(),
        };

        assert_eq!(asset.asset_class(), PerpAssetClass::Commodities);
    }
}
