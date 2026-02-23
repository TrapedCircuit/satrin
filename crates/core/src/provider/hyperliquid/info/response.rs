use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct AllMids(HashMap<String, String>);

impl AllMids {
    pub fn get_mid(&self, name: &str) -> Option<f64> {
        self.0.get(name).and_then(|s| s.parse().ok())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct PerpsMetaAndAssetCtxs {
    pub meta: PerpsMeta,
    pub asset_ctxs: Vec<PerpAssetCtx>,
}

impl PerpsMetaAndAssetCtxs {
    pub fn get_perp_px_by_idx(&self, idx: usize) -> Option<f64> {
        self.asset_ctxs.get(idx).and_then(|ctx| ctx.mark_px.parse().ok())
    }

    pub fn get_perp_sz_decimals_by_idx(&self, idx: usize) -> Option<u8> {
        self.meta.universe.get(idx).map(|u| u.sz_decimals)
    }

    /// Get perp price by name (e.g., "BTC", "ETH")
    pub fn get_perp_px_by_name(&self, name: &str) -> Option<f64> {
        self.meta
            .universe
            .iter()
            .position(|u| u.name == name)
            .and_then(|idx| self.get_perp_px_by_idx(idx))
    }

    /// Get perp sz_decimals by name (e.g., "BTC", "ETH")
    pub fn get_perp_sz_decimals_by_name(&self, name: &str) -> Option<u8> {
        self.meta.universe.iter().find(|u| u.name == name).map(|u| u.sz_decimals)
    }

    /// Sort universe and ctxs by dex order
    pub fn sort_by_dex(
        universe: Vec<Vec<PerpsUniverse>>,
        mut ctxs_by_dex: Vec<(String, Vec<PerpAssetCtx>)>,
    ) -> (Vec<PerpsUniverse>, Vec<PerpAssetCtx>) {
        let mut metas_by_dex = universe
            .into_iter()
            .map(|v| {
                let first = v.first().unwrap();
                let dex = first.get_dex_name();
                (dex.to_string(), v)
            })
            .collect::<Vec<_>>();

        metas_by_dex.sort_by_key(|(dex, _)| dex.clone());
        ctxs_by_dex.sort_by_key(|(dex, _)| dex.clone());

        let mut universes = vec![];
        let mut real_ctxs = vec![];
        for ((_, metas), (_, ctxs)) in metas_by_dex.into_iter().zip(ctxs_by_dex.into_iter()) {
            universes.extend(metas);
            real_ctxs.extend(ctxs);
        }

        (universes, real_ctxs)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct PerpsMeta {
    pub universe: Vec<PerpsUniverse>,
    pub margin_tables: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PerpsUniverse {
    pub sz_decimals: u8,
    pub name: String,
    pub max_leverage: u8,
    pub margin_table_id: u8,
    #[serde(default)]
    pub only_isolated: Option<bool>,
    #[serde(default)]
    pub is_delisted: Option<bool>,
}

impl PerpsUniverse {
    pub fn get_dex_name(&self) -> &str {
        // default to "hyperliquid" (legacy perps)
        self.name.split_once(':').map_or("hyperliquid", |(dex, _)| dex)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PerpAssetCtx {
    pub funding: String,
    pub open_interest: String,
    pub premium: Option<String>,
    pub oracle_px: String,
    pub impact_pxs: Option<Vec<String>>,
    pub day_base_vlm: String,
    pub prev_day_px: String,
    pub day_ntl_vlm: String,
    pub mark_px: String,
    pub mid_px: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenDetails {
    pub name: String,
    pub max_supply: String,
    pub total_supply: String,
    pub circulating_supply: String,
    pub sz_decimals: u8,
    pub wei_decimals: u8,
    pub mid_px: String,
    pub mark_px: String,
    pub prev_day_px: String,
    pub genesis: Option<Value>,
    pub deployer: Option<String>,
    pub deploy_gas: Option<String>,
    pub deploy_time: Option<String>,
    pub seeded_usdc: String,
    pub non_circulating_user_balances: Vec<Value>,
    pub future_emissions: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpotToken {
    pub name: String,
    pub sz_decimals: u8,
    pub wei_decimals: u8,
    pub index: u64,
    pub token_id: String,
    pub is_canonical: bool,
    pub evm_contract: Option<EvmContract>,
    pub full_name: Option<String>,
    pub deployer_trading_fee_share: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct EvmContract {
    pub address: String,
    pub evm_extra_wei_decimals: i8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpotUniverse {
    pub tokens: [usize; 2],
    pub name: String,
    pub index: usize,
    pub is_canonical: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SpotMeta {
    pub universe: Vec<SpotUniverse>,
    pub tokens: Vec<SpotToken>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpotAssetCtx {
    pub prev_day_px: String,
    pub day_ntl_vlm: String,
    pub mark_px: String,
    pub mid_px: Option<String>,
    pub circulating_supply: String,
    pub coin: String,
    pub total_supply: String,
    pub day_base_vlm: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SpotMetaAndAssetCtxs {
    pub meta: SpotMeta,
    pub asset_ctxs: Vec<SpotAssetCtx>,
}

impl SpotMetaAndAssetCtxs {
    pub fn get_universe_by_token_id(&self, token_id: u64) -> Option<&SpotUniverse> {
        self.meta.universe.iter().find(|u| u.tokens[0] == token_id as usize && u.tokens[1] == 0)
    }

    pub fn get_px_by_universe_name(&self, name: &str) -> Option<f64> {
        self.asset_ctxs.iter().find(|c| c.coin == name).and_then(|c| c.mark_px.parse().ok())
    }

    pub fn get_px_by_token_name(&self, name: &str) -> Option<f64> {
        let token = self.meta.tokens.iter().find(|t| t.name == name)?;
        let universe = self
            .meta
            .universe
            .iter()
            .find(|u| u.tokens[0] == token.index as usize && u.tokens[1] == 0)?;
        self.asset_ctxs.get(universe.index).and_then(|c| c.mark_px.parse().ok())
    }

    pub fn get_px_by_idx(&self, idx: usize) -> Option<f64> {
        self.asset_ctxs.get(idx).and_then(|c| c.mark_px.parse().ok())
    }

    pub fn get_token_by_token_id(&self, token_id: u64) -> Option<&SpotToken> {
        self.meta.tokens.iter().find(|t| t.index == token_id)
    }
}
