use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};

use crate::utils::find_value;

#[derive(Clone, Default)]
pub struct PerpMeta {
    pub meta_by_dex: Vec<(String, Meta)>,
}

const IDX_RANGE: u64 = 10000;
const BUILDER_DEX_IDX_BASE: u64 = 100000;

impl PerpMeta {
    fn meta_and_idx_from_asset_id(&self, asset_id: u64) -> (&Meta, u64) {
        let (dex, idx) = (asset_id / IDX_RANGE, asset_id % IDX_RANGE);
        assert!(dex < self.meta_by_dex.len() as u64, "asset's dex not exist: {}", asset_id);
        let meta = &self.meta_by_dex[dex as usize].1;
        (meta, idx)
    }

    pub fn get_perp_asset_id(&self, perp_id: &str) -> Option<u64> {
        match perp_id.split_once(":") {
            Some((dex, _)) => {
                let pos = self.meta_by_dex.iter().position(|(d, _)| d == dex)?;
                if pos < self.meta_by_dex.len() {
                    self.meta_by_dex[pos]
                        .1
                        .get_perp_idx(perp_id)
                        .map(|v| v + pos as u64 * IDX_RANGE)
                } else {
                    tracing::error!("perp_id no matching dex: {}", perp_id);
                    None
                }
            }
            None => self.meta_by_dex[0].1.get_perp_idx(perp_id),
        }
    }

    pub fn get_perp_name_by_asset_id(&self, asset_id: u64) -> Option<&str> {
        let (meta, idx) = self.meta_and_idx_from_asset_id(asset_id);
        meta.get_perp_name_by_idx(idx)
    }

    /// mapping asset_id above BUILDER_DEX_IDX_BASE to below
    pub fn remap_builder_dex_asset_id(asset_id: u64) -> u64 {
        // double check
        if asset_id >= BUILDER_DEX_IDX_BASE { asset_id - BUILDER_DEX_IDX_BASE } else { asset_id }
    }

    /// Builder-deployed perps expect 100000 + perp_dex_index * 10000 + index_in_meta
    /// but currently only used in replica_cmds w/ action.type = "updateLeverage"
    pub fn get_perp_name_by_asset_id_of_builder_dex(&self, asset_id: u64) -> Option<&str> {
        if asset_id >= BUILDER_DEX_IDX_BASE {
            self.get_perp_name_by_asset_id(asset_id - BUILDER_DEX_IDX_BASE)
        } else {
            self.meta_by_dex[0].1.get_perp_name_by_idx(asset_id)
        }
    }

    /// px decimal = usdc_decimals - sz_decimals
    pub fn get_perp_px_by_asset_id(&self, asset_id: u64) -> Option<u64> {
        let (meta, idx) = self.meta_and_idx_from_asset_id(asset_id);
        meta.get_perp_px_by_idx(idx)
    }

    pub fn get_perp_sz_decimals_by_asset_id(&self, asset_id: u64) -> Option<u64> {
        let (meta, idx) = self.meta_and_idx_from_asset_id(asset_id);
        meta.get_perp_sz_decimals_by_idx(idx)
    }

    pub fn get_max_leverage_by_asset_id(&self, asset_id: u64) -> Option<u64> {
        let (meta, idx) = self.meta_and_idx_from_asset_id(asset_id);
        meta.get_max_leverage_by_idx(idx)
    }

    pub fn iter_universe_with_asset_id(&self) -> impl Iterator<Item = (u64, &Universe)> {
        self.meta_by_dex.iter().enumerate().flat_map(|(dex_idx, (_, meta))| {
            meta.universe
                .iter()
                .enumerate()
                .map(move |(idx, u)| (dex_idx as u64 * IDX_RANGE + idx as u64, u))
        })
    }

    pub fn get_universe_by_asset_id(&self, asset_id: u64) -> Option<&Universe> {
        let (meta, idx) = self.meta_and_idx_from_asset_id(asset_id);
        meta.get_universe_by_idx(idx)
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Meta {
    /// universe
    pub universe: Vec<Universe>,
    /// pxs (px1, px2, last_update_time)
    pub pxs: Vec<(u64, u64, NaiveDateTime)>,
    /// margin tables (margin_table_id, margin_table)
    pub margin_tables: Vec<MarginTable>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Universe {
    pub margin_table_id: u64,
    pub name: String,
    pub sz_decimals: u64,
    pub only_isolated: Option<bool>,
}

impl Universe {
    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let margin_table_id = find_value(value, "marginTableId")
            .and_then(|v| v.as_u64())
            .ok_or(anyhow::anyhow!("invalid margin_table_id"))?;
        let name = find_value(value, "name")
            .and_then(|v| v.as_str())
            .ok_or(anyhow::anyhow!("invalid name"))?
            .to_string();
        let sz_decimals = find_value(value, "szDecimals")
            .and_then(|v| v.as_u64())
            .ok_or(anyhow::anyhow!("invalid sz_decimals"))?;
        let only_isolated = find_value(value, "onlyIsolated").and_then(|v| v.as_bool());

        Ok(Self { margin_table_id, name, sz_decimals, only_isolated })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarginTable {
    pub margin_table_id: u64,
    pub max_leverage: u64,
}

impl Meta {
    /// abci_state[exchange][perp_dexs][clearinghouse][meta]
    /// abci_state[exchange][perp_dexs][clearinghouse][oracle]
    pub fn from_rmpv_value(meta: &rmpv::Value, oracle: &rmpv::Value) -> anyhow::Result<Self> {
        let universes = find_value(meta, "universe")
            .and_then(|v| v.as_array())
            .ok_or(anyhow::anyhow!("invalid universes"))?;
        let pxs = find_value(oracle, "pxs")
            .and_then(|v| v.as_array())
            .ok_or(anyhow::anyhow!("invalid pxs"))?;
        let margin_tables = find_value(meta, "marginTableIdToMarginTable")
            .and_then(|v| v.as_array())
            .ok_or(anyhow::anyhow!("invalid margin_tables"))?;

        let mut us = Vec::with_capacity(universes.len());
        for u in universes {
            let universe = Universe::from_rmpv_value(u)?;
            us.push(universe);
        }

        let mut real_pxs = Vec::with_capacity(pxs.len());
        for p in pxs {
            let item = p.as_array().ok_or(anyhow::anyhow!("invalid p"))?;
            let px1 = find_value(&item[0], "px")
                .and_then(|v| v.as_u64())
                .ok_or(anyhow::anyhow!("invalid px1: {:?}", item))?;
            let px2 = find_value(&item[1], "px")
                .and_then(|v| v.as_u64())
                .ok_or(anyhow::anyhow!("invalid px2: {:?}", item))?;
            let last_update_time = find_value(&item[0], "last_update_time")
                .and_then(|v| v.as_str())
                .ok_or(anyhow::anyhow!("invalid last_update_time"))?;

            let last_update_time =
                chrono::NaiveDateTime::parse_from_str(last_update_time, "%Y-%m-%dT%H:%M:%S%.f")?;

            real_pxs.push((px1, px2, last_update_time));
        }

        let mut real_margin_tables = Vec::with_capacity(margin_tables.len());
        for v in margin_tables {
            let item = v.as_array().ok_or(anyhow::anyhow!("invalid margin_table"))?;
            let margin_table_id =
                item[0].as_u64().ok_or(anyhow::anyhow!("invalid margin_table_id"))?;
            let max_leverage = find_value(&item[1], "margin_tiers")
                .and_then(|v| v.as_array())
                .and_then(|vs| vs.first())
                .and_then(|v| find_value(v, "max_leverage"))
                .and_then(|v| v.as_u64())
                .ok_or(anyhow::anyhow!("invalid max_leverage"))?;
            real_margin_tables.push(MarginTable { margin_table_id, max_leverage });
        }

        Ok(Self { universe: us, pxs: real_pxs, margin_tables: real_margin_tables })
    }

    pub fn get_perp_idx(&self, perp_id: &str) -> Option<u64> {
        for (idx, universe) in self.universe.iter().enumerate() {
            if universe.name == perp_id {
                return Some(idx as u64);
            }
        }
        None
    }

    pub fn get_perp_name_by_idx(&self, idx: u64) -> Option<&str> {
        self.universe.get(idx as usize).map(|u| u.name.as_str())
    }

    /// px decimal = usdc_decimals - sz_decimals
    pub fn get_perp_px_by_idx(&self, idx: u64) -> Option<u64> {
        self.pxs.get(idx as usize).map(|px| (px.0 + px.1) / 2)
    }

    pub fn get_perp_sz_decimals_by_idx(&self, idx: u64) -> Option<u64> {
        self.universe.get(idx as usize).map(|u| u.sz_decimals)
    }

    pub fn get_max_leverage_by_idx(&self, idx: u64) -> Option<u64> {
        let margin_table_id = self.universe.get(idx as usize).map(|u| u.margin_table_id)?;
        self.margin_tables
            .iter()
            .find(|mt| mt.margin_table_id == margin_table_id)
            .map(|mt| mt.max_leverage)
            .or(Some(margin_table_id)) // margin_table_id < 50 is very likely to be the max leverage
    }

    pub fn get_universe_by_idx(&self, idx: u64) -> Option<&Universe> {
        self.universe.get(idx as usize)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use crate::{types::state::meta::Meta, utils::find_value};

    #[test]
    fn test_meta_from_rmpv_value() {
        let path = "/hl-home/hluser/hl/hyperliquid_data/abci_state.rmp";

        let mut file = std::fs::File::open(path).unwrap();
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer).unwrap();

        let mut cursor = std::io::Cursor::new(&buffer);
        let value: rmpv::Value = rmpv::decode::read_value(&mut cursor).unwrap();

        let exchange = find_value(&value, "exchange").unwrap();
        let perp_dexs_root = find_value(exchange, "perp_dexs").and_then(|v| v.as_array()).unwrap();
        // let perp_dexs = &perp_dexs_root[0];
        // let clearinghouse = find_value(perp_dexs, "clearinghouse").unwrap();

        // let meta = find_value(clearinghouse, "meta").unwrap();
        // let oracle = find_value(clearinghouse, "oracle").unwrap();

        // let meta = Meta::from_rmpv_value(meta, oracle).unwrap();

        // let write_file = std::fs::File::create("src/types/samples/meta.json").unwrap();
        // serde_json::to_writer_pretty(write_file, &meta).unwrap();

        let hip3_dexs = &perp_dexs_root[1];
        let clearinghouse = find_value(hip3_dexs, "clearinghouse").unwrap();

        let meta = find_value(clearinghouse, "meta").unwrap();
        let oracle = find_value(clearinghouse, "oracle").unwrap();

        let meta = Meta::from_rmpv_value(meta, oracle).unwrap();

        let write_file = std::fs::File::create("src/types/samples/hip3_meta.json").unwrap();
        serde_json::to_writer_pretty(write_file, &meta).unwrap();
    }
}
