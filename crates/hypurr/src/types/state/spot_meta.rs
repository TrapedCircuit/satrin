use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};

use crate::utils::find_value;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SpotMeta {
    pub universe: Vec<SpotUniverse>,
    pub tokens: Vec<SpotToken>,
    pub token_id_to_token: Vec<(String, u64)>,
}

impl SpotMeta {
    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let universes = find_value(value, "spot_infos")
            .and_then(|v| v.as_array())
            .ok_or(anyhow::anyhow!("invalid spot_infos"))?;
        let tokens = find_value(value, "token_infos")
            .and_then(|v| v.as_array())
            .ok_or(anyhow::anyhow!("invalid token_infos"))?;

        // "token_id_to_token": [ ["addr", idx] ]
        let token_id_to_token = find_value(value, "token_id_to_token")
            .and_then(|v| v.as_array())
            .ok_or(anyhow::anyhow!("invalid token_id_to_token"))?;
        let mut token_id_vec = Vec::with_capacity(token_id_to_token.len());
        for v in token_id_to_token {
            let pair = v.as_array().unwrap();
            let addr = pair[0].as_str().unwrap();
            let idx = pair[1].as_u64().unwrap();
            token_id_vec.push((addr.to_string(), idx));
        }

        let mut us = Vec::with_capacity(universes.len());
        for universe in universes {
            let universe = SpotUniverse::from_rmpv_value(universe)?;
            us.push(universe);
        }

        let mut ts = Vec::with_capacity(tokens.len());
        for token in tokens {
            let token = SpotToken::from_rmpv_value(token)?;
            ts.push(token);
        }

        Ok(Self { universe: us, tokens: ts, token_id_to_token: token_id_vec })
    }

    pub fn get_spot_idx_by_token_id(&self, token_idx: usize) -> Option<u64> {
        let token = &self.tokens[token_idx];

        token.spots.first().copied()
    }

    pub fn get_spot_idx_by_token_name(&self, token_name: &str) -> Option<u64> {
        let token = self.tokens.iter().find(|t| t.name == token_name)?;
        token.spots.first().copied()
    }

    pub fn get_universe_by_token_id(&self, token_idx: usize) -> Option<SpotUniverse> {
        let token = &self.tokens[token_idx];
        self.universe.iter().find(|u| u.name == token.spots[0].to_string()).cloned()
    }

    pub fn get_token_id_by_universe_name(&self, universe_name: &str) -> Option<u64> {
        let universe = self.universe.iter().find(|u| u.name == universe_name).cloned();
        universe.map(|u| u.tokens.0)
    }

    pub fn get_token_by_token_name(&self, token_name: &str) -> Option<(u64, SpotToken)> {
        self.tokens
            .iter()
            .enumerate()
            .find(|(_, t)| t.name == token_name)
            .map(|(idx, t)| (idx as u64, t.clone()))
    }

    pub fn get_token_by_universe_name(&self, universe_name: &str) -> Option<SpotToken> {
        let universe = self.universe.iter().find(|u| u.name == universe_name).cloned();
        universe.map(|u| self.tokens[u.tokens.0 as usize].clone())
    }

    pub fn get_spot_sz_decimals_by_token_id(&self, token_idx: usize) -> u8 {
        let token = &self.tokens[token_idx];
        token.sz_decimals
    }

    pub fn get_spot_wei_decimals_by_token_id(&self, token_idx: usize) -> u8 {
        let token = &self.tokens[token_idx];
        token.wei_decimals
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpotUniverse {
    /// deploy time
    pub deploy_time: NaiveDateTime,
    /// Spot id, like "@188"
    pub name: String,
    /// token id pairs
    pub tokens: (u64, u64),
}

impl SpotUniverse {
    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let deploy_time = find_value(value, "deploy_time")
            .and_then(|v| v.as_str())
            .ok_or(anyhow::anyhow!("invalid deploy_time"))?;

        let deploy_time =
            chrono::NaiveDateTime::parse_from_str(deploy_time, "%Y-%m-%dT%H:%M:%S%.f")?;

        let name = find_value(value, "name")
            .and_then(|v| v.as_str())
            .ok_or(anyhow::anyhow!("invalid name"))?
            .to_string();

        let tokens = find_value(value, "tokens")
            .and_then(|v| v.as_array())
            .ok_or(anyhow::anyhow!("invalid tokens"))?;

        let mut token_vec = Vec::with_capacity(tokens.len());
        for v in tokens {
            token_vec.push(v.as_u64().unwrap());
        }

        Ok(Self { deploy_time, name, tokens: (token_vec[0], token_vec[1]) })
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SpotToken {
    pub name: String,
    pub full_name: Option<String>,
    pub sz_decimals: u8,
    pub wei_decimals: u8,

    // Deploy
    pub deploy_time: Option<NaiveDateTime>,
    pub deployer: Option<String>,
    pub deployer_trading_fee_share: String,
    pub evm_contract: Option<EvmContract>,

    // Spots pairs
    pub spots: Vec<u64>,
}

impl SpotToken {
    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let deploy_time = find_value(value, "deploy_time")
            .and_then(|v| v.as_str())
            .and_then(|v| chrono::NaiveDateTime::parse_from_str(v, "%Y-%m-%dT%H:%M:%S%.f").ok());
        let deployer =
            find_value(value, "deployer").and_then(|v| v.as_str()).map(|v| v.to_string());
        let deployer_trading_fee_share = find_value(value, "deployer_trading_fee_share")
            .and_then(|v| v.as_u64())
            .ok_or(anyhow::anyhow!("invalid deployer_trading_fee_share"))?
            .to_string();

        let spots = find_value(value, "spots")
            .and_then(|v| v.as_array())
            .ok_or(anyhow::anyhow!("invalid spots"))?;
        let mut spot_vec = Vec::with_capacity(spots.len());
        for v in spots {
            spot_vec.push(v.as_u64().unwrap());
        }

        let full_name =
            find_value(value, "full_name").and_then(|v| v.as_str()).map(|v| v.to_string());

        // spec
        let spec = find_value(value, "spec").ok_or(anyhow::anyhow!("invalid spec"))?;
        let name = find_value(spec, "name")
            .and_then(|v| v.as_str())
            .ok_or(anyhow::anyhow!("invalid name"))?
            .to_string();
        let sz_decimals = find_value(spec, "szDecimals")
            .and_then(|v| v.as_u64())
            .ok_or(anyhow::anyhow!("invalid sz_decimals"))?;
        let wei_decimals = find_value(spec, "weiDecimals")
            .and_then(|v| v.as_u64())
            .ok_or(anyhow::anyhow!("invalid wei_decimals"))?;

        // evm_contract
        let evm_contract = match find_value(value, "evm_contract") {
            Some(v) if !v.is_nil() => {
                let address = find_value(v, "address")
                    .and_then(|v| v.as_str())
                    .ok_or(anyhow::anyhow!("invalid address"))?
                    .to_string();
                let evm_extra_wei_decimals = find_value(v, "evm_extra_wei_decimals")
                    .and_then(|v| v.as_i64())
                    .ok_or(anyhow::anyhow!("invalid evm_extra_wei_decimals"))?;

                Some(EvmContract { address, evm_extra_wei_decimals: evm_extra_wei_decimals as i8 })
            }
            _ => None,
        };

        Ok(Self {
            name,
            full_name,
            sz_decimals: sz_decimals as u8,
            wei_decimals: wei_decimals as u8,
            deploy_time,
            deployer,
            deployer_trading_fee_share,
            evm_contract,
            spots: spot_vec,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct EvmContract {
    pub address: String,
    pub evm_extra_wei_decimals: i8,
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use super::*;

    #[test]
    fn test_spot_meta_from_rmpv_value() {
        let path = "/home/ethan/hlnode/hyperliquid_data/abci_state.rmp";

        let mut file = std::fs::File::open(path).unwrap();
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer).unwrap();

        let mut cursor = std::io::Cursor::new(&buffer);
        let value: rmpv::Value = rmpv::decode::read_value(&mut cursor).unwrap();

        let exchange = find_value(&value, "exchange").unwrap();
        let spot_clearinghouse = find_value(exchange, "spot_clearinghouse").unwrap();
        let spot_meta = find_value(spot_clearinghouse, "meta").unwrap();
        let spot_meta = SpotMeta::from_rmpv_value(spot_meta).unwrap();

        let hype = spot_meta.tokens.iter().enumerate().find(|(_, t)| t.name == "HYPE").unwrap();
        println!("hype: {:?}", hype);

        let write_file = std::fs::File::create("examples/spot_meta.json").unwrap();
        serde_json::to_writer_pretty(write_file, &spot_meta).unwrap();
    }

    #[test]
    fn test_u64_max() {
        let max = u64::MAX;

        let in_million = max / 10u64.pow(6) / 1000000;

        println!("in_million: {}M", in_million);
    }

    #[test]
    fn test_spot_meta() {
        let file = std::fs::File::open("examples/spot_meta.json").unwrap();
        let spot_meta: SpotMeta = serde_json::from_reader(file).unwrap();

        let tokens = spot_meta.tokens;

        let btc = &tokens[197];

        println!("btc: {:?}", btc);
    }
}
