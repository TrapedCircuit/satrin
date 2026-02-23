use std::{collections::HashMap, str::FromStr};

use alloy::primitives::Address;
use serde::{Deserialize, Serialize};

use crate::utils::find_value;

/// (delegated_to, (amount, lock_until))
pub type DelegationEntry = (Address, (u64, chrono::NaiveDateTime));
/// delegator -> list of delegation entries
pub type DelegationMap = HashMap<Address, Vec<DelegationEntry>>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Staking {
    pub delegations: Delegations,
    pub stake_user_states: StakeUserState,
}

impl Staking {
    /// abci_state[exchange][c_staking]
    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let delegations = find_value(value, "delegations")
            .and_then(|v| Delegations::from_rmpv_value(v).ok())
            .ok_or(anyhow::anyhow!("invalid delegations {:?}", value))?;
        let stake_user_states = find_value(value, "user_states")
            .and_then(|v| StakeUserState::from_rmpv_value(v).ok())
            .ok_or(anyhow::anyhow!("invalid user_states {:?}", value))?;
        Ok(Self { delegations, stake_user_states })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Delegations {
    /// delegator -> list of delegation entries
    pub delegations: DelegationMap,
    /// validator -> total delegated amount in wei
    pub validator_to_state: HashMap<Address, u64>,
}

impl Delegations {
    /// abci_state[exchange][c_staking][delegations]
    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let user_to_delegations = find_value(value, "user_to_delegations")
            .and_then(|v| v.as_array())
            .ok_or(anyhow::anyhow!("invalid user_to_delegations"))?;

        let validator_to_state = find_value(value, "validator_to_state")
            .and_then(|v| v.as_array())
            .ok_or(anyhow::anyhow!("invalid validator_to_state"))?;
        let mut all_delegations = HashMap::with_capacity(user_to_delegations.len());
        let mut all_validator_to_state = HashMap::with_capacity(validator_to_state.len());

        for item in user_to_delegations {
            let item = item.as_array().ok_or(anyhow::anyhow!("invalid item"))?;
            let delegations = item[1].as_array().ok_or(anyhow::anyhow!("invalid delegations"))?;
            let mut u_delegations = Vec::with_capacity(delegations.len());
            let delegator = item[0]
                .as_str()
                .and_then(|v| Address::from_str(v).ok())
                .ok_or(anyhow::anyhow!("invalid delegator"))?;

            for delegation in delegations {
                let delegation =
                    delegation.as_array().ok_or(anyhow::anyhow!("invalid delegation"))?;
                let delegated_to = delegation[0]
                    .as_str()
                    .and_then(|v| Address::from_str(v).ok())
                    .ok_or(anyhow::anyhow!("invalid delegated_to"))?;
                let amount = find_value(&delegation[1], "w").and_then(|v| v.as_u64()).unwrap_or(0);
                let lock_until = find_value(&delegation[1], "t")
                    .and_then(|v| v.as_str())
                    .and_then(|v| {
                        chrono::NaiveDateTime::parse_from_str(v, "%Y-%m-%dT%H:%M:%S%.f").ok()
                    })
                    .ok_or(anyhow::anyhow!("invalid lock_until"))?;

                u_delegations.push((delegated_to, (amount, lock_until)));
            }

            all_delegations.insert(delegator, u_delegations);
        }

        for item in validator_to_state {
            let item = item.as_array().ok_or(anyhow::anyhow!("invalid item"))?;
            let validator = item[0]
                .as_str()
                .and_then(|v| Address::from_str(v).ok())
                .ok_or(anyhow::anyhow!("invalid validator"))?;
            let amount =
                find_value(&item[1], "total_delegated").and_then(|v| v.as_u64()).unwrap_or(0);
            all_validator_to_state.insert(validator, amount);
        }

        Ok(Self { delegations: all_delegations, validator_to_state: all_validator_to_state })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
/// only HYPE
pub struct StakeUserState(HashMap<Address, u64>);

impl StakeUserState {
    /// abci_state[exchange][c_staking][user_states]
    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let arr = value.as_array().ok_or(anyhow::anyhow!("invalid arr"))?;
        let mut stake_user_states = HashMap::with_capacity(arr.len());
        for item in arr {
            let item = item.as_array().ok_or(anyhow::anyhow!("invalid item"))?;
            let address = item[0]
                .as_str()
                .and_then(|v| Address::from_str(v).ok())
                .ok_or(anyhow::anyhow!("invalid address"))?;
            let amount = find_value(&item[1], "b").and_then(|v| v.as_u64()).unwrap_or(0);
            stake_user_states.insert(address, amount);
        }

        Ok(Self(stake_user_states))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StakeToken {
    /// token name
    pub token: String,
    /// amount in wei
    pub amount: u64,
    /// delegated amount in wei
    pub delegated_amounts: Vec<(Address, u64)>,
    /// wei decimals
    pub wei_decimals: u8,
    /// sz decimals
    pub sz_decimals: u8,
}

impl StakeToken {
    /// Now only HYPE, sz_decimals = 2, wei_decimals = 8
    pub fn from_staking(user: &Address, staking: &Staking) -> Self {
        let amount = staking.stake_user_states.0.get(user).unwrap_or(&0);
        let delegated_amounts =
            staking.delegations.delegations.get(user).unwrap_or(&vec![]).clone();
        Self {
            token: "HYPE".to_string(),
            amount: *amount,
            delegated_amounts: delegated_amounts
                .iter()
                .map(|(addr, (amount, _))| (*addr, *amount))
                .collect(),
            wei_decimals: 8,
            sz_decimals: 2,
        }
    }

    pub fn total_amount(&self) -> u64 {
        self.amount
            .checked_add(self.delegated_amounts.iter().map(|(_, amount)| amount).sum::<u64>())
            .unwrap_or(0)
    }

    pub fn ui_amount(&self) -> f64 {
        self.total_amount() as f64 / 10_f64.powi(self.wei_decimals as i32)
    }

    pub fn notional(&self, oracle_px: u64) -> u128 {
        if self.token != "USDC" {
            let div =
                10u128.pow(self.wei_decimals as u32) * 10u128.pow(8 - self.sz_decimals as u32);
            let mul = 10u128.pow(6);

            self.total_amount() as u128 * oracle_px as u128 * mul / div
        } else {
            self.total_amount() as u128 / 10u128.pow(2) // 8 -> 6
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use super::*;

    #[test]
    fn test_staking_from_rmpv_value() {
        let path = "/home/ethan/hlnode/hyperliquid_data/abci_state.rmp";
        let mut file = std::fs::File::open(path).unwrap();
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer).unwrap();

        let mut cursor = std::io::Cursor::new(&buffer);
        let value: rmpv::Value = rmpv::decode::read_value(&mut cursor).unwrap();

        let exchange = find_value(&value, "exchange").unwrap();
        let c_staking = find_value(exchange, "c_staking").unwrap();

        let staking = Staking::from_rmpv_value(c_staking).unwrap();

        let dbg_user = Address::from_str("0x7061497ebdd0407431532d6d3b3b02e6e7a11fc6").unwrap();

        let dbg_staking_token = StakeToken::from_staking(&dbg_user, &staking);
        println!("DBG staking token: {:?}", dbg_staking_token.total_amount());
        let write_file = std::fs::File::create("examples/staking.json").unwrap();
        serde_json::to_writer_pretty(write_file, &staking).unwrap();
    }
}
