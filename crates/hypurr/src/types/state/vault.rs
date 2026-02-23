use std::{collections::HashMap, str::FromStr};

use alloy::primitives::Address;
use serde::{Deserialize, Serialize};

use crate::{
    types::block::misc::{LedgerDelta, LedgerUpdate, MiscEvent, MiscEventInner},
    utils::{USDC_DECIMALS, find_value},
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Vault {
    pub name: String,
    pub description: String,
    pub create_time: chrono::NaiveDateTime,
    pub vault_user: Address,
    pub leader: Address,
    pub user_states: HashMap<Address, VaultUserState>,
    pub leader_commission: f64,
    pub is_closed: bool,
    pub lockup_duration: f64,
    pub allow_deposits: bool,
    pub always_close_on_withdraw: bool,
}

impl Vault {
    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let name = find_value(value, "name")
            .and_then(|v| v.as_str())
            .ok_or(anyhow::anyhow!("invalid name"))?
            .to_string();
        let description = find_value(value, "description")
            .and_then(|v| v.as_str())
            .ok_or(anyhow::anyhow!("invalid description"))?
            .to_string();
        let create_time = find_value(value, "create_time")
            .and_then(|v| v.as_str())
            .ok_or(anyhow::anyhow!("invalid create_time"))?
            .to_string();
        let create_time =
            chrono::NaiveDateTime::parse_from_str(&create_time, "%Y-%m-%dT%H:%M:%S%.f")?;
        let vault_user = find_value(value, "vault_user")
            .and_then(|v| v.as_str())
            .and_then(|v| Address::from_str(v).ok())
            .ok_or(anyhow::anyhow!("invalid vault_user"))?;
        let leader = find_value(value, "leader")
            .and_then(|v| v.as_str())
            .and_then(|v| Address::from_str(v).ok())
            .ok_or(anyhow::anyhow!("invalid leader"))?;

        let leader_commission = find_value(value, "leader_commission")
            .and_then(|v| v.as_f64())
            .ok_or(anyhow::anyhow!("invalid leader_commission"))?;
        let is_closed = find_value(value, "is_closed")
            .and_then(|v| v.as_bool())
            .ok_or(anyhow::anyhow!("invalid is_closed"))?;
        let lockup_duration = find_value(value, "lockup_duration")
            .and_then(|v| v.as_f64())
            .ok_or(anyhow::anyhow!("invalid lockup_duration"))?;
        let allow_deposits = find_value(value, "allow_deposits")
            .and_then(|v| v.as_bool())
            .ok_or(anyhow::anyhow!("invalid allow_deposits"))?;
        let always_close_on_withdraw = find_value(value, "always_close_on_withdraw")
            .and_then(|v| v.as_bool())
            .ok_or(anyhow::anyhow!("invalid always_close_on_withdraw"))?;

        let uss = find_value(value, "user_states")
            .and_then(|v| v.as_array())
            .ok_or(anyhow::anyhow!("invalid user_states"))?;
        let mut user_states = HashMap::with_capacity(uss.len());
        for item in uss {
            let item = item.as_array().ok_or(anyhow::anyhow!("invalid item"))?;
            let address = item[0].as_str().ok_or(anyhow::anyhow!("invalid address"))?;
            let address = Address::from_str(address)?;
            let user_state = VaultUserState::from_rmpv_value(&item[1])?;
            user_states.insert(address, user_state);
        }

        Ok(Self {
            name,
            description,
            create_time,
            vault_user,
            leader,
            user_states,
            leader_commission,
            is_closed,
            lockup_duration,
            allow_deposits,
            always_close_on_withdraw,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Vaults(HashMap<Address, Vault>);

impl std::ops::Deref for Vaults {
    type Target = HashMap<Address, Vault>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for Vaults {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl Vaults {
    pub fn apply_misc_events(&mut self, misc_event: &MiscEvent) -> anyhow::Result<()> {
        let MiscEvent { inner, .. } = misc_event;
        if let MiscEventInner::LedgerUpdate(ledger_update) = inner {
            let LedgerUpdate { delta, users } = ledger_update;
            let user = users.first().ok_or(anyhow::anyhow!("user not found"))?;
            let user = Address::from_str(user)?;

            // update fraction and basis
            match delta {
                LedgerDelta::VaultDeposit(vault_deposit) => {
                    if let Some(vault) = self.get_mut(&Address::from_str(&vault_deposit.vault)?) &&
                        let Some(user_state) = vault.user_states.get_mut(&user)
                    {
                        user_state.ownership.basis +=
                            vault_deposit.usdc * 10.0_f64.powi(USDC_DECIMALS as i32);

                        let total_basis =
                            vault.user_states.values().map(|v| v.ownership.basis).sum::<f64>();
                        // update all fractions
                        for user_state in vault.user_states.values_mut() {
                            user_state.ownership.fraction =
                                user_state.ownership.basis / total_basis;
                        }
                    }
                }
                LedgerDelta::VaultWithdraw(vault_withdraw) => {
                    if let Some(vault) = self.get_mut(&Address::from_str(&vault_withdraw.vault)?) &&
                        let Some(user_state) = vault.user_states.get_mut(&user)
                    {
                        user_state.ownership.basis -=
                            vault_withdraw.net_withdrawn_usd * 10.0_f64.powi(USDC_DECIMALS as i32);

                        let total_basis =
                            vault.user_states.values().map(|v| v.ownership.basis).sum::<f64>();
                        // update all fractions
                        for user_state in vault.user_states.values_mut() {
                            user_state.ownership.fraction =
                                user_state.ownership.basis / total_basis;
                        }
                    }
                }
                _ => return Ok(()),
            }
        }

        Ok(())
    }

    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let arr = value.as_array().ok_or(anyhow::anyhow!("invalid arr"))?;
        let mut vaults = HashMap::with_capacity(arr.len());

        for item in arr {
            let item = item.as_array().ok_or(anyhow::anyhow!("invalid item"))?;
            let address = item[0].as_str().ok_or(anyhow::anyhow!("invalid address"))?;
            let address = Address::from_str(address)?;
            let vault = Vault::from_rmpv_value(&item[1])?;
            vaults.insert(address, vault);
        }

        Ok(Self(vaults))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VaultUserState {
    pub ownership: Ownership,
    pub net_ledger_change: i64,
    pub vault_entry_time: chrono::NaiveDateTime,
    pub last_deposit_time: chrono::NaiveDateTime,
}

impl VaultUserState {
    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let ownership = find_value(value, "o")
            .and_then(|v| Ownership::from_rmpv_value(v).ok())
            .ok_or(anyhow::anyhow!("invalid ownership {:?}", value))?;
        let net_ledger_change = find_value(value, "n")
            .and_then(|v| v.as_i64())
            .ok_or(anyhow::anyhow!("invalid net_ledger_change"))?;
        let vault_entry_time = find_value(value, "v")
            .and_then(|v| v.as_str())
            .ok_or(anyhow::anyhow!("invalid vault_entry_time"))?
            .to_string();
        let vault_entry_time =
            chrono::NaiveDateTime::parse_from_str(&vault_entry_time, "%Y-%m-%dT%H:%M:%S%.f")?;
        let last_deposit_time = find_value(value, "l")
            .and_then(|v| v.as_str())
            .ok_or(anyhow::anyhow!("invalid last_deposit_time"))?
            .to_string();
        let last_deposit_time =
            chrono::NaiveDateTime::parse_from_str(&last_deposit_time, "%Y-%m-%dT%H:%M:%S%.f")?;
        Ok(Self { ownership, net_ledger_change, vault_entry_time, last_deposit_time })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Ownership {
    pub fraction: f64,
    pub basis: f64, // in usdc decimal 6
}

impl Ownership {
    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let fraction = find_value(value, "f")
            .and_then(|v| v.as_f64())
            .ok_or(anyhow::anyhow!("invalid fraction"))?;
        let basis = find_value(value, "b").and_then(|v| v.as_f64()).unwrap_or(0.0);
        Ok(Self { fraction, basis })
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use super::*;

    #[test]
    fn test_vault_from_rmpv_value() {
        let path = "/home/ethan/hlnode/hyperliquid_data/abci_state.rmp";
        let mut file = std::fs::File::open(path).unwrap();
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer).unwrap();

        let mut cursor = std::io::Cursor::new(&buffer);
        let value: rmpv::Value = rmpv::decode::read_value(&mut cursor).unwrap();

        let exchange = find_value(&value, "exchange").unwrap();
        let vaults = find_value(exchange, "vaults").unwrap();
        let vaults = Vaults::from_rmpv_value(vaults).unwrap();

        let write_file = std::fs::File::create("examples/vaults2.json").unwrap();
        serde_json::to_writer_pretty(write_file, &vaults).unwrap();
    }
}
