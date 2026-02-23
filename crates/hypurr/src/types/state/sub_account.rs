use alloy::primitives::Address;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, str::FromStr};

use crate::utils::find_value;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubAccountTracker {
    pub sub_account_to_master: HashMap<Address, Address>,
    pub user_to_sub_account: HashMap<Address, Vec<SubAccountInfo>>,
}

impl SubAccountTracker {
    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let raw_sub_account_to_master = find_value(value, "sub_account_to_master")
            .and_then(|v| v.as_array())
            .ok_or(anyhow::anyhow!("invalid sub_account_to_master"))?;

        let mut sub_account_to_master = HashMap::with_capacity(raw_sub_account_to_master.len());
        for item in raw_sub_account_to_master {
            let item = item.as_array().ok_or(anyhow::anyhow!("invalid item"))?;
            let sub_account = item[0].as_str().ok_or(anyhow::anyhow!("invalid sub_account"))?;
            let sub_account = Address::from_str(sub_account)?;
            let master = item[1].as_str().ok_or(anyhow::anyhow!("invalid master"))?;
            let master = Address::from_str(master)?;

            sub_account_to_master.insert(sub_account, master);
        }

        let raw_user_to_sub_account = find_value(value, "user_to_sub_accounts")
            .and_then(|v| v.as_array())
            .ok_or(anyhow::anyhow!("invalid user_to_sub_account"))?;

        let mut user_to_sub_account =
            HashMap::<Address, Vec<SubAccountInfo>>::with_capacity(raw_user_to_sub_account.len());
        for item in raw_user_to_sub_account {
            let item = item.as_array().ok_or(anyhow::anyhow!("invalid item"))?;
            let master = item[0].as_str().ok_or(anyhow::anyhow!("invalid master"))?;
            let master = Address::from_str(master)?;

            let sub_accounts = item[1].as_array().ok_or(anyhow::anyhow!("invalid sub_accounts"))?;
            for sub_account in sub_accounts {
                let sub_account = SubAccountInfo::from_rmpv_value(sub_account)?;
                user_to_sub_account.entry(master).or_default().push(sub_account);
            }
        }

        Ok(Self { sub_account_to_master, user_to_sub_account })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubAccountInfo {
    pub master: Address,
    pub name: String,
    pub sub_account_user: Address,
}

impl SubAccountInfo {
    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let master = find_value(value, "m")
            .and_then(|v| v.as_str())
            .ok_or(anyhow::anyhow!("invalid master"))?;
        let master = Address::from_str(master)?;
        let name = find_value(value, "n")
            .and_then(|v| v.as_str())
            .ok_or(anyhow::anyhow!("invalid name"))?
            .to_string();
        let sub_account_user = find_value(value, "s")
            .and_then(|v| v.as_str())
            .ok_or(anyhow::anyhow!("invalid sub_account_user"))?;
        let sub_account_user = Address::from_str(sub_account_user)?;

        Ok(Self { master, name, sub_account_user })
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use crate::{types::state::sub_account::SubAccountTracker, utils::find_value};

    #[test]
    fn test_sub_account_tracker_from_rmpv_value() {
        let path = "/home/ethan/hlnode/hyperliquid_data/abci_state.rmp";
        let mut file = std::fs::File::open(path).unwrap();
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer).unwrap();

        let mut cursor = std::io::Cursor::new(&buffer);
        let value: rmpv::Value = rmpv::decode::read_value(&mut cursor).unwrap();

        let exchange = find_value(&value, "exchange").unwrap();
        let sub_account_tracker = find_value(exchange, "sub_account_tracker").unwrap();

        let sub_account_tracker = SubAccountTracker::from_rmpv_value(sub_account_tracker).unwrap();

        let write_file = std::fs::File::create("examples/sub_account_tracker.json").unwrap();
        serde_json::to_writer_pretty(write_file, &sub_account_tracker).unwrap();
    }

    #[test]
    fn test_sub_account_info_from_rmpv_value() {
        let path = "/home/ethan/hlnode/hyperliquid_data/abci_state.rmp";
        let mut file = std::fs::File::open(path).unwrap();
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer).unwrap();

        let mut cursor = std::io::Cursor::new(&buffer);
        let value: rmpv::Value = rmpv::decode::read_value(&mut cursor).unwrap();

        let exchange = find_value(&value, "exchange").unwrap();
        let sub_account_tracker = find_value(exchange, "sub_account_tracker").unwrap();

        let write_file = std::fs::File::create("examples/sub_account_info.json").unwrap();
        serde_json::to_writer_pretty(write_file, &sub_account_tracker).unwrap();
    }
}
