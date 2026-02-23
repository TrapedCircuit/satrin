use serde::{Deserialize, Serialize};

use crate::utils::{USDC_DECIMALS, find_value};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Position {
    /// asset index
    pub asset_idx: u64,
    /// margin table id
    pub margin_table_id: Option<u64>,
    /// entry usdc amount, decimal 6
    pub entry_amount: u64,
    /// leverage
    pub leverage: Option<Leverage>,
    /// size, positive means long, negative means short
    pub size: i64,
    /// funding
    pub funding: Option<Funding>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Funding {
    /// all funding
    pub all_time: Option<i64>,
    /// since change
    pub since_change: Option<i64>,
    /// open funding
    pub since_open: Option<i64>,
}

impl Funding {
    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let all_time = find_value(value, "a").and_then(|v| v.as_i64());
        let since_change = find_value(value, "c").and_then(|v| v.as_i64());
        let since_open = find_value(value, "o").and_then(|v| v.as_i64());

        Ok(Self { all_time, since_change, since_open })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Leverage {
    /// (leverage, raw_usd)
    Isolated((u64, i64)),
    /// leverage
    Cross(u64),
}

impl From<Leverage> for crate::types::liquidation::Leverage {
    fn from(val: Leverage) -> Self {
        match val {
            Leverage::Isolated(value) => crate::types::liquidation::Leverage::Isolated {
                value: value.0 as f64,
                raw_usd: value.1 as f64 / 10_i64.pow(USDC_DECIMALS as _) as f64,
            },
            Leverage::Cross(value) => {
                crate::types::liquidation::Leverage::Cross { value: value as f64 }
            }
        }
    }
}

impl Leverage {
    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let c = find_value(value, "C").and_then(|v| v.as_u64());
        match c {
            Some(c) => Ok(Leverage::Cross(c)),
            None => {
                let i = find_value(value, "I").ok_or(anyhow::anyhow!("invalid mode"))?;
                let l = find_value(i, "l")
                    .and_then(|v| v.as_u64())
                    .ok_or(anyhow::anyhow!("invalid isolated leverage"))?;
                let u = find_value(i, "u")
                    .and_then(|v| v.as_i64())
                    .ok_or(anyhow::anyhow!("invalid isolated used_usd"))?;

                Ok(Leverage::Isolated((l, u)))
            }
        }
    }

    pub fn get_leverage(&self) -> u64 {
        match self {
            Leverage::Isolated((l, _)) => *l,
            Leverage::Cross(l) => *l,
        }
    }

    pub fn raw_usd(&self) -> Option<i64> {
        match self {
            Leverage::Isolated((_, u)) => Some(*u),
            Leverage::Cross(_) => None,
        }
    }
}

impl Position {
    pub fn notional(&self, oracle_px: u64) -> i128 {
        self.size as i128 * oracle_px as i128
    }

    pub fn notional_abs(&self, oracle_px: u64) -> u128 {
        self.size.unsigned_abs() as u128 * oracle_px as u128
    }

    pub fn upnl(&self, oracle_px: u64) -> i128 {
        let ntl = self.notional(oracle_px);

        if self.size > 0 {
            // long upnl
            ntl - self.entry_amount as i128
        } else {
            // short upnl
            ntl + self.entry_amount as i128
        }
    }

    /// if sz == 0, it's None
    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Option<Self>> {
        let item = value.as_array().ok_or(anyhow::anyhow!("invalid item"))?;
        let asset_idx = item[0].as_u64().ok_or(anyhow::anyhow!("invalid asset_idx"))?;

        let size = find_value(&item[1], "s").and_then(|v| v.as_i64());
        if item.get(2).is_some() {
            println!("item: {:?}", item);
        }
        if let Some(size) = size {
            let entry_amount = find_value(&item[1], "e")
                .and_then(|v| v.as_u64())
                .ok_or(anyhow::anyhow!("invalid entry_amount"))?;
            let leverage =
                find_value(&item[1], "l").and_then(|v| Leverage::from_rmpv_value(v).ok());
            let funding = find_value(&item[1], "f").and_then(|v| Funding::from_rmpv_value(v).ok());

            return Ok(Some(Self {
                asset_idx,
                margin_table_id: None,
                entry_amount,
                leverage,
                size,
                funding,
            }));
        }

        Ok(None)
    }
}
