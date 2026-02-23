pub mod books;
pub mod meta;
pub mod position;
pub mod spot;
pub mod spot_books;
pub mod spot_meta;
pub mod staking;
pub mod sub_account;
pub mod user;
pub mod vault;

use self::{
    books::PerpsBooks,
    meta::{Meta, PerpMeta},
    spot_books::SpotBooks,
    spot_meta::SpotMeta,
    user::UserStates,
    vault::Vaults,
};
use crate::{
    types::state::{staking::Staking, sub_account::SubAccountTracker},
    utils::find_value,
};

pub struct State {
    pub context: StateCtx,
    pub perp_meta: PerpMeta,
    pub perp_books: PerpsBooks,
    // Spot
    pub spot_meta: SpotMeta,
    pub spot_books: SpotBooks,
    // User
    pub user_states: UserStates,
    // Vault
    pub vaults: Vaults,
    // Staking
    pub c_staking: Staking,
    // Sub Account
    pub sub_account_tracker: SubAccountTracker,
}

impl State {
    pub fn from_rmpv_value(abci_state_rmp: &rmpv::Value) -> anyhow::Result<Self> {
        let exchange =
            find_value(abci_state_rmp, "exchange").ok_or(anyhow::anyhow!("has no exchange"))?;

        // exchange level
        let context = find_value(exchange, "context")
            .and_then(|v| StateCtx::from_rmpv_value(v).ok())
            .ok_or(anyhow::anyhow!("invalid context"))?;
        let all_user_states =
            find_value(exchange, "user_states").ok_or(anyhow::anyhow!("has no user_states"))?;
        let spot_books =
            find_value(exchange, "spot_books").ok_or(anyhow::anyhow!("has no spot_books"))?;
        let vaults = find_value(exchange, "vaults").ok_or(anyhow::anyhow!("has no vaults"))?;
        let vaults = Vaults::from_rmpv_value(vaults)?;
        let c_staking =
            find_value(exchange, "c_staking").ok_or(anyhow::anyhow!("has no c_staking"))?;
        let c_staking = Staking::from_rmpv_value(c_staking)?;

        let sub_account_tracker = find_value(exchange, "sub_account_tracker")
            .and_then(|v| SubAccountTracker::from_rmpv_value(v).ok())
            .ok_or(anyhow::anyhow!("has no sub_account_tracker"))?;

        // spot level
        let spot_clearinghouse = find_value(exchange, "spot_clearinghouse")
            .ok_or(anyhow::anyhow!("has no spot_clearinghouse"))?;
        let spot_meta =
            find_value(spot_clearinghouse, "meta").ok_or(anyhow::anyhow!("has no spot_meta"))?;
        let spot_meta = SpotMeta::from_rmpv_value(spot_meta)?;
        let spot_books = SpotBooks::from_rmpv_value(spot_books)?;

        // perps level
        let perp_dexs_root = find_value(exchange, "perp_dexs")
            .and_then(|v| v.as_array())
            .ok_or(anyhow::anyhow!("has no perp_dexs"))?;

        let mut perp_books = Vec::new();
        let mut meta_by_dex = Vec::new();
        let mut perp_user_states = Vec::new();
        for perp_dex in perp_dexs_root {
            let clearinghouse = find_value(perp_dex, "clearinghouse")
                .ok_or(anyhow::anyhow!("has no clearinghouse"))?;
            let meta = {
                let perps_meta = find_value(clearinghouse, "meta")
                    .ok_or(anyhow::anyhow!("has no perps_meta"))?;
                let perps_oracle = find_value(clearinghouse, "oracle")
                    .ok_or(anyhow::anyhow!("has no perps_oracle"))?;

                Meta::from_rmpv_value(perps_meta, perps_oracle)?
            };
            let dex_name = if let Some(u) = meta.universe.first() {
                match u.name.split_once(":") {
                    Some((s, _)) => s.to_owned(),
                    None => "".to_owned(),
                }
            } else {
                tracing::warn!("perp meta has no universe");
                continue;
            };
            tracing::info!("rmp parse perp meta: {:?}", dex_name);
            meta_by_dex.push((dex_name, meta));

            let user_states = find_value(clearinghouse, "user_states")
                .ok_or(anyhow::anyhow!("has no perps_user_states"))?;
            perp_user_states.push(user_states);

            let books = find_value(perp_dex, "books")
                .and_then(|v| PerpsBooks::from_rmpv_value(v).ok())
                .ok_or(anyhow::anyhow!("has no books"))?;
            perp_books.extend(books.0);
        }

        let perp_meta = PerpMeta { meta_by_dex };

        let user_states = UserStates::from_rmpv_value(
            &perp_user_states,
            spot_clearinghouse,
            all_user_states,
            &c_staking,
            &vaults,
        )?;

        Ok(Self {
            context,
            perp_meta,
            user_states,
            perp_books: PerpsBooks(perp_books),
            spot_meta,
            spot_books,
            vaults,
            c_staking,
            sub_account_tracker,
        })
    }
}

#[derive(Debug, Clone)]
pub struct StateCtx {
    pub height: u64,
    pub initial_height: u64,
    pub time: chrono::NaiveDateTime,
}

impl StateCtx {
    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let height = find_value(value, "height")
            .and_then(|v| v.as_u64())
            .ok_or(anyhow::anyhow!("invalid height"))?;

        let initial_height = find_value(value, "initial_height")
            .and_then(|v| v.as_u64())
            .ok_or(anyhow::anyhow!("invalid initial_height"))?;

        let time_str = find_value(value, "time")
            .and_then(|v| v.as_str())
            .ok_or(anyhow::anyhow!("invalid time"))?;

        let naive_dt = chrono::NaiveDateTime::parse_from_str(time_str, "%Y-%m-%dT%H:%M:%S%.f")?;

        Ok(Self { height, initial_height, time: naive_dt })
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        types::state::{State, StateCtx},
        utils::find_value,
    };
    use std::io::Read;

    #[test]
    fn test_state_ctx_from_rmpv_value() {
        let path = "src/types/samples/hyperliquid_data/abci_state.rmp";

        let mut file = std::fs::File::open(path).unwrap();
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer).unwrap();

        let mut cursor = std::io::Cursor::new(&buffer);
        let value: rmpv::Value = rmpv::decode::read_value(&mut cursor).unwrap();

        let exchange = find_value(&value, "exchange").unwrap();

        let ctx_value = find_value(exchange, "context").unwrap();
        println!("{:#?}", ctx_value);

        let ctx = StateCtx::from_rmpv_value(ctx_value).unwrap();

        println!("{:?}", ctx);
    }

    #[test]
    fn test_state_from_rmpv_value() {
        let path = "/home/ethan/hlnode/hyperliquid_data/abci_state.rmp";

        let mut file = std::fs::File::open(path).unwrap();
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer).unwrap();

        let mut cursor = std::io::Cursor::new(&buffer);
        let value: rmpv::Value = rmpv::decode::read_value(&mut cursor).unwrap();

        let _state = State::from_rmpv_value(&value).unwrap();

        // let file = std::fs::File::create("examples/hip3_meta.json").unwrap();
        // serde_json::to_writer_pretty(file, &state.perp_meta.hip3_meta).unwrap();

        // let hip3_books = &state.hip3_books;
        // let file = std::fs::File::create("examples/hip3_books.json").unwrap();
        // serde_json::to_writer_pretty(file, &hip3_books).unwrap();
    }
}
