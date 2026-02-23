use std::{collections::HashMap, str::FromStr};

use alloy::primitives::Address;
use bigdecimal::{BigDecimal, FromPrimitive};
use satrin_core::provider::hyperliquid::info::response::{
    PerpsMetaAndAssetCtxs, SpotMetaAndAssetCtxs,
};
use serde::{Deserialize, Serialize};

use crate::{
    types::{
        block::{
            fill::NodeFillEvent,
            misc::{LedgerDelta, LedgerUpdate, MiscEvent, MiscEventInner},
        },
        common::{Side, bigdecimal_to_scaled_i64, bigdecimal_to_scaled_u64},
        state::{
            meta::PerpMeta,
            position::{Leverage, Position},
            spot::Spot,
            spot_meta::SpotMeta,
            staking::{StakeToken, Staking},
            vault::Vaults,
        },
    },
    utils::{USDC_DECIMALS, find_value},
};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct UserState {
    /// positions
    pub positions: Vec<Position>,
    /// spot balance
    pub spots: Vec<Spot>,
    /// TODO(ethan): staking hype in wei, wei_decimals = 8
    pub staking: Vec<StakeToken>,
    /// net all deposit = perp + spot + vault
    pub c: i64,
    /// net perps deposits
    pub p: i64,
    /// net vaults deposits
    pub v: i64,
    /// timestamp
    pub t: Option<chrono::NaiveDateTime>,
    /// total raw usd
    pub total_raw_usd: i64,
}

impl UserState {
    pub fn perps_account_value_with_ctx(
        &self,
        ctx: &PerpsMetaAndAssetCtxs,
        perp_meta: &PerpMeta,
    ) -> f64 {
        let mut val = self.total_raw_usd as f64 / 10_f64.powf(USDC_DECIMALS as f64);
        for position in self.positions.iter() {
            // Get perp name from state's perp_meta, then lookup in ctx by name
            let perp_name = match perp_meta.get_perp_name_by_asset_id(position.asset_idx) {
                Some(name) => name,
                None => continue,
            };
            let px = match ctx.get_perp_px_by_name(perp_name) {
                Some(px) => px,
                None => continue,
            };
            let sz_decimals = match ctx.get_perp_sz_decimals_by_name(perp_name) {
                Some(sz_decimals) => sz_decimals,
                None => continue,
            };
            let sz = position.size as f64 / 10_f64.powf(sz_decimals as f64);
            val += px * sz;
        }

        val
    }

    pub fn account_value_with_ctx(
        &self,
        ctx: &PerpsMetaAndAssetCtxs,
        spot_ctx: &SpotMetaAndAssetCtxs,
        perp_meta: &PerpMeta,
    ) -> f64 {
        let perps_account_value = self.perps_account_value_with_ctx(ctx, perp_meta);

        let mut spot_ntls = 0.0;
        for spot in self.spots.iter() {
            let token = match spot_ctx.get_token_by_token_id(spot.token_id) {
                Some(token) => token,
                None => continue,
            };
            let price = if spot.token_id == 0 {
                1.0
            } else {
                let universe = match spot_ctx.get_universe_by_token_id(spot.token_id) {
                    Some(universe) => universe,
                    None => continue,
                };
                spot_ctx.get_px_by_universe_name(&universe.name).unwrap_or(0.0)
            };
            spot_ntls += price * spot.ui_amount(token.wei_decimals);
        }

        perps_account_value + spot_ntls
    }

    pub fn staking_value_with_ctx(&self, spot_ctx: &SpotMetaAndAssetCtxs) -> f64 {
        let mut staking_ntls = 0.0;
        for staking in self.staking.iter() {
            let price = if staking.token == "USDC" {
                1.0
            } else {
                spot_ctx.get_px_by_token_name(&staking.token).unwrap_or(0.0)
            };
            staking_ntls += price * staking.ui_amount();
        }

        staking_ntls
    }

    pub fn total_margin_used(&self, perp_meta: &PerpMeta) -> u128 {
        let mut val = 0;
        for pos in self.positions.iter() {
            match (perp_meta.get_perp_px_by_asset_id(pos.asset_idx), &pos.leverage) {
                (Some(px), Some(Leverage::Cross(l))) => {
                    val += pos.notional_abs(px) / *l as u128;
                }
                _ => continue,
            }
        }

        val
    }

    pub fn total_upnl(&self, perp_meta: &PerpMeta) -> i128 {
        let mut val = 0;
        for pos in self.positions.iter() {
            match (perp_meta.get_perp_px_by_asset_id(pos.asset_idx), &pos.leverage) {
                (Some(px), Some(Leverage::Cross(_))) => {
                    val += pos.upnl(px);
                }
                _ => continue,
            }
        }

        val
    }
}
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct UserStates(HashMap<Address, UserState>);

impl std::ops::Deref for UserStates {
    type Target = HashMap<Address, UserState>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for UserStates {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl UserStates {
    /// all: abci_state[exchange][perp_dexs][0][user_states]
    /// perps: abci_state[exchange][perp_dexs][0][clearinghouse][user_states]
    /// spots: abci_state[exchange][spot_clearinghouse][user_states]
    pub fn from_rmpv_value(
        all_perps: &[&rmpv::Value],
        spots: &rmpv::Value,
        all: &rmpv::Value,
        c_staking: &Staking,
        vaults: &Vaults,
    ) -> anyhow::Result<Self> {
        // 1. handle all
        let all_map = all.as_array().ok_or(anyhow::anyhow!("invalid all"))?;
        let mut user_states = HashMap::with_capacity(all_map.len());
        for item in all_map {
            let item = item.as_array().ok_or(anyhow::anyhow!("invalid item"))?;
            let address = item[0].as_str().ok_or(anyhow::anyhow!("invalid address"))?;
            let address = Address::from_str(address)?;

            let c = find_value(&item[1], "C").and_then(|v| v.as_i64()).unwrap_or(0);
            let p = find_value(&item[1], "P").and_then(|v| v.as_i64()).unwrap_or(0);
            let t = find_value(&item[1], "t").and_then(|v| v.as_str()).and_then(|t| {
                chrono::NaiveDateTime::parse_from_str(t, "%Y-%m-%dT%H:%M:%S%.f").ok()
            });

            let user_state = UserState {
                positions: vec![],
                c,
                p,
                v: 0,
                t,
                total_raw_usd: 0,
                spots: vec![],
                staking: vec![],
            };

            user_states.insert(address, user_state);
        }

        // 2. handle perps
        for perps in all_perps {
            let user_to_states = find_value(perps, "user_to_state")
                .and_then(|v| v.as_array())
                .ok_or(anyhow::anyhow!("invalid user_to_states"))?;

            for item in user_to_states.iter() {
                let item = item.as_array().ok_or(anyhow::anyhow!("invalid item"))?;
                let address = item[0].as_str().ok_or(anyhow::anyhow!("invalid address"))?;

                let address = Address::from_str(address)?;

                let cross_total_raw_usd =
                    find_value(&item[1], "u").and_then(|v| v.as_i64()).unwrap_or(0);
                let positions = find_value(&item[1], "p")
                    .and_then(|p| find_value(p, "p"))
                    .and_then(|p| p.as_array());

                if let Some(positions) = positions {
                    for pos in positions {
                        let position = Position::from_rmpv_value(pos)?;
                        if let Some(position) = position {
                            // handle isolated total_raw_usd
                            if let Some(Leverage::Isolated((_l, u))) = &position.leverage {
                                user_states.get_mut(&address).unwrap().total_raw_usd += *u;
                            }
                            user_states.get_mut(&address).unwrap().positions.push(position);
                        }
                    }
                }

                user_states.get_mut(&address).unwrap().total_raw_usd += cross_total_raw_usd;
            }
        }

        // 3. handle spots
        let user_to_spots_state = find_value(spots, "user_states")
            .and_then(|v| v.as_array())
            .ok_or(anyhow::anyhow!("invalid user_to_spots_state"))?;

        for item in user_to_spots_state {
            let item = item.as_array().ok_or(anyhow::anyhow!("invalid item"))?;
            let address = item[0].as_str().ok_or(anyhow::anyhow!("invalid address"))?;
            let address = Address::from_str(address)?;

            let spots = find_value(&item[1], "b").and_then(|s| s.as_array());

            if let Some(spots) = spots {
                for spot in spots {
                    let spot = Spot::from_rmpv_value(spot)?;

                    user_states.entry(address).or_default().spots.push(spot);
                }
            }
        }

        // 4. handle staking
        for (address, user_state) in user_states.iter_mut() {
            // Now only support HYPE
            user_state.staking.push(StakeToken::from_staking(address, c_staking));
        }

        // 5. handle vaults
        for (_, vault) in vaults.iter() {
            for (user_addr, vault_user_state) in vault.user_states.iter() {
                if let Some(user_state) = user_states.get_mut(user_addr) {
                    user_state.v += vault_user_state.net_ledger_change / 10_i64.pow(4);
                }
            }
        }

        Ok(Self(user_states))
    }

    pub fn apply_node_fills(
        &mut self,
        node_fills: &NodeFillEvent,
        perp_meta: &PerpMeta,
        spot_meta: &SpotMeta,
    ) -> anyhow::Result<()> {
        let (address, event) = node_fills;
        let address = Address::from_str(address)?;
        let user_state = match self.get_mut(&address) {
            Some(user_state) => user_state,
            None => return Ok(()),
        };

        let coin = &event.coin;

        // spot
        if coin.starts_with("@") || coin == "PURR/USDC" {
            let spot_idx = match spot_meta.get_token_id_by_universe_name(coin.as_str()) {
                Some(spot_idx) => spot_idx,
                None => {
                    tracing::warn!("spot_idx not found for {}", coin);
                    return Ok(());
                }
            };
            let wei_decimals = spot_meta.get_spot_wei_decimals_by_token_id(spot_idx as usize);
            let sz_amount = bigdecimal_to_scaled_u64(&event.sz, wei_decimals)?; // = 73
            let amount_in_usdc =
                bigdecimal_to_scaled_u64(&(event.px.clone() * event.sz.clone()), 8)?; //

            match user_state.spots.iter_mut().find(|s| s.token_id == spot_idx) {
                Some(user_spot) => {
                    // update spot
                    match event.side {
                        Side::Bid => {
                            user_spot.balance =
                                user_spot.balance.checked_add(sz_amount).ok_or(anyhow::anyhow!(
                                    "nodefill spot add overflow {}, {}",
                                    event.sz,
                                    user_spot.balance
                                ))?;
                        }
                        Side::Ask => {
                            user_spot.balance =
                                user_spot.balance.checked_sub(sz_amount).unwrap_or_else(|| {
                                    tracing::warn!(
                                        "nodefill spot sub overflow {:?}, {:?}",
                                        event,
                                        user_spot
                                    );
                                    0
                                });
                        }
                    }
                }
                None => {
                    // add spot
                    match event.side {
                        Side::Bid => {
                            user_state.spots.push(Spot {
                                token_id: spot_idx,
                                balance: sz_amount,
                                hold: 0,
                                entry_ntl: None,
                            });
                        }
                        Side::Ask => {
                            tracing::warn!(
                                "You need to have a spot before placing a sell order {:?}, {:?}, {:?}",
                                address,
                                event,
                                user_state
                            );
                        }
                    }
                }
            };

            // update usdc balance
            if let Some(spot) = user_state.spots.iter_mut().find(|s| s.token_id == 0) {
                match event.side {
                    Side::Bid => {
                        spot.balance =
                            spot.balance.checked_sub(amount_in_usdc).unwrap_or_else(|| {
                                tracing::warn!(
                                    "nodefill spot sub overflow {:?}, {:?}",
                                    event,
                                    spot
                                );
                                0
                            });
                    }
                    Side::Ask => {
                        spot.balance = spot.balance.checked_add(amount_in_usdc).ok_or(
                            anyhow::anyhow!("nodefill spot add overflow {:?}, {:?}", event, spot),
                        )?;
                    }
                }
            }
        } else {
            // perps
            let asset_id = match perp_meta.get_perp_asset_id(coin.as_str()) {
                Some(perp_idx) => perp_idx,
                None => {
                    tracing::warn!("perp_idx not found for {}", coin);
                    return Ok(());
                }
            };
            let sz_decimals = perp_meta
                .get_perp_sz_decimals_by_asset_id(asset_id)
                .ok_or(anyhow::anyhow!("sz_decimals not found for {}", coin))?;
            let sz_amount = bigdecimal_to_scaled_i64(&event.sz, sz_decimals as u8)?;
            let delta = sz_amount * if event.side == Side::Bid { 1 } else { -1 };
            let delta_in_usdc = (&event.px * &event.sz) - &event.fee;
            let delta_in_usdc = bigdecimal_to_scaled_i64(&delta_in_usdc, 6)?;

            match user_state.positions.iter_mut().find(|p| p.asset_idx == asset_id) {
                Some(user_position) => {
                    // update position
                    user_position.size =
                        user_position.size.checked_add(delta).ok_or(anyhow::anyhow!(
                            "nodefill perps add overflow {}, {}",
                            delta,
                            user_position.size
                        ))?;
                }
                None => {
                    // add position
                    user_state.positions.push(Position {
                        asset_idx: asset_id,
                        size: delta,
                        leverage: None,
                        entry_amount: 0,
                        funding: None,
                        margin_table_id: None,
                    });
                }
            };

            // update total_raw_usd
            if event.side == Side::Bid {
                user_state.total_raw_usd -= delta_in_usdc;
            } else {
                user_state.total_raw_usd += delta_in_usdc;
            }
        }

        Ok(())
    }

    pub fn apply_misc_events(
        &mut self,
        misc_event: &MiscEvent,
        spot_meta: &SpotMeta,
    ) -> anyhow::Result<()> {
        let MiscEvent { inner, .. } = misc_event;

        if let MiscEventInner::LedgerUpdate(ledger_update) = inner {
            let LedgerUpdate { delta, users } = ledger_update;
            match delta {
                LedgerDelta::SpotTransfer(spot_transfer) => {
                    // update spot balance
                    let (spot_idx, spot) =
                        match spot_meta.get_token_by_token_name(&spot_transfer.token) {
                            Some(result) => result,
                            None => return Ok(()),
                        };

                    let sz_decimals = spot.sz_decimals;
                    let from = &spot_transfer.user;
                    let to = &spot_transfer.destination;
                    let from_user = Address::from_str(from)?;
                    let to_user = Address::from_str(to)?;
                    let amount_bd = BigDecimal::from_f64(spot_transfer.amount)
                        .ok_or(anyhow::anyhow!("invalid spot transfer amount"))?;
                    let delta = bigdecimal_to_scaled_u64(&amount_bd, sz_decimals)?;
                    let usdc_value = (spot_transfer.usdc_value * 100.0) as i64;

                    // 1. update from user state
                    if let Some(from_user_state) = self.get_mut(&from_user) {
                        if let Some(spot) =
                            from_user_state.spots.iter_mut().find(|s| s.token_id == spot_idx)
                        {
                            spot.balance = spot.balance.checked_sub(delta).unwrap_or_else(|| {
                                tracing::warn!(
                                    "spot transfer sub overflow {:?}, {:?}",
                                    spot_transfer,
                                    spot
                                );
                                0
                            });
                        };
                        from_user_state.c =
                            from_user_state.c.checked_sub(usdc_value).unwrap_or_else(|| {
                                tracing::warn!(
                                    "spot transfer sub overflow {:?}, {:?}",
                                    spot_transfer,
                                    from_user_state
                                );
                                0
                            });
                    };

                    // 2. update to user state
                    if let Some(to_user_state) = self.get_mut(&to_user) {
                        match to_user_state.spots.iter_mut().find(|s| s.token_id == spot_idx) {
                            Some(spot) => {
                                spot.balance =
                                    spot.balance.checked_add(delta).ok_or(anyhow::anyhow!(
                                        "spot transfer add overflow {}, {}",
                                        spot_transfer.amount,
                                        spot.balance
                                    ))?;
                            }
                            None => {
                                to_user_state.spots.push(Spot {
                                    token_id: spot_idx,
                                    balance: delta,
                                    hold: 0,
                                    entry_ntl: None,
                                });
                            }
                        }
                        to_user_state.c =
                            to_user_state.c.checked_add(usdc_value).ok_or(anyhow::anyhow!(
                                "spot transfer add overflow {}, {}",
                                delta,
                                to_user_state.c
                            ))?;
                    };
                }
                LedgerDelta::Deposit(deposit) => {
                    let user = users.first().ok_or(anyhow::anyhow!("user not found"))?;
                    let user = Address::from_str(user)?;
                    let user_state = match self.get_mut(&user) {
                        Some(user_state) => user_state,
                        None => return Ok(()),
                    };
                    let delta_in_net = (deposit.usdc * 100.0) as i64;
                    let delta_in_usdc = (deposit.usdc * 10.0_f64.powi(USDC_DECIMALS as i32)) as i64;
                    user_state.c = user_state.c.checked_add(delta_in_net).ok_or(
                        anyhow::anyhow!("deposit add overflow {}, {}", delta_in_net, user_state.c),
                    )?;
                    user_state.p = user_state.p.checked_add(delta_in_net).ok_or(
                        anyhow::anyhow!("deposit add overflow {}, {}", delta_in_net, user_state.p),
                    )?;
                    user_state.total_raw_usd += delta_in_usdc;
                }
                LedgerDelta::Withdraw(withdrawal) => {
                    let user = users.first().ok_or(anyhow::anyhow!("user not found"))?;
                    let user = Address::from_str(user)?;
                    let user_state = match self.get_mut(&user) {
                        Some(user_state) => user_state,
                        None => return Ok(()),
                    };
                    let delta_in_net = (withdrawal.usdc * 100.0) as i64;
                    let delta_in_usdc =
                        (withdrawal.usdc * 10.0_f64.powi(USDC_DECIMALS as i32)) as i64;
                    user_state.c = user_state.c.checked_sub(delta_in_net).ok_or(
                        anyhow::anyhow!("withdraw sub overflow {}, {}", delta_in_net, user_state.c),
                    )?;
                    user_state.p = user_state.p.checked_sub(delta_in_net).ok_or(
                        anyhow::anyhow!("withdraw sub overflow {}, {}", delta_in_net, user_state.p),
                    )?;
                    user_state.total_raw_usd -= delta_in_usdc;
                }
                LedgerDelta::InternalTransfer(internal_transfer) => {
                    let from = &internal_transfer.user;
                    let to = &internal_transfer.destination;
                    let from_user = Address::from_str(from)?;
                    let to_user = Address::from_str(to)?;

                    let delta_in_net = (internal_transfer.usdc * 100.0) as i64;
                    let delta_in_usdc =
                        (internal_transfer.usdc * 10.0_f64.powi(USDC_DECIMALS as i32)) as i64;
                    if let Some(from_user_state) = self.get_mut(&from_user) {
                        from_user_state.c =
                            from_user_state.c.checked_sub(delta_in_net).ok_or(anyhow::anyhow!(
                                "internal transfer sub overflow {}, {}",
                                delta_in_net,
                                from_user_state.c
                            ))?;
                        from_user_state.p =
                            from_user_state.p.checked_sub(delta_in_net).ok_or(anyhow::anyhow!(
                                "internal transfer sub overflow {}, {}",
                                delta_in_net,
                                from_user_state.p
                            ))?;
                        from_user_state.total_raw_usd -= delta_in_usdc;
                    };
                    if let Some(to_user_state) = self.get_mut(&to_user) {
                        to_user_state.c =
                            to_user_state.c.checked_add(delta_in_net).ok_or(anyhow::anyhow!(
                                "internal transfer add overflow {}, {}",
                                delta_in_net,
                                to_user_state.c
                            ))?;
                        to_user_state.p =
                            to_user_state.p.checked_add(delta_in_net).ok_or(anyhow::anyhow!(
                                "internal transfer add overflow {}, {}",
                                delta_in_net,
                                to_user_state.p
                            ))?;
                        to_user_state.total_raw_usd += delta_in_usdc;
                    };
                }
                LedgerDelta::AccountClassTransfer(account_class_transfer) => {
                    let user = users.first().ok_or(anyhow::anyhow!("user not found"))?;
                    let user = Address::from_str(user)?;
                    let user_state = match self.get_mut(&user) {
                        Some(user_state) => user_state,
                        None => return Ok(()),
                    };
                    let delta_in_net = (account_class_transfer.usdc * 100.0) as i64;
                    let delta_in_usdc =
                        (account_class_transfer.usdc * 10.0_f64.powi(USDC_DECIMALS as i32)) as i64;
                    let delta_in_spot_usdc = delta_in_usdc * 100;
                    if account_class_transfer.to_perp {
                        user_state.p =
                            user_state.p.checked_add(delta_in_net).ok_or(anyhow::anyhow!(
                                "account class transfer add overflow {}, {}",
                                delta_in_net,
                                user_state.p
                            ))?;
                        user_state.total_raw_usd += delta_in_usdc;

                        // spot balance
                        if let Some(spot) = user_state.spots.iter_mut().find(|s| s.token_id == 0) {
                            spot.balance = spot
                                .balance
                                .checked_sub(delta_in_spot_usdc as u64)
                                .ok_or(anyhow::anyhow!(
                                    "account class transfer spot balance sub overflow {}, {}",
                                    spot.balance,
                                    delta_in_spot_usdc
                                ))
                                .unwrap_or(0);
                        }
                    } else {
                        user_state.p =
                            user_state.p.checked_sub(delta_in_net).ok_or(anyhow::anyhow!(
                                "account class transfer sub overflow {}, {}",
                                delta_in_net,
                                user_state.p
                            ))?;
                        user_state.total_raw_usd -= delta_in_usdc;

                        // spot balance
                        match user_state.spots.iter_mut().find(|s| s.token_id == 0) {
                            Some(spot) => {
                                spot.balance = spot
                                    .balance
                                    .checked_add(delta_in_spot_usdc as u64)
                                    .ok_or(anyhow::anyhow!(
                                        "account class transfer spot balance add overflow {}, {}",
                                        spot.balance,
                                        delta_in_spot_usdc
                                    ))?;
                            }
                            None => {
                                user_state.spots.push(Spot {
                                    token_id: 0,
                                    balance: delta_in_spot_usdc as u64,
                                    hold: 0,
                                    entry_ntl: None,
                                });
                            }
                        }
                    }
                }
                LedgerDelta::RewardsClaim(rewards_claim) => {
                    tracing::warn!("Rewards claim not supported {:?}", rewards_claim);
                    return Ok(());
                }
                LedgerDelta::Liquidation(liquidation) => {
                    tracing::warn!("Liquidation not supported {:?}", liquidation);
                    return Ok(());
                }
                LedgerDelta::VaultDeposit(vault_deposit) => {
                    // Vault deposit - funds transferred from user to vault
                    let user = users.first().ok_or(anyhow::anyhow!("user not found"))?;
                    let user_addr = Address::from_str(user)?;
                    let vault_addr = Address::from_str(&vault_deposit.vault)?;
                    let delta_in_net = (vault_deposit.usdc * 100.0) as i64;
                    let delta_in_usdc =
                        (vault_deposit.usdc * 10.0_f64.powi(USDC_DECIMALS as i32)) as i64;

                    // Update user state - decrease balance (money goes to vault)
                    if let Some(user_state) = self.get_mut(&user_addr) {
                        user_state.p =
                            user_state.p.checked_sub(delta_in_net).ok_or(anyhow::anyhow!(
                                "vault deposit user sub overflow {}, {}",
                                delta_in_net,
                                user_state.p
                            ))?;
                        user_state.v =
                            user_state.v.checked_add(delta_in_net).ok_or(anyhow::anyhow!(
                                "vault deposit user sub overflow {}, {}",
                                delta_in_net,
                                user_state.v
                            ))?;
                        user_state.total_raw_usd -= delta_in_usdc;
                    }

                    // Update vault state - increase balance (receives money from user)
                    let vault_state = self.entry(vault_addr).or_default();
                    vault_state.c =
                        vault_state.c.checked_add(delta_in_net).ok_or(anyhow::anyhow!(
                            "vault deposit vault add overflow {}, {}",
                            delta_in_net,
                            vault_state.c
                        ))?;
                    vault_state.p =
                        vault_state.p.checked_add(delta_in_net).ok_or(anyhow::anyhow!(
                            "vault deposit vault add overflow {}, {}",
                            delta_in_net,
                            vault_state.p
                        ))?;
                    vault_state.total_raw_usd += delta_in_usdc;
                }
                LedgerDelta::VaultWithdraw(vault_withdraw) => {
                    // Vault withdraw - user receives funds from vault
                    let user_addr = Address::from_str(&vault_withdraw.user)?;
                    let vault_addr = Address::from_str(&vault_withdraw.vault)?;

                    // User receives net_withdrawn_usd from vault
                    let user_delta_in_net = (vault_withdraw.net_withdrawn_usd * 100.0) as i64;
                    let user_delta_in_usdc = (vault_withdraw.net_withdrawn_usd *
                        10.0_f64.powi(USDC_DECIMALS as i32))
                        as i64;
                    // Vault pays requested_usd + commission + closing_cost
                    let vault_delta_in_net = ((vault_withdraw.requested_usd +
                        vault_withdraw.commission +
                        vault_withdraw.closing_cost) *
                        100.0) as i64;
                    let vault_delta_in_usdc = ((vault_withdraw.requested_usd +
                        vault_withdraw.commission +
                        vault_withdraw.closing_cost) *
                        10.0_f64.powi(USDC_DECIMALS as i32))
                        as i64;

                    // Update user state - increase balance (receives money from vault)
                    if let Some(user_state) = self.get_mut(&user_addr) {
                        user_state.p =
                            user_state.p.checked_add(user_delta_in_net).ok_or(anyhow::anyhow!(
                                "vault withdraw user add overflow {}, {}",
                                user_delta_in_net,
                                user_state.p
                            ))?;
                        user_state.v =
                            user_state.v.checked_sub(user_delta_in_net).ok_or(anyhow::anyhow!(
                                "vault withdraw user sub overflow {}, {}",
                                user_delta_in_net,
                                user_state.v
                            ))?;
                        user_state.total_raw_usd += user_delta_in_usdc;
                    }

                    // Update vault state - decrease balance (pays money to user)
                    if let Some(vault_state) = self.get_mut(&vault_addr) {
                        vault_state.c = vault_state.c.checked_sub(vault_delta_in_net).ok_or(
                            anyhow::anyhow!(
                                "vault withdraw vault sub overflow {}, {}",
                                vault_delta_in_net,
                                vault_state.c
                            ),
                        )?;
                        vault_state.p = vault_state.p.checked_sub(vault_delta_in_net).ok_or(
                            anyhow::anyhow!(
                                "vault withdraw vault sub overflow {}, {}",
                                vault_delta_in_net,
                                vault_state.p
                            ),
                        )?;
                        vault_state.total_raw_usd -= vault_delta_in_usdc;
                    }
                }
                LedgerDelta::SubAccountTransfer(sub_account_transfer) => {
                    // Sub-account transfer - similar to internal transfer but between sub-accounts
                    let from = &sub_account_transfer.user;
                    let to = &sub_account_transfer.destination;

                    let from_user = Address::from_str(from)?;
                    let to_user = Address::from_str(to)?;
                    let delta_in_net = (sub_account_transfer.usdc * 100.0) as i64;
                    let delta_in_usdc =
                        (sub_account_transfer.usdc * 10.0_f64.powi(USDC_DECIMALS as i32)) as i64;

                    // Decrease from user's balance
                    if let Some(from_user_state) = self.get_mut(&from_user) {
                        from_user_state.c =
                            from_user_state.c.checked_sub(delta_in_net).ok_or(anyhow::anyhow!(
                                "sub account transfer sub overflow {}, {}",
                                delta_in_net,
                                from_user_state.c
                            ))?;
                        from_user_state.p =
                            from_user_state.p.checked_sub(delta_in_net).ok_or(anyhow::anyhow!(
                                "sub account transfer sub overflow {}, {}",
                                delta_in_net,
                                from_user_state.p
                            ))?;
                        from_user_state.total_raw_usd -= delta_in_usdc;
                    };

                    // Increase to user's balance
                    if let Some(to_user_state) = self.get_mut(&to_user) {
                        to_user_state.c =
                            to_user_state.c.checked_add(delta_in_net).ok_or(anyhow::anyhow!(
                                "sub account transfer add overflow {}, {}",
                                delta_in_net,
                                to_user_state.c
                            ))?;
                        to_user_state.p =
                            to_user_state.p.checked_add(delta_in_net).ok_or(anyhow::anyhow!(
                                "sub account transfer add overflow {}, {}",
                                delta_in_net,
                                to_user_state.p
                            ))?;
                        to_user_state.total_raw_usd += delta_in_usdc;
                    };
                }
                LedgerDelta::VaultCreate(vault_create) => {
                    // Vault creation - user pays to create vault, vault receives initial funds
                    let user = users.first().ok_or(anyhow::anyhow!("user not found"))?;
                    let user_addr = Address::from_str(user)?;
                    let vault_addr = Address::from_str(&vault_create.vault)?;

                    // User pays both the initial amount and fee
                    let user_delta_in_net = ((vault_create.usdc + vault_create.fee) * 100.0) as i64;
                    let user_delta_in_usdc = ((vault_create.usdc + vault_create.fee) *
                        10.0_f64.powi(USDC_DECIMALS as i32))
                        as i64;
                    // Vault receives the initial amount (not the fee)
                    let vault_delta_in_net = (vault_create.usdc * 100.0) as i64;
                    let vault_delta_in_usdc =
                        (vault_create.usdc * 10.0_f64.powi(USDC_DECIMALS as i32)) as i64;

                    // Update user state - decrease balance (pays for vault creation)
                    if let Some(user_state) = self.get_mut(&user_addr) {
                        user_state.c =
                            user_state.c.checked_sub(user_delta_in_net).ok_or(anyhow::anyhow!(
                                "vault create user sub overflow {}, {}",
                                user_delta_in_net,
                                user_state.c
                            ))?;
                        user_state.p =
                            user_state.p.checked_sub(user_delta_in_net).ok_or(anyhow::anyhow!(
                                "vault create user sub overflow {}, {}",
                                user_delta_in_net,
                                user_state.p
                            ))?;
                        user_state.total_raw_usd -= user_delta_in_usdc;
                    }

                    // Update vault state - increase balance (receives initial funds)
                    let vault_state = self.entry(vault_addr).or_default();
                    vault_state.c =
                        vault_state.c.checked_add(vault_delta_in_net).ok_or(anyhow::anyhow!(
                            "vault create vault add overflow {}, {}",
                            vault_delta_in_net,
                            vault_state.c
                        ))?;
                    vault_state.p =
                        vault_state.p.checked_add(vault_delta_in_net).ok_or(anyhow::anyhow!(
                            "vault create vault add overflow {}, {}",
                            vault_delta_in_net,
                            vault_state.p
                        ))?;
                    vault_state.total_raw_usd += vault_delta_in_usdc;
                }
                LedgerDelta::CStakingTransfer(c_staking_transfer) => {
                    let user = users.first().ok_or(anyhow::anyhow!("user not found"))?;
                    let user = Address::from_str(user)?;
                    let user_state = match self.get_mut(&user) {
                        Some(user_state) => user_state,
                        None => return Ok(()),
                    };
                    let (spot_idx, token) = spot_meta
                        .tokens
                        .iter()
                        .enumerate()
                        .find(|(_, t)| t.name == c_staking_transfer.token)
                        .ok_or(anyhow::anyhow!("token not found"))?;
                    let wei_decimals = token.wei_decimals;
                    let sz_decimals = token.sz_decimals;
                    let amount_bd = BigDecimal::from_f64(c_staking_transfer.amount)
                        .ok_or(anyhow::anyhow!("invalid c_staking_transfer amount"))?;
                    let amount = bigdecimal_to_scaled_u64(&amount_bd, wei_decimals)?;

                    if c_staking_transfer.is_deposit {
                        if let Some(spot) =
                            user_state.spots.iter_mut().find(|s| s.token_id == spot_idx as u64)
                        {
                            spot.balance = spot
                                .balance
                                .checked_sub(amount)
                                .ok_or(anyhow::anyhow!(
                                    "c staking transfer sub overflow {}, {}",
                                    amount,
                                    spot.balance
                                ))
                                .unwrap_or(0);
                        }

                        match user_state.staking.iter_mut().find(|s| s.token == token.name) {
                            Some(staking) => {
                                staking.amount =
                                    staking.amount.checked_add(amount).ok_or(anyhow::anyhow!(
                                        "c staking transfer add overflow {}, {}",
                                        amount,
                                        staking.amount
                                    ))?;
                            }
                            None => {
                                user_state.staking.push(StakeToken {
                                    token: token.name.clone(),
                                    amount,
                                    delegated_amounts: vec![],
                                    wei_decimals,
                                    sz_decimals,
                                });
                            }
                        }
                    } else {
                        match user_state.spots.iter_mut().find(|s| s.token_id == spot_idx as u64) {
                            Some(spot) => {
                                spot.balance =
                                    spot.balance.checked_add(amount).ok_or(anyhow::anyhow!(
                                        "c staking transfer add overflow {}, {}",
                                        amount,
                                        spot.balance
                                    ))?;
                            }
                            None => {
                                user_state.spots.push(Spot {
                                    token_id: spot_idx as u64,
                                    balance: amount,
                                    hold: 0,
                                    entry_ntl: None,
                                });
                            }
                        }

                        if let Some(staking) =
                            user_state.staking.iter_mut().find(|s| s.token == token.name)
                        {
                            staking.amount = staking
                                .amount
                                .checked_sub(amount)
                                .ok_or(anyhow::anyhow!(
                                    "c staking transfer sub overflow {}, {}",
                                    amount,
                                    staking.amount
                                ))
                                .unwrap_or(0);
                        }
                    }
                }
                _ => {
                    // LedgerDelta::VaultDistribution(vault_distribution) => {}
                    // LedgerDelta::PerpDexClassTransfer(perp_dex_class_transfer) => {}
                    // LedgerDelta::VaultLeaderCommission(vault_leader_commission) => {}
                    // LedgerDelta::AccountActivationGas(account_activation_gas) => {}
                    // LedgerDelta::DeployGasAuction(deploy_gas_auction) => {}
                    // LedgerDelta::SpotGenesis(spot_genesis) => {}
                }
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{io::Read, str::FromStr};

    use alloy::primitives::Address;
    use satrin_core::provider::hyperliquid::{
        HttpClient,
        info::request::{PerpsMetaAndAssetCtxsRequest, SpotMetaAndAssetCtxsRequest},
    };

    use crate::{types::state::State, utils::find_value};

    fn get_hypercore_client() -> HttpClient {
        satrin_core::provider::hyperliquid::HttpClient::mainnet()
    }

    #[tokio::test]
    async fn test_user_states_from_rmpv_value() {
        dotenv::dotenv().ok();
        let path = "/home/ethan/hlnode/hyperliquid_data/abci_state.rmp";
        //0xd2075830d96b6fe8d41d1620c38106c8c29e4b84
        let mut file = std::fs::File::open(path).unwrap();
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer).unwrap();

        let mut cursor = std::io::Cursor::new(&buffer);
        let value: rmpv::Value = rmpv::decode::read_value(&mut cursor).unwrap();

        let state = State::from_rmpv_value(&value).unwrap();

        let user_states = &state.user_states;

        let us = user_states
            .get(&Address::from_str("0x5843f7fc418d2c785a5fdce50a4271355e94891e").unwrap())
            .unwrap();
        println!("us: {:?}", us);

        // let client = get_hypercore_client();
        // let spot_ctx = client.info(SpotMetaAndAssetCtxsRequest).await.unwrap();
        // let ctx = client.info(PerpsMetaAndAssetCtxsRequest).await.unwrap();

        // let write_file = std::fs::File::create("examples/user_states.json").unwrap();
        // serde_json::to_writer_pretty(write_file, &user_states).unwrap();
    }

    #[test]
    fn test_user_states_from_rmpv_value_2() {
        let path = "/home/ethan/hlnode/hyperliquid_data/abci_state.rmp";
        let mut file = std::fs::File::open(path).unwrap();
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer).unwrap();

        let mut cursor = std::io::Cursor::new(&buffer);
        let value: rmpv::Value = rmpv::decode::read_value(&mut cursor).unwrap();

        let exchange = find_value(&value, "exchange").unwrap();
        let perp_dexs = &find_value(exchange, "perp_dexs").and_then(|v| v.as_array()).unwrap()[0];
        let clearinghouse = find_value(perp_dexs, "clearinghouse").unwrap();
        let _spot_clearinghouse = find_value(exchange, "spot_clearinghouse").unwrap();

        let _all = find_value(exchange, "user_states").unwrap();
        let perps = find_value(clearinghouse, "user_states").unwrap();

        for (k, v) in perps.as_map().unwrap() {
            let serde_value: serde_json::Value = serde_json::from_str(&v.to_string()).unwrap();

            let write_file =
                std::fs::File::create(format!("examples/userstates/{}.json", k)).unwrap();
            serde_json::to_writer_pretty(write_file, &serde_value).unwrap();
        }
    }

    #[tokio::test]
    async fn test_user_state_account_values() {
        dotenv::dotenv().ok();
        let path = "src/types/samples/hyperliquid_data/abci_state.rmp";

        let mut file = std::fs::File::open(path).unwrap();
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer).unwrap();

        let mut cursor = std::io::Cursor::new(&buffer);
        let value: rmpv::Value = rmpv::decode::read_value(&mut cursor).unwrap();

        let state = State::from_rmpv_value(&value).unwrap();
        let _user = Address::from_str("0xc1764d4d7dcf3fcf5799ee83eb78c56a73fd229e").unwrap();

        let mut account_values = Vec::new();

        let client = get_hypercore_client();
        let spot_ctx = client.info(SpotMetaAndAssetCtxsRequest).await.unwrap();
        let ctx = client.info(PerpsMetaAndAssetCtxsRequest).await.unwrap();
        for (address, user_state) in state.user_states.iter() {
            let account_value =
                user_state.account_value_with_ctx(&ctx, &spot_ctx, &state.perp_meta);
            account_values.push((address, account_value));
        }

        // descending order
        account_values.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap());

        let write_file = std::fs::File::create("src/types/samples/account_values.json").unwrap();
        serde_json::to_writer_pretty(write_file, &account_values).unwrap();
    }

    #[tokio::test]
    async fn test_user_state_perps_account_values() {
        dotenv::dotenv().ok();
        let path = "src/types/samples/hyperliquid_data/abci_state.rmp";

        let mut file = std::fs::File::open(path).unwrap();
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer).unwrap();

        let mut cursor = std::io::Cursor::new(&buffer);
        let value: rmpv::Value = rmpv::decode::read_value(&mut cursor).unwrap();

        let state = State::from_rmpv_value(&value).unwrap();

        let mut account_values = Vec::new();

        let client = get_hypercore_client();
        let ctx = client.info(PerpsMetaAndAssetCtxsRequest).await.unwrap();
        for (address, user_state) in state.user_states.iter() {
            let perps_account_value =
                user_state.perps_account_value_with_ctx(&ctx, &state.perp_meta);
            account_values.push((address, perps_account_value));
        }

        println!("account_values: {:?}", account_values.len());

        // descending order
        account_values.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap());

        let write_file =
            std::fs::File::create("src/types/samples/perps_account_values.json").unwrap();
        serde_json::to_writer_pretty(write_file, &account_values).unwrap();
    }

    #[tokio::test]
    async fn test_user_state_account_value() {
        dotenv::dotenv().ok();
        let path = "src/types/samples/hyperliquid_data/abci_state.rmp";

        let mut file = std::fs::File::open(path).unwrap();
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer).unwrap();

        let mut cursor = std::io::Cursor::new(&buffer);
        let value: rmpv::Value = rmpv::decode::read_value(&mut cursor).unwrap();

        let state = State::from_rmpv_value(&value).unwrap();
        let user = Address::from_str("0xa2ce501d9c0c5e23d34272f84402cfb7835b3126").unwrap();

        let user_state = state.user_states.get(&user).unwrap();
        let client = get_hypercore_client();
        let spot_ctx = client.info(SpotMetaAndAssetCtxsRequest).await.unwrap();
        let ctx = client.info(PerpsMetaAndAssetCtxsRequest).await.unwrap();
        let perps_account_value = user_state.perps_account_value_with_ctx(&ctx, &state.perp_meta);
        let account_value = user_state.account_value_with_ctx(&ctx, &spot_ctx, &state.perp_meta);
        println!("account_value: {}", account_value);
        println!("perps_account_value: {}", perps_account_value);
    }

    #[test]
    fn test_user_spot_balance() {
        let path = "/hl-home/hl/hyperliquid_data/abci_state.rmp";

        let mut file = std::fs::File::open(path).unwrap();
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer).unwrap();

        let mut cursor = std::io::Cursor::new(&buffer);
        let value: rmpv::Value = rmpv::decode::read_value(&mut cursor).unwrap();

        let state = State::from_rmpv_value(&value).unwrap();
        let user = Address::from_str("0x162cc7c861ebd0c06b3d72319201150482518185").unwrap();

        let user_state = state.user_states.get(&user).unwrap();
        for spot in user_state.spots.iter() {
            println!("spot: {:?}", spot);
        }
    }
}
