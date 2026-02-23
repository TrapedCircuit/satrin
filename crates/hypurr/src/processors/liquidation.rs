use crate::{
    global_ctxs::get_both_ctxs,
    parsers::AsyncRx,
    processors::{Processor, ProcessorBuilder},
    types::{
        liquidation::LiquidationUtils,
        state::{State, position::Leverage},
    },
    utils::{USDC_DECIMALS, get_redis},
};
use alloy::primitives::Address;
use satrin_core::{
    schema::{network::hyperliquid::Hyperliquid, perps::liquidation::PerpLiquidations},
    types::Exchange,
};
use std::{collections::HashMap, sync::Arc};
use tokio_util::sync::CancellationToken;

pub struct LiquidationProcessor {
    rx: AsyncRx<Arc<State>>,
    cancel: CancellationToken,
}

impl Processor for LiquidationProcessor {
    async fn run(mut self) -> anyhow::Result<()> {
        tracing::info!("Liquidation processor starting");

        loop {
            tokio::select! {
                state = self.rx.recv() => {
                    let state = match state {
                        Some(state) => state,
                        None => {
                            return Err(anyhow::anyhow!("state channel disconnected"));
                        }
                    };
                    let perp_liquidations = match Self::handle(state).await {
                        Ok(perp_liquidations) => perp_liquidations,
                        Err(e) => {
                            tracing::error!("Error processing liquidation: {}", e);
                            continue;
                        }
                    };

                    tokio::spawn(async move { Self::persist(perp_liquidations).await });
                }
                _ = self.cancel.cancelled() => {
                    tracing::info!("Liquidation processor cancelled");
                    return Ok(());
                }
            }
        }
    }

    fn name() -> &'static str {
        "liquidation"
    }

    async fn build(builder: &ProcessorBuilder) -> Self {
        let rx = builder.parsers.state.subscribe(Self::name()).await;
        Self::new(rx, builder.cancel.clone())
    }
}

impl LiquidationProcessor {
    pub fn new(rx: AsyncRx<Arc<State>>, cancel: CancellationToken) -> Self {
        Self { rx, cancel }
    }

    async fn handle(state: Arc<State>) -> anyhow::Result<Vec<PerpLiquidations>> {
        let mut liquidations_by_perp: HashMap<String, HashMap<Address, (String, f64)>> =
            HashMap::new();
        let current_time = chrono::Utc::now().timestamp_millis();

        let (ctx, _) = get_both_ctxs().await;

        // Iterate through all user states and their positions
        for (user_addr, user_state) in state.user_states.iter() {
            let meta = &state.perp_meta;
            let account_value = user_state.perps_account_value_with_ctx(&ctx, meta);

            // Calculate total cross maintenance margin used for all positions (for Cross Margin)
            let total_cross_maintenance_margin_used: f64 = user_state
                .positions
                .iter()
                .filter_map(|pos| {
                    let sz_decimals = meta.get_perp_sz_decimals_by_asset_id(pos.asset_idx)?;
                    let max_lev = meta.get_max_leverage_by_asset_id(pos.asset_idx)?;
                    let mark_px = meta
                        .get_perp_px_by_asset_id(pos.asset_idx)
                        .map(|v| crate::utils::convert_px(v, sz_decimals as u8, USDC_DECIMALS))?;
                    let szi = pos.size as f64 / 10_u64.pow(sz_decimals as u32) as f64;
                    let ntl = szi.abs() * mark_px;
                    Some(ntl / LiquidationUtils::max_to_maintenance_leverage(max_lev as f64))
                })
                .sum();

            for position in user_state.positions.iter() {
                let asset_idx = position.asset_idx;

                // Get perp metadata
                let perp_name = match meta.get_perp_name_by_asset_id(asset_idx) {
                    Some(name) => name,
                    None => {
                        tracing::warn!("Perp not found for asset_idx {}", asset_idx);
                        continue;
                    }
                };

                let sz_decimals = match meta.get_perp_sz_decimals_by_asset_id(asset_idx) {
                    Some(decimals) => decimals,
                    None => {
                        tracing::warn!("Perp sz decimals not found for asset_idx {}", asset_idx);
                        continue;
                    }
                };

                let max_leverage = match meta.get_max_leverage_by_asset_id(asset_idx) {
                    Some(leverage) => leverage,
                    None => {
                        tracing::warn!("Max leverage not found for asset_idx {}", asset_idx);
                        continue;
                    }
                };

                let mark_px_usd = meta
                    .get_perp_px_by_asset_id(asset_idx)
                    .map(|v| crate::utils::convert_px(v, sz_decimals as u8, USDC_DECIMALS));

                // Calculate liquidation price if position has leverage
                if let Some(leverage) = &position.leverage {
                    // let entry_amt = position.entry_amount as u128;
                    let positon_szi = position.size as f64 / 10_u64.pow(sz_decimals as u32) as f64;
                    let float_side = if position.size > 0 { 1.0 } else { -1.0 };
                    let total_ntl_pos = positon_szi.abs() * mark_px_usd.unwrap_or(0.0);
                    let single_position_maintenance_margin = total_ntl_pos /
                        LiquidationUtils::max_to_maintenance_leverage(max_leverage as f64);
                    // Correct formula: account_value - total MM of all positions + this position's
                    // MM
                    let cross_maintenance_margin_remaining = account_value -
                        total_cross_maintenance_margin_used +
                        single_position_maintenance_margin;
                    let live_account_value = cross_maintenance_margin_remaining
                        .max(total_ntl_pos / leverage.get_leverage() as f64);
                    let abs_position_size = positon_szi.abs();

                    let liq_px = match *leverage {
                        Leverage::Isolated(_) => mark_px_usd.and_then(|mark_px_usd| {
                            LiquidationUtils::get_isolated_liquidation_price(
                                mark_px_usd,
                                float_side,
                                &leverage.clone().into(),
                                positon_szi,
                                0.0,
                                total_ntl_pos,
                                positon_szi,
                                max_leverage as f64,
                            )
                        }),
                        Leverage::Cross(_) => mark_px_usd.and_then(|mark_px_usd| {
                            LiquidationUtils::get_cross_liquidation_price(
                                mark_px_usd,
                                float_side,
                                live_account_value,
                                total_ntl_pos,
                                abs_position_size,
                                max_leverage as f64,
                            )
                        }),
                    };

                    // Store liquidation if calculated successfully
                    if let Some(liq_px) = liq_px {
                        let perp_liquidations =
                            liquidations_by_perp.entry(perp_name.to_owned()).or_default();
                        let rounded_liq_px = format!("{:.10}", liq_px); // Round to 10 decimal

                        // Calculate position size in proper decimals
                        let position_size =
                            position.size as f64 / 10_u64.pow(sz_decimals as u32) as f64;
                        perp_liquidations.insert(*user_addr, (rounded_liq_px, position_size));
                    }
                }
            }
        }

        // Convert to PerpLiquidation structs
        let mut result = Vec::new();
        for (perp_id, user_liquidations) in liquidations_by_perp {
            if !user_liquidations.is_empty() {
                // Group by liquidation price
                let mut liquidations_by_price: HashMap<String, HashMap<String, f64>> =
                    HashMap::new();

                for (user_addr, (liq_px, position_size)) in user_liquidations {
                    let price_group = liquidations_by_price.entry(liq_px).or_default();
                    price_group.insert(user_addr.to_string().to_lowercase(), position_size);
                }

                // Convert to final format: Vec<(String, HashMap<String, f64>)>
                let mut liquidations = Vec::new();
                for (liq_px_str, users_map) in liquidations_by_price {
                    liquidations.push((liq_px_str, users_map));
                }

                // Sort by liquidation price for consistency
                liquidations.sort_by(|a, b| {
                    let a_price = a.0.parse::<f64>().unwrap_or(0.0);
                    let b_price = b.0.parse::<f64>().unwrap_or(0.0);
                    a_price.partial_cmp(&b_price).unwrap_or(std::cmp::Ordering::Equal)
                });

                result.push(PerpLiquidations {
                    exchange: Hyperliquid::EXCHANGE_NAME.to_string(),
                    perp_id,
                    updated_at_mills: current_time,
                    liquidations,
                });
            }
        }

        tracing::info!("Calculated liquidations for {} perps", result.len());
        Ok(result)
    }

    async fn persist(perp_liquidations: Vec<PerpLiquidations>) -> anyhow::Result<()> {
        let redis = get_redis().await;
        let len = perp_liquidations.len();
        for perp_liquidation in perp_liquidations {
            if let Err(e) = redis.set_liquidation(&perp_liquidation).await {
                tracing::error!("Error persisting liquidation: {}", e);
            }
        }
        tracing::info!("Persisted liquidations to redis: {}", len);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{io::Read, sync::Arc};

    use satrin_core::tracing::setup_tracing;

    use crate::{
        processors::liquidation::LiquidationProcessor, types::state::State,
        utils::calculate_liquidation,
    };

    #[tokio::test]
    async fn test_user_states_from_rmpv_value() {
        setup_tracing();
        let path = "/home/ethan/hlnode/hyperliquid_data/abci_state.rmp";
        //0xd2075830d96b6fe8d41d1620c38106c8c29e4b84
        let mut file = std::fs::File::open(path).unwrap();
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer).unwrap();

        let mut cursor = std::io::Cursor::new(&buffer);
        let value: rmpv::Value = rmpv::decode::read_value(&mut cursor).unwrap();

        let state = Arc::new(State::from_rmpv_value(&value).unwrap());

        let liquidations = LiquidationProcessor::handle(state).await.unwrap();

        let write_file = std::fs::File::create("examples/liquidations.json").unwrap();
        serde_json::to_writer_pretty(write_file, &liquidations).unwrap();
    }

    #[test]
    fn test_calculate_liquidation() {
        let size = 14.0 / 10_f64.powf(5.0);
        println!("size: {:?}", size);
        let liq_px = calculate_liquidation(40, 17.171820, 1, 115170.0, true, size);
        println!("liq_px: {:?}", liq_px);
    }
}
