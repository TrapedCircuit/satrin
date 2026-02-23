use anyhow::Error;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, info_span};

use satrin_core::{
    conv_utils,
    datahub::{clickhouse::ClickHouseClient, postgres::PostgresClient},
    schema::{
        network::hyperliquid::HyperCore,
        perps::{perp_holder::RawPerpHolder, perp_position::PerpUserPositionSnapshot},
    },
    types::Network as _,
};

use crate::{
    global_ctxs::get_perp_ctxs,
    parsers::AsyncRx,
    processors::{Processor, ProcessorBuilder},
    types::{liquidation::LiquidationUtils, state::State},
};

const USDC_DECIMALS: u8 = 6;

// types for intermediate data aggregation {{
type PerpId = String;
type UserId = String;

// handy type for ntl to avoid conversion
enum Ntl {
    F64(f64),
    U128(u128),
}

impl Ntl {
    #[allow(dead_code)]
    fn as_u128(&self, decimals: u8) -> u128 {
        match self {
            Ntl::F64(v) => conv_utils::from_ui_amount(*v, decimals) as u128,
            Ntl::U128(v) => *v,
        }
    }

    fn as_f64(&self, decimals: u8) -> f64 {
        match self {
            Ntl::F64(v) => *v,
            Ntl::U128(v) => conv_utils::to_ui_amount(*v as u64, decimals),
        }
    }
}

// position type for aggregation
struct UserPosition {
    user_id: UserId,
    perp_id: PerpId,
    ntl: Ntl,
    sz: f64,
    entry_px: f64,
    mark_px: f64,
    funding: f64,
    upnl: f64,
    liq_px: Option<f64>,
}

pub struct LeaderboardProcessor {
    pg: PostgresClient,
    clickhouse: ClickHouseClient,
    rx: AsyncRx<Arc<State>>,
    cancel: CancellationToken,
}

impl Processor for LeaderboardProcessor {
    async fn run(mut self) -> anyhow::Result<()> {
        tracing::info!("Leaderboard processor starting");

        let mut interval = tokio::time::interval(std::time::Duration::from_secs(900));
        // Note: whale users refresh is now handled by ClickHouse REFRESH MV (every 5 min)
        let mut coinglass_perps: HashSet<String> = HashSet::new();

        loop {
            tokio::select! {
                _ = interval.tick() => {
                    match self.process()
                        .instrument(info_span!("leaderboard", mode = "coinglass"))
                        .await
                    {
                        Ok(processed_perps) => {
                            coinglass_perps = processed_perps;
                        }
                        Err(e) => {
                            tracing::error!("Error processing coinglass: {}", e);
                        }
                    }
                }
                state = self.rx.recv() => {
                    let state = match state {
                        Some(state) => state,
                        None => {
                            return Err(anyhow::anyhow!("state channel disconnected"));
                        }
                    };
                    tracing::info!("processing state at height {}", state.context.height);

                    if let Err(e) = self
                        .process_state(state, &coinglass_perps)
                        .instrument(info_span!("leaderboard", mode = "legacy"))
                        .await
                    {
                        tracing::error!("Error processing state: {}", e);
                    }
                }
                _ = self.cancel.cancelled() => {
                    tracing::info!("Leaderboard processor cancelled");
                    return Ok(());
                }
            }
        }
    }

    fn name() -> &'static str {
        "leaderboard"
    }

    async fn build(builder: &ProcessorBuilder) -> Self {
        let rx = builder.parsers.state.subscribe(Self::name()).await;
        Self::new(builder.db.clone(), builder.clickhouse_client.clone(), rx, builder.cancel.clone())
    }
}

/// fetch coinglass positions for all perps
async fn fetch_coinglass_positions() -> anyhow::Result<BTreeMap<PerpId, Vec<UserPosition>>> {
    let mut user_positions: BTreeMap<PerpId, Vec<UserPosition>> = BTreeMap::new();
    // 1. perp_ids need to fetch
    let perp_meta_ctxs = get_perp_ctxs().await;
    let perp_ids = perp_meta_ctxs
        .meta
        .universe
        .into_iter()
        .filter(|v| !v.is_delisted.unwrap_or(false))
        .map(|v| v.name.clone())
        .collect::<Vec<_>>();

    // 2. fetch coinglass
    let cg_cli = crate::utils::get_coinglass_client();
    for perp_id in perp_ids {
        let positions = match cg_cli.get_hyperliquid_positions_all(&perp_id).await {
            Ok(vs) => vs,
            Err(e) => {
                tracing::error!(
                    "error getting positions from coinglass for perp {perp_id}, skipping: {e}"
                );
                continue; // skip this perp
            }
        };
        let converted = positions
            .into_iter()
            .map(|pos| UserPosition {
                user_id: pos.user,
                perp_id: perp_id.clone(),
                ntl: Ntl::F64(pos.position_value_usd),
                sz: pos.position_size,
                entry_px: pos.entry_price,
                mark_px: pos.mark_price,
                funding: pos.funding_fee,
                upnl: pos.unrealized_pnl,
                liq_px: pos.liq_price,
            })
            .collect();
        user_positions.insert(perp_id, converted);
    }

    Ok(user_positions)
}

/// fetch state positions for all users
async fn fetch_state_positions<F>(
    state: &State,
    user_filter: F, // filter in advance to reduce memory usage
) -> anyhow::Result<BTreeMap<UserId, Vec<UserPosition>>>
where
    F: Fn(&UserId) -> bool,
{
    let mut user_positions: BTreeMap<PerpId, Vec<UserPosition>> = BTreeMap::new();
    let ctx = get_perp_ctxs().await;

    // lookup cache
    let mut perps_px: HashMap<String, u64> = HashMap::new();
    let mut perps_max_leverage: HashMap<String, u64> = HashMap::new();

    for (user, user_state) in state
        .user_states
        .iter()
        .map(|(user, user_state)| (user.to_string(), user_state))
        .filter(|(user, _)| user_filter(user))
    {
        let meta = &state.perp_meta;
        // Calculate perps account value once per user (same as liquidation.rs)
        let account_value_f64 = user_state.perps_account_value_with_ctx(&ctx, meta);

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

            let perp_name = match meta.get_perp_name_by_asset_id(asset_idx) {
                Some(name) => name,
                None => {
                    tracing::error!("perp not found for asset_idx {asset_idx}");
                    continue;
                }
            };
            let perp_px = match perps_px.get(perp_name) {
                Some(px) => *px,
                _ => match meta.get_perp_px_by_asset_id(asset_idx) {
                    Some(px) => {
                        perps_px.insert(perp_name.to_owned(), px);
                        px
                    }
                    None => {
                        tracing::error!("perp px not found for asset_idx {asset_idx}");
                        continue;
                    }
                },
            };
            let sz_decimals = match meta.get_perp_sz_decimals_by_asset_id(asset_idx) {
                Some(decimals) => decimals,
                None => {
                    tracing::error!("perp sz decimals not found for asset_idx {asset_idx}");
                    continue;
                }
            } as u8;
            let max_leverage = match perps_max_leverage.get(perp_name) {
                Some(v) => *v,
                None => {
                    if let Some(max_leverage) = meta.get_max_leverage_by_asset_id(asset_idx) {
                        perps_max_leverage.insert(perp_name.to_owned(), max_leverage);
                        max_leverage
                    } else {
                        tracing::error!("perp max leverage not found for asset_idx {asset_idx}");
                        continue;
                    }
                }
            };

            let ntl = position.notional(perp_px);
            let ntl_abs = ntl.unsigned_abs();
            let entry_sz = position.size.unsigned_abs() as u128;
            let entry_amt = position.entry_amount as u128;
            let sz = (position.size as f64) / (10_u64.pow(sz_decimals as u32) as f64);
            let entry_px =
                crate::utils::calc_entry_px(entry_amt, entry_sz, sz_decimals, USDC_DECIMALS);
            let mark_px_usd = crate::utils::convert_px(perp_px, sz_decimals, USDC_DECIMALS);
            let funding = position
                .funding
                .clone()
                .and_then(|f| f.since_open)
                .map(|f| f as f64 / (10_u64.pow(USDC_DECIMALS as _) as f64))
                .unwrap_or(0.0);
            let upnl = if sz.is_sign_positive() {
                ntl_abs as i128 - entry_amt as i128
            } else {
                entry_amt as i128 - ntl_abs as i128
            };
            let upnl = upnl as f64 / (10_u64.pow(USDC_DECIMALS as _) as f64);

            // Use the new liquidation calculation logic from liquidation.rs
            let liq_px = if let Some(leverage) = &position.leverage {
                let position_szi = position.size as f64 / 10_u64.pow(sz_decimals as u32) as f64;
                let float_side = if position.size > 0 { 1.0 } else { -1.0 };
                let total_ntl_pos = position_szi.abs() * mark_px_usd;
                let single_position_maintenance_margin = total_ntl_pos /
                    LiquidationUtils::max_to_maintenance_leverage(max_leverage as f64);
                // Correct formula: account_value - total MM of all positions + this position's MM
                let cross_maintenance_margin_remaining = account_value_f64 -
                    total_cross_maintenance_margin_used +
                    single_position_maintenance_margin;
                let live_account_value = cross_maintenance_margin_remaining
                    .max(total_ntl_pos / leverage.get_leverage() as f64);
                let abs_position_size = position_szi.abs();

                match leverage {
                    crate::types::state::position::Leverage::Isolated(_) => {
                        LiquidationUtils::get_isolated_liquidation_price(
                            mark_px_usd,
                            float_side,
                            &leverage.clone().into(),
                            position_szi,
                            0.0,
                            total_ntl_pos,
                            position_szi,
                            max_leverage as f64,
                        )
                    }
                    crate::types::state::position::Leverage::Cross(_) => {
                        LiquidationUtils::get_cross_liquidation_price(
                            mark_px_usd,
                            float_side,
                            live_account_value,
                            total_ntl_pos,
                            abs_position_size,
                            max_leverage as f64,
                        )
                    }
                }
            } else {
                None
            };

            let perp_entry = user_positions.entry(perp_name.to_owned()).or_default();
            perp_entry.push(UserPosition {
                user_id: user.clone(),
                perp_id: perp_name.to_owned(),
                ntl: Ntl::U128(ntl_abs),
                sz, // signed to indicate long/short
                entry_px,
                mark_px: mark_px_usd,
                funding,
                upnl,
                liq_px,
            });
        }
    }

    Ok(user_positions)
}

impl LeaderboardProcessor {
    pub fn new(
        pg: PostgresClient,
        clickhouse: ClickHouseClient,
        rx: AsyncRx<Arc<State>>,
        cancel: CancellationToken,
    ) -> Self {
        Self { pg, clickhouse, rx, cancel }
    }

    async fn persist_user_positions(
        &self,
        user_positions: BTreeMap<PerpId, Vec<UserPosition>>,
    ) -> Result<(), Error> {
        let now = chrono::Utc::now().timestamp() as u32;
        let now_ms = chrono::Utc::now().timestamp_millis();

        // Insert all positions to clickhouse & pg
        let all_positions = user_positions
            .iter()
            .flat_map(|(_, positions)| positions.iter())
            .map(|v| {
                let (exchange, base, quote) = crate::utils::extract_exchange_base_quote(&v.perp_id);
                PerpUserPositionSnapshot {
                    updated_at: now,
                    network: HyperCore.as_str().to_string(),
                    exchange: exchange.as_str().to_string(),
                    user_address: v.user_id.clone(),
                    perp_id: v.perp_id.clone(),
                    base,
                    quote,
                    ntl: v.ntl.as_f64(USDC_DECIMALS),
                    size: v.sz,
                    entry_px: v.entry_px,
                    mark_px: v.mark_px,
                    funding: v.funding,
                    upnl: v.upnl,
                    liq_px: v.liq_px,
                }
            })
            .collect::<Vec<_>>();
        self.clickhouse.insert_perp_position_snapshots(&all_positions, None).await?;
        let all_hodlers = all_positions
            .iter()
            .map(|v| {
                let (exchange, _) = crate::utils::extract_exchange_and_symbol(&v.perp_id);
                RawPerpHolder {
                    network: HyperCore.as_str().to_string(),
                    exchange: exchange.as_str().to_string(),
                    perp_id: v.perp_id.clone(),
                    user_addr: v.user_address.clone(),
                    ntl: v.ntl,
                    size: v.size,
                    entry_px: v.entry_px,
                    liq_px: v.liq_px,
                    funding: v.funding,
                    updated_at: now_ms,
                }
            })
            .collect::<Vec<_>>();
        self.pg.query().upsert_perp_holders(&all_hodlers, None).await?;

        Ok(())
    }

    async fn process(&self) -> Result<HashSet<PerpId>, anyhow::Error> {
        let user_positions = fetch_coinglass_positions().await?;
        let included_perps = user_positions.keys().cloned().collect::<HashSet<_>>();
        self.persist_user_positions(user_positions).await?;
        Ok(included_perps)
    }

    async fn process_state(
        &self,
        state: Arc<State>,
        coinglass_perps: &HashSet<String>,
    ) -> Result<(), anyhow::Error> {
        // 1. perp_ids need to fetch
        let perp_meta_ctxs = get_perp_ctxs().await;
        let perp_ids = perp_meta_ctxs
            .meta
            .universe
            .into_iter()
            .filter(|v| !v.is_delisted.unwrap_or(false))
            .map(|v| v.name.clone())
            .collect::<HashSet<_>>();

        let missing = perp_ids.difference(coinglass_perps).cloned().collect::<HashSet<_>>();
        if missing.is_empty() {
            // no missing symbols, skip
            return Ok(());
        }

        tracing::info!("Processing state with coinglass missing symbols: {missing:?}");
        // filter target users only, those who holds coinglass perps will not be processed again
        // here
        let users_filtered = state
            .user_states
            .iter()
            .filter(|(_, user_state)| {
                user_state.positions.iter().any(|v| {
                    let meta = &state.perp_meta;
                    if let Some(perp_id) = meta.get_perp_name_by_asset_id(v.asset_idx) {
                        missing.contains(perp_id)
                    } else {
                        false
                    }
                })
            })
            .map(|(user, _)| user.to_string())
            .collect::<HashSet<_>>();
        tracing::info!("Filtered target users (coinglass missing): {}", users_filtered.len());

        // 2. fetch
        let user_positions =
            fetch_state_positions(&state, |user_id| users_filtered.contains(user_id)).await?;
        self.persist_user_positions(user_positions).await?;
        Ok(())
    }
}
