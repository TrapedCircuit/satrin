use alloy::primitives::Address;
use satrin_core::{
    provider::{
        hyperliquid::info::response::{PerpsMetaAndAssetCtxs, SpotMetaAndAssetCtxs},
        wallet::cache::WalletUserCache,
    },
    schema::{network::hyperliquid::HyperCore, user::portfolio::Portfolio},
    types::Network,
};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

use crate::{
    cache::block_cache::BlockCache,
    global_ctxs::get_both_ctxs,
    parsers::AsyncRx,
    processors::{Processor, ProcessorBuilder},
    types::{
        block::{HyperBlock, fill::NodeFillEvent, misc::MiscEvent},
        common::{hlp_leader, hlp_sub_addrs},
        state::{
            State,
            meta::PerpMeta,
            spot_books::SpotBooks,
            spot_meta::SpotMeta,
            user::{UserState, UserStates},
            vault::Vaults,
        },
    },
    utils::get_clickhouse,
};

pub struct PortfolioProcessor {
    rx: AsyncRx<Arc<State>>,
    wallet_user_cache: WalletUserCache,
    misc_events_rx: AsyncRx<Arc<HyperBlock<MiscEvent>>>,
    node_fills_rx: AsyncRx<Arc<HyperBlock<NodeFillEvent>>>,
    fills_cache: BlockCache<NodeFillEvent>,
    misc_events_cache: BlockCache<MiscEvent>,
    shared_state: SharedState,
    cancel: CancellationToken,
}

#[derive(Clone, Debug)]
struct PortfolioSnapshot {
    perps: f64,
    spots: f64,
    vaults: f64,
    net_perps_deposit: f64,
    net_spots_deposit: f64,
    net_vaults_deposit: f64,
}

impl PortfolioSnapshot {
    fn has_changed(&self, other: &PortfolioSnapshot) -> bool {
        const EPSILON: f64 = 0.0001;

        (self.perps - other.perps).abs() > EPSILON ||
            (self.spots - other.spots).abs() > EPSILON ||
            (self.vaults - other.vaults).abs() > EPSILON ||
            (self.net_perps_deposit - other.net_perps_deposit).abs() > EPSILON ||
            (self.net_spots_deposit - other.net_spots_deposit).abs() > EPSILON ||
            (self.net_vaults_deposit - other.net_vaults_deposit).abs() > EPSILON
    }
}

#[derive(Default)]
struct SharedState {
    perp_meta: PerpMeta,
    spot_meta: SpotMeta,
    spot_books: SpotBooks,
    user_states: UserStates,
    vaults: Vaults,
    cur_block: u64,
    cur_block_timestamp: i64,
    last_portfolio_snapshot: HashMap<Address, PortfolioSnapshot>,
}

impl Processor for PortfolioProcessor {
    async fn run(mut self) -> anyhow::Result<()> {
        tracing::info!("Portfolio processor init");
        let state = self.rx.recv().await.expect("state channel disconnected");
        self.handle_state(state).await.expect("handle state error");

        // 15 seconds
        let mut persist_tick = tokio::time::interval(Duration::from_secs(15));

        loop {
            tokio::select! {
                state = self.rx.recv() => {
                    let state = match state {
                        Some(state) => state,
                        None => {
                            return Err(anyhow::anyhow!("Portfolio processor channel disconnected"));
                        }
                    };
                    if let Err(e) = self.handle_state(state).await {
                        return Err(anyhow::anyhow!("Portfolio processor handle state error: {}", e));
                    }
                    persist_tick.reset();
                }
                node_fills = self.node_fills_rx.recv() => {
                    let node_fills = match node_fills {
                        Some(node_fills) => node_fills,
                        None => {
                            return Err(anyhow::anyhow!("Portfolio processor channel disconnected"));
                        }
                    };
                    if node_fills.block_number <= self.shared_state.cur_block {
                        continue;
                    }
                    if let Err(e) = self.handle_node_fills(node_fills) {
                        return Err(anyhow::anyhow!("Portfolio processor handle node fills error: {}", e));
                    }
                }
                misc_events = self.misc_events_rx.recv() => {
                    let misc_events = match misc_events {
                        Some(misc_events) => misc_events,
                        None => {
                            return Err(anyhow::anyhow!("Portfolio processor channel disconnected"));
                        }
                    };
                    if misc_events.block_number <= self.shared_state.cur_block {
                        continue;
                    }
                    if let Err(e) = self.handle_misc_events(misc_events) {
                        return Err(anyhow::anyhow!("Portfolio processor handle misc events error: {}", e));
                    }
                }
                _ = persist_tick.tick() => {
                    if let Err(e) = self.persist(true).await {
                        tracing::error!("Portfolio processor persist error {}", e);
                    }
                    persist_tick.reset();
                }
                _ = self.cancel.cancelled() => {
                    tracing::info!("Portfolio processor cancelled");
                    return Ok(());
                }
            }
        }
    }

    fn name() -> &'static str {
        "portfolio"
    }

    async fn build(builder: &ProcessorBuilder) -> Self {
        let rx = builder.parsers.state.subscribe(Self::name()).await;
        let misc_events_rx = builder.parsers.latest_misc_events.subscribe(Self::name()).await;
        let node_fills_rx = builder.parsers.latest_node_fills.subscribe(Self::name()).await;
        Self::new(
            rx,
            misc_events_rx,
            node_fills_rx,
            builder.wallet_user_cache.clone(),
            builder.cancel.clone(),
        )
    }
}

impl PortfolioProcessor {
    pub fn new(
        rx: AsyncRx<Arc<State>>,
        misc_events_rx: AsyncRx<Arc<HyperBlock<MiscEvent>>>,
        node_fills_rx: AsyncRx<Arc<HyperBlock<NodeFillEvent>>>,
        wallet_user_cache: WalletUserCache,
        cancel: CancellationToken,
    ) -> Self {
        let fills_cache = BlockCache::with_rbuffer(10000);
        let misc_events_cache = BlockCache::with_rbuffer(10000);
        Self {
            rx,
            misc_events_rx,
            node_fills_rx,
            shared_state: SharedState::default(),
            fills_cache,
            misc_events_cache,
            wallet_user_cache,
            cancel,
        }
    }

    async fn handle_state(&mut self, state: Arc<State>) -> anyhow::Result<()> {
        tracing::info!("handle state at height: {}", state.context.height);
        // update user states
        self.shared_state.user_states = state.user_states.clone();
        self.shared_state.perp_meta = state.perp_meta.clone();
        self.shared_state.spot_meta = state.spot_meta.clone();
        self.shared_state.spot_books = state.spot_books.clone();
        self.shared_state.vaults = state.vaults.clone();
        // update cur block and chase block
        let cur_block = self.shared_state.cur_block;
        self.shared_state.cur_block = state.context.height;
        self.shared_state.cur_block_timestamp = state.context.time.and_utc().timestamp_millis();

        if cur_block > self.shared_state.cur_block {
            self.chase_block(cur_block, true)?;
        }

        self.persist(true).await?;

        Ok(())
    }

    fn handle_misc_events(
        &mut self,
        misc_events: Arc<HyperBlock<MiscEvent>>,
    ) -> anyhow::Result<()> {
        let block_number = misc_events.block_number;

        match self.fills_cache.get(block_number) {
            Some(_) => {
                self.misc_events_cache.insert(misc_events);
                self.chase_block(block_number, false)?;
            }
            None => {
                self.misc_events_cache.insert(misc_events);
            }
        }

        Ok(())
    }

    fn handle_node_fills(
        &mut self,
        node_fills: Arc<HyperBlock<NodeFillEvent>>,
    ) -> anyhow::Result<()> {
        let block_number = node_fills.block_number;

        match self.misc_events_cache.get(block_number) {
            Some(_) => {
                self.fills_cache.insert(node_fills);
                self.chase_block(block_number, false)?;
            }
            None => {
                self.fills_cache.insert(node_fills);
            }
        }

        Ok(())
    }

    fn chase_block(&mut self, block_number: u64, debug: bool) -> anyhow::Result<()> {
        if block_number <= self.shared_state.cur_block {
            return Ok(());
        }

        if debug {
            tracing::info!(
                "chasing block {} from {} to {}",
                block_number,
                self.shared_state.cur_block,
                block_number
            );
        }
        let cur_block = self.shared_state.cur_block;
        let mut latest_timestamp = self.shared_state.cur_block_timestamp;

        for i in cur_block + 1..=block_number {
            let mut events = vec![];
            if let Some(node_fills) = self.fills_cache.get(i) {
                for event in node_fills.events.iter() {
                    events.push(ApplyEvent::NodeFill(event));
                }
                latest_timestamp =
                    latest_timestamp.max(node_fills.block_time.and_utc().timestamp_millis());
            }

            if let Some(misc_events) = self.misc_events_cache.get(i) {
                for event in misc_events.events.iter() {
                    events.push(ApplyEvent::Misc(event));
                }
                latest_timestamp =
                    latest_timestamp.max(misc_events.block_time.and_utc().timestamp_millis());
            }

            events.sort_by_key(|event| event.timestamp());
            for event in events {
                match event {
                    ApplyEvent::NodeFill(event) => self.shared_state.user_states.apply_node_fills(
                        event,
                        &self.shared_state.perp_meta,
                        &self.shared_state.spot_meta,
                    )?,
                    ApplyEvent::Misc(event) => {
                        self.shared_state.vaults.apply_misc_events(event)?;
                        self.shared_state
                            .user_states
                            .apply_misc_events(event, &self.shared_state.spot_meta)?;
                    }
                }
            }
        }

        self.shared_state.cur_block = block_number;
        self.shared_state.cur_block_timestamp = latest_timestamp;

        Ok(())
    }

    async fn persist(&mut self, need_filter: bool) -> anyhow::Result<()> {
        let (ctx, spot_ctx) = get_both_ctxs().await;

        // Calculate user portfolios (perps + spots)
        let mut portfolios_map = self.calculate_user_portfolios(&ctx, &spot_ctx);

        // Calculate and merge vault contributions
        self.calculate_vault_contributions(&mut portfolios_map);

        // Filter changed portfolios
        let changed_portfolios = self.filter_changed_portfolios(&portfolios_map, need_filter).await;

        if changed_portfolios.is_empty() {
            tracing::debug!(
                "No portfolio changes to persist at block {}",
                self.shared_state.cur_block
            );
            return Ok(());
        }
        let cur_block = self.shared_state.cur_block;
        let changed_count = changed_portfolios.len();
        let total_count = self.shared_state.user_states.len();

        tokio::spawn(async move {
            let now = std::time::Instant::now();
            let clickhouse_client = get_clickhouse().await;
            if let Err(e) =
                clickhouse_client.insert_portfolios(&changed_portfolios, Some(100000)).await
            {
                tracing::error!("Failed to persist portfolios to clickhouse: {}", e);
            }
            tracing::info!(
                "Persisted {} changed portfolios (out of {} total) to clickhouse at block {} in {:?}",
                changed_count,
                total_count,
                cur_block,
                now.elapsed()
            );
        });

        Ok(())
    }

    /// Calculate perps and spots values for all users
    fn calculate_user_portfolios(
        &self,
        ctx: &PerpsMetaAndAssetCtxs,
        spot_ctx: &SpotMetaAndAssetCtxs,
    ) -> HashMap<Address, Portfolio> {
        let mut portfolios = HashMap::new();

        for (addr, u) in self.shared_state.user_states.iter() {
            let (perps, spots, net_perps_deposit, net_spots_deposit, net_vault_deposit) =
                if addr != &hlp_leader() {
                    self.calculate_user_values(u, ctx, spot_ctx)
                } else {
                    self.calculate_hlp_values(u, &self.shared_state.user_states, ctx, spot_ctx)
                };

            let staking_value = u.staking_value_with_ctx(spot_ctx);

            portfolios.insert(
                *addr,
                Portfolio::with_timestamp(
                    addr.to_string(),
                    HyperCore::CHAIN_NAME.to_string(),
                    perps,
                    spots,
                    staking_value, // vaults init with staking value
                    net_spots_deposit,
                    net_perps_deposit,
                    net_vault_deposit + staking_value,
                    self.shared_state.cur_block_timestamp as u64,
                ),
            );
        }

        portfolios
    }

    /// Calculate perps and spots values for a single user (including HLP aggregation)
    fn calculate_user_values(
        &self,
        u: &UserState,
        ctx: &PerpsMetaAndAssetCtxs,
        spot_ctx: &SpotMetaAndAssetCtxs,
    ) -> (f64, f64, f64, f64, f64) {
        let perp_meta = &self.shared_state.perp_meta;
        let perps = u.perps_account_value_with_ctx(ctx, perp_meta);
        let total_account_value = u.account_value_with_ctx(ctx, spot_ctx, perp_meta);

        let spots = total_account_value - perps;
        let net_perps_deposit = u.p as f64 / 100_f64;
        let net_vault_deposit = u.v as f64 / 100_f64;
        let net_spots_deposit = (u.c as f64 / 100_f64) - net_perps_deposit - net_vault_deposit;

        (perps, spots, net_perps_deposit, net_spots_deposit, net_vault_deposit)
    }

    fn calculate_hlp_values(
        &self,
        leader: &UserState,
        users: &UserStates,
        ctx: &PerpsMetaAndAssetCtxs,
        spot_ctx: &SpotMetaAndAssetCtxs,
    ) -> (f64, f64, f64, f64, f64) {
        let perp_meta = &self.shared_state.perp_meta;
        let mut perps = leader.perps_account_value_with_ctx(ctx, perp_meta);
        let mut spots = leader.account_value_with_ctx(ctx, spot_ctx, perp_meta) - perps;
        let net_perps_deposit = leader.p as f64 / 100_f64;
        let net_spots_deposit = (leader.c as f64 / 100_f64) - net_perps_deposit;

        for sub_addr in hlp_sub_addrs() {
            let state = users.get(&sub_addr).unwrap();
            perps += state.perps_account_value_with_ctx(ctx, perp_meta);
            spots += state.account_value_with_ctx(ctx, spot_ctx, perp_meta) -
                state.perps_account_value_with_ctx(ctx, perp_meta);
        }

        (perps, spots, net_perps_deposit, net_spots_deposit, 0.0)
    }

    /// Calculate vault contributions for all users and merge into portfolios
    fn calculate_vault_contributions(&self, portfolios: &mut HashMap<Address, Portfolio>) {
        for (v_addr, vault) in self.shared_state.vaults.iter() {
            // Get vault total value from already calculated portfolio
            let vault_total_value = match portfolios.get(v_addr) {
                Some(vault_portfolio) => vault_portfolio.total_value(),
                None => {
                    tracing::warn!("Vault {} not found in portfolios", v_addr);
                    continue;
                }
            };

            // vault value
            for (u_addr, u_vault_state) in vault.user_states.iter() {
                if u_addr == &hlp_leader() {
                    continue;
                }
                let vault_contribution = vault_total_value * u_vault_state.ownership.fraction;

                // Get or create user portfolio
                let portfolio = portfolios.entry(*u_addr).or_insert_with(|| {
                    Portfolio::with_timestamp(
                        u_addr.to_string(),
                        HyperCore::CHAIN_NAME.to_string(),
                        0.0,
                        0.0,
                        0.0,
                        0.0,
                        0.0,
                        0.0,
                        self.shared_state.cur_block_timestamp as u64,
                    )
                });

                portfolio.vaults += vault_contribution;
            }
        }
    }

    /// Filter portfolios that have changed since last snapshot
    async fn filter_changed_portfolios(
        &mut self,
        portfolios: &HashMap<Address, Portfolio>,
        need_filter: bool,
    ) -> Vec<Portfolio> {
        if !need_filter {
            return portfolios.values().cloned().collect();
        }

        let mut changed = Vec::new();

        for (addr, portfolio) in portfolios.iter() {
            let current_snapshot = PortfolioSnapshot {
                perps: portfolio.perps,
                spots: portfolio.spots,
                vaults: portfolio.vaults,
                net_perps_deposit: portfolio.net_perps_deposit,
                net_spots_deposit: portfolio.net_spots_deposit,
                net_vaults_deposit: portfolio.net_vaults_deposit,
            };

            let should_persist = match self.shared_state.last_portfolio_snapshot.get(addr) {
                Some(last_snapshot) => current_snapshot.has_changed(last_snapshot),
                None => true,
            };

            if should_persist {
                if !self.wallet_user_cache.exists_user(&addr.to_string().to_lowercase()).await &&
                    self.shared_state.vaults.get(addr).is_none()
                {
                    continue;
                }
                changed.push(portfolio.clone());
                self.shared_state.last_portfolio_snapshot.insert(*addr, current_snapshot);
            }
        }

        changed
    }
}

enum ApplyEvent<'a> {
    NodeFill(&'a NodeFillEvent),
    Misc(&'a MiscEvent),
}

impl ApplyEvent<'_> {
    pub fn timestamp(&self) -> i64 {
        match self {
            ApplyEvent::NodeFill(event) => event.1.time,
            ApplyEvent::Misc(event) => event.time.and_utc().timestamp_millis(),
        }
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn test_time() {
        let time = "2025-09-02T00:59:59.554229467";
        let time = chrono::NaiveDateTime::parse_from_str(time, "%Y-%m-%dT%H:%M:%S%.f").unwrap();
        println!("{:?}", time.and_utc().timestamp_millis());
    }
}
