use std::{sync::Arc, time::Duration};

use super::common;
use crate::{
    parsers::AsyncRx,
    processors::{Processor, ProcessorBuilder},
    types::{
        actions::{AbciBlock, action::Action},
        activity::update_leverage_activity,
        liquidation::Leverage,
        state::{State, meta::PerpMeta, spot_meta::SpotMeta},
    },
};
use satrin_core::{
    Store,
    provider::wallet::cache::WalletUserCache,
    rocksdb::{RocksDB, map::RocksDBMap},
    singleton::Singleton,
    types::activity::UserActivity,
};
use tokio_util::sync::CancellationToken;

pub struct PositionLeverageProcessor {
    wallet_user_cache: WalletUserCache,
    rx: AsyncRx<Arc<State>>,
    actions_rx: AsyncRx<Arc<AbciBlock>>,
    perp_meta: PerpMeta,
    spot_meta: SpotMeta,
    last_processed_round: RocksDBMap<(), u64>,
    cancel: CancellationToken,
}

impl Processor for PositionLeverageProcessor {
    async fn run(mut self) -> anyhow::Result<()> {
        let state = self.rx.recv().await.unwrap();
        self.handle_state(&state).await;
        tracing::info!("Position leverage processor started");

        let mut persist_interval = tokio::time::interval(Duration::from_secs(1));
        let mut events: Vec<UserActivity> = Vec::with_capacity(1024);

        loop {
            tokio::select! {
                biased;
                actions_block = self.actions_rx.recv() => {
                    let actions_block = match actions_block {
                        Some(actions_block) => actions_block,
                        None => {
                            return Err(anyhow::anyhow!("actions channel disconnected"));
                        }
                    };
                    self.handle_abci_block(&actions_block, &mut events);
                    self.last_processed_round.save(actions_block.round)?;
                }
                state = self.rx.recv() => {
                    let state = match state {
                        Some(state) => state,
                        None => {
                            return Err(anyhow::anyhow!("state channel disconnected"));
                        }
                    };
                    self.handle_state(&state).await;
                }
                _ = persist_interval.tick() => {
                    match common::persist_user_activities(
                        &self.wallet_user_cache,
                        events.clone(),
                    )
                    .await
                    {
                        Ok(n) => {
                            tracing::info!("persisted and notified {} events, last processed round: {:?}", n, self.last_processed_round.load()?);
                            events.clear();
                        }
                        Err(e) => tracing::error!("persist and notify events failed: {:?}", e),
                    }

                    persist_interval.reset();
                }
                _ = self.cancel.cancelled() => {
                    tracing::info!("Position leverage processor cancelled");
                    return Ok(());
                }
            }
        }
    }

    fn name() -> &'static str {
        "position_leverage"
    }

    async fn build(builder: &ProcessorBuilder) -> Self {
        let rx = builder.parsers.state.subscribe(Self::name()).await;
        let actions_rx = builder.parsers.actions.subscribe(Self::name()).await;
        Self::new(builder.wallet_user_cache.clone(), rx, actions_rx, builder.cancel.clone())
    }
}

impl PositionLeverageProcessor {
    pub fn new(
        wallet_user_cache: WalletUserCache,
        rx: AsyncRx<Arc<State>>,
        actions_rx: AsyncRx<Arc<AbciBlock>>,
        cancel: CancellationToken,
    ) -> Self {
        let last_processed_round = RocksDB::open_singleton("last_processed_round");
        Self {
            wallet_user_cache,
            rx,
            actions_rx,
            perp_meta: PerpMeta::default(),
            spot_meta: SpotMeta::default(),
            last_processed_round,
            cancel,
        }
    }

    fn handle_abci_block(&self, abci_block: &AbciBlock, events: &mut Vec<UserActivity>) {
        for (i, action) in abci_block.signed_action.iter().enumerate() {
            if let Action::UpdateLeverage(update_leverage) = &action.action {
                // check resp if it is ok
                if let Some(resp) = abci_block.responses.get(i) &&
                    resp.res.status == "ok" &&
                    resp.user.is_some() &&
                    let Some(symbol) = self
                        .perp_meta
                        .get_perp_name_by_asset_id_of_builder_dex(update_leverage.asset)
                {
                    let wallet_address = resp.user.unwrap().to_string().to_lowercase();
                    let ts = abci_block.time.and_utc().timestamp_millis();
                    let event = update_leverage_activity(
                        &wallet_address,
                        ts,
                        symbol,
                        update_leverage.leverage as u8,
                        update_leverage.is_cross,
                    );

                    events.push(event);
                }
            }
        }
    }

    async fn handle_state(&mut self, state: &State) {
        self.perp_meta = state.perp_meta.clone();
        self.spot_meta = state.spot_meta.clone();

        let mut events = Vec::new();
        let ts = state.context.time.and_utc().timestamp_millis();

        for (user, user_state) in state.user_states.iter() {
            let wallet_address = user.to_string().to_lowercase();
            for pos in user_state.positions.iter() {
                if let (Some(leverage), Some(symbol)) =
                    (&pos.leverage, state.perp_meta.get_perp_name_by_asset_id(pos.asset_idx))
                {
                    let leverage: Leverage = leverage.clone().into();
                    let event = update_leverage_activity(
                        &wallet_address,
                        ts,
                        symbol,
                        leverage.value() as u8,
                        !leverage.is_isolated(),
                    );
                    events.push(event);
                }
            }
        }

        match common::persist_user_activities(&self.wallet_user_cache, events.clone()).await {
            Ok(n) => {
                if n > 0 {
                    tracing::info!("persisted and notified {} events", n);
                }
            }
            Err(e) => tracing::error!("persist and notify events failed: {:?}", e),
        }
    }
}
