use std::{sync::Arc, time::Duration};

use anyhow::Result;
use satrin_core::{
    provider::wallet::cache::WalletUserCache,
    schema::network::hyperliquid::HyperCore,
    types::{Network, activity::UserActivity},
};
use tokio_util::sync::CancellationToken;

use super::common;
use crate::{
    parsers::AsyncRx,
    processors::{Processor, ProcessorBuilder},
    types::block::{
        HyperBlock,
        misc::{LedgerDelta, MiscEvent, MiscEventInner},
    },
    utils,
};

const HYPER_BRIDGE_ADDRESS: &str = "0x79c5ae29d08bc045aa38321cc95a35c8198f39bb";

pub struct MiscEventProcessor {
    wallet_user_cache: WalletUserCache,
    misc_events_rx: AsyncRx<Arc<HyperBlock<MiscEvent>>>,
    event_last_millis: i64,
    cancel: CancellationToken,
}

impl Processor for MiscEventProcessor {
    async fn run(mut self) -> anyhow::Result<()> {
        tracing::info!("Misc event processor start");

        let mut processed = 0;
        let mut log_interval = tokio::time::interval(Duration::from_secs(10));

        loop {
            tokio::select! {
                Some(block) = self.misc_events_rx.recv() => {
                    let events = self.process_block(block).await;
                    if let Some(last) = &events.last() {
                        self.event_last_millis = last.created_at;
                        match common::persist_user_activities(
                            &self.wallet_user_cache,
                            events.clone(),
                        ).await {
                            Ok(n) => processed += n,
                            Err(e) => tracing::error!("persist events failed: {:?}", e),
                        }
                    }
                }
                _ = log_interval.tick() => {
                    tracing::info!(
                        "MiscEvent: persisted {} events (last = {:?})",
                        processed,
                        utils::millis_to_utc(self.event_last_millis),
                    );
                    processed = 0;
                }
                _ = self.cancel.cancelled() => {
                    tracing::info!("Misc event processor cancelled");
                    return Ok(());
                }
            }
        }
    }

    fn name() -> &'static str {
        "misc_events"
    }

    async fn build(builder: &ProcessorBuilder) -> Self {
        let rx = builder.parsers.misc_events.subscribe(Self::name()).await;
        Self::new(builder.wallet_user_cache.clone(), rx, builder.cancel.clone())
            .await
            .expect("misc_events processor")
    }
}

impl MiscEventProcessor {
    pub async fn new(
        wallet_user_cache: WalletUserCache,
        misc_events_rx: AsyncRx<Arc<HyperBlock<MiscEvent>>>,
        cancel: CancellationToken,
    ) -> Result<Self> {
        let pg = crate::utils::get_postgres().await;
        let event_last_millis = pg
            .query()
            .get_latest_user_activity_timestamp(HyperCore::CHAIN_NAME)
            .await?
            .unwrap_or(0);
        Ok(Self { wallet_user_cache, misc_events_rx, event_last_millis, cancel })
    }

    async fn process_block(&self, block: Arc<HyperBlock<MiscEvent>>) -> Vec<UserActivity> {
        let mut events = Vec::new();

        for evt in &block.events {
            let ts = evt.time.and_utc().timestamp_millis();
            if ts <= self.event_last_millis {
                continue;
            }

            match &evt.inner {
                MiscEventInner::LedgerUpdate(update) => {
                    for user in &update.users {
                        // Skip bridge address for internal transfers
                        if matches!(&update.delta, LedgerDelta::InternalTransfer(_)) &&
                            user == HYPER_BRIDGE_ADDRESS
                        {
                            continue;
                        }

                        // Handle SpotTransfer sub-account check
                        if let LedgerDelta::SpotTransfer(v) = &update.delta {
                            let is_sub =
                                self.is_sub_account_transfer(&v.user, &v.destination).await;
                            // We still process it, just noting the sub-account status
                            let _ = is_sub;
                        }

                        // Handle VaultCreate - set user vault
                        if let LedgerDelta::VaultCreate(v) = &update.delta {
                            self.try_set_user_vault(user, &v.vault).await;
                        }

                        if let Some(activity) = evt.to_activity(user, &update.delta) {
                            events.push(activity);
                        }
                    }
                }
                MiscEventInner::Delegation(dl) => {
                    let activity =
                        evt.delegation_to_activity(&dl.user, dl.amount, dl.is_undelegate);
                    events.push(activity);
                }
                _ => {}
            }
        }

        events.sort_by_key(|e| e.created_at);
        events
    }

    async fn is_sub_account_transfer(&self, user: &str, destination: &str) -> bool {
        let check_a = self.wallet_user_cache.check_sub_account(user, destination).await;
        let check_b = self.wallet_user_cache.check_sub_account(destination, user).await;
        check_a.unwrap_or(false) || check_b.unwrap_or(false)
    }

    async fn try_set_user_vault(&self, user: &str, vault: &str) {
        if self.wallet_user_cache.exists_user(user).await &&
            let Err(e) = self.wallet_user_cache.set_user_vault(user, vault).await
        {
            tracing::error!("set user vault failed: {:?}", e);
        }
    }
}
