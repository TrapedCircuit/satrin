use std::{collections::HashMap, sync::Arc, time::Duration};

use anyhow::Result;
use bigdecimal::ToPrimitive;
use satrin_core::{
    provider::{
        hyperliquid::info::response::{SpotAssetCtx, SpotToken},
        wallet::cache::WalletUserCache,
    },
    schema::{network::Exchanges, perps::perp_trade::RawPerpTrade, trade::RawTrade},
    types::activity::UserActivity,
};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use super::common;
use crate::{
    cache::spot_token_map::SpotTokenMap,
    parsers::AsyncRx,
    processors::{Processor, ProcessorBuilder},
    types::{
        block::{
            HyperBlock,
            fill::{EventData, NodeFillEvent},
        },
        common::Side,
        trade::{HlPerpTrade, HlSpotTrade},
    },
    utils::{self},
};

const PERSIST_TIMEOUT: Duration = Duration::from_secs(60 * 5);

pub struct NodeFillsProcessor {
    wallet_user_cache: WalletUserCache,
    node_fills_rx: AsyncRx<Arc<HyperBlock<NodeFillEvent>>>,
    perp_last_millis: i64,
    spot_last_millis: i64,
    cancel: CancellationToken,
}

impl Processor for NodeFillsProcessor {
    async fn run(mut self) -> anyhow::Result<()> {
        tracing::info!("NodeFills processor start");

        let mut perp_buffer = Vec::new();
        let mut spot_buffer = Vec::new();
        let mut events_buffer = Vec::new();
        let mut latest_block = 0u64;
        let mut persist_interval = tokio::time::interval(Duration::from_secs(1));

        loop {
            tokio::select! {
                biased;
                Some(block) = self.node_fills_rx.recv() => {
                    latest_block = block.block_number;

                    let token_map = SpotTokenMap::fetch_by_global_ctxs().await;
                    let (events, spots, perps) = self.process_block(
                        block,
                        &token_map.by_pool,
                        &token_map.ctx_by_token_addr,
                    );
                    events_buffer.extend(events);
                    spot_buffer.extend(spots);
                    perp_buffer.extend(perps);
                }
                _ = persist_interval.tick() => {
                    tracing::info!(
                        "NodeFills: {} perps (last={:?}), {} spots (last={:?}), {} events, block={}",
                        perp_buffer.len(), utils::millis_to_utc(self.perp_last_millis),
                        spot_buffer.len(), utils::millis_to_utc(self.spot_last_millis),
                        events_buffer.len(), latest_block,
                    );

                    let (_, perp_millis, spot_millis) = tokio::join!(
                        self.persist_events(&mut events_buffer),
                        Self::persist_perps(&mut perp_buffer),
                        Self::persist_spots(&mut spot_buffer),
                    );
                    if let Some(m) = perp_millis {
                        self.perp_last_millis = m;
                    }
                    if let Some(m) = spot_millis {
                        self.spot_last_millis = m;
                    }

                    persist_interval.reset();
                }
                _ = self.cancel.cancelled() => {
                    tracing::info!("NodeFills: persist on shutdown: {} perps, {} spots, {} events",
                        perp_buffer.len(), spot_buffer.len(), events_buffer.len());
                    self.persist_events(&mut events_buffer).await;
                    Self::persist_perps(&mut perp_buffer).await;
                    Self::persist_spots(&mut spot_buffer).await;
                    tracing::info!("NodeFills processor cancelled");
                    return Ok(());
                }
            }
        }
    }

    fn name() -> &'static str {
        "node_fills"
    }

    async fn build(builder: &ProcessorBuilder) -> Self {
        let rx = builder.parsers.node_fills.subscribe(Self::name()).await;
        Self::new(builder.wallet_user_cache.clone(), rx, builder.cancel.clone())
            .await
            .expect("node_fills processor")
    }
}

impl NodeFillsProcessor {
    pub async fn new(
        wallet_user_cache: WalletUserCache,
        node_fills_rx: AsyncRx<Arc<HyperBlock<NodeFillEvent>>>,
        cancel: CancellationToken,
    ) -> Result<Self> {
        let ch = crate::utils::get_clickhouse().await;
        let perp_last_millis = ch
            .get_latest_exchange_perp_trade_timestamp_millis("hyperliquid".into())
            .await?
            .unwrap_or(0);
        let spot_last_millis =
            ch.get_latest_exchange_trade_timestamp_millis("hyperliquid".into()).await?.unwrap_or(0);
        Ok(Self { wallet_user_cache, node_fills_rx, perp_last_millis, spot_last_millis, cancel })
    }

    fn process_block(
        &self,
        block: Arc<HyperBlock<NodeFillEvent>>,
        pool_map: &HashMap<String, (SpotToken, SpotToken)>,
        ctx_map: &HashMap<String, SpotAssetCtx>,
    ) -> (Vec<UserActivity>, Vec<HlSpotTrade>, Vec<HlPerpTrade>) {
        let mut events = Vec::new();
        let mut spots = Vec::new();
        let mut perps = Vec::new();
        let mut fill_map: HashMap<i64, (String, EventData)> = HashMap::new();

        for (user, evt) in &block.events {
            let is_spot = evt.coin.starts_with("@") || evt.coin == "PURR/USDC";
            let last_millis = if is_spot { self.spot_last_millis } else { self.perp_last_millis };

            // Create activity event
            if evt.time >= last_millis {
                events.push(evt.to_activity(user, None, is_spot));
            }

            // Match fills for trade aggregation
            if let Some((prev_user, prev_evt)) = fill_map.get(&evt.tid) {
                if !prev_evt.same_order(evt) {
                    tracing::warn!("event tid {} not matched", evt.tid);
                    continue;
                }

                let is_buy = if prev_evt.crossed {
                    prev_evt.side == Side::Bid
                } else {
                    evt.side == Side::Bid
                };
                let (maker, taker) = if prev_evt.crossed {
                    (user.clone(), prev_user.clone())
                } else {
                    (prev_user.clone(), user.clone())
                };
                let px = evt.px.to_f64().unwrap_or_default();
                let sz = evt.sz.to_f64().unwrap_or_default();

                if is_spot {
                    if evt.time < self.spot_last_millis {
                        continue;
                    }
                    if let Some(trade) = self.build_spot_trade(
                        evt, &block, pool_map, ctx_map, is_buy, maker, taker, px, sz,
                    ) {
                        spots.push(trade);
                    }
                } else {
                    if evt.time < self.perp_last_millis {
                        continue;
                    }
                    let (buyer, seller) = if is_buy { (taker, maker) } else { (maker, taker) };
                    perps.push(HlPerpTrade {
                        perp_id: evt.coin.clone(),
                        tid: evt.tid,
                        tx_hash: evt.hash.clone(),
                        is_buy,
                        px,
                        sz,
                        vol: px * sz,
                        block_number: block.block_number,
                        timestamp_millis: evt.time,
                        buyer,
                        seller,
                        fee: evt.fee.clone(),
                        fee_token: evt.fee_token.clone(),
                    });
                }
            } else {
                fill_map.insert(evt.tid, (user.clone(), evt.clone()));
            }
        }

        events.sort_by_key(|e| e.created_at);
        spots.sort_by_key(|t| t.timestamp_millis);
        perps.sort_by_key(|t| t.timestamp_millis);
        (events, spots, perps)
    }

    #[allow(clippy::too_many_arguments)]
    fn build_spot_trade(
        &self,
        evt: &EventData,
        block: &HyperBlock<NodeFillEvent>,
        pool_map: &HashMap<String, (SpotToken, SpotToken)>,
        ctx_map: &HashMap<String, SpotAssetCtx>,
        is_buy: bool,
        maker: String,
        taker: String,
        px: f64,
        sz: f64,
    ) -> Option<HlSpotTrade> {
        let (token, quote_token) = pool_map.get(&evt.coin)?;
        let quote_px =
            ctx_map.get(&quote_token.token_id).and_then(|c| c.mark_px.parse().ok()).unwrap_or(1.0);

        Some(HlSpotTrade {
            token_address: token.token_id.clone(),
            tid: evt.tid,
            tx_hash: evt.hash.clone(),
            is_buy,
            maker,
            taker,
            px,
            sz,
            volume: px * sz * quote_px,
            block_number: block.block_number,
            timestamp_millis: evt.time,
            pool_address: evt.coin.clone(),
            quote_token_address: quote_token.token_id.clone(),
            quote_token_px: quote_px,
            fee: evt.fee.clone(),
            fee_token: evt.fee_token.clone(),
        })
    }

    async fn persist_events(&self, buffer: &mut Vec<UserActivity>) {
        if buffer.is_empty() {
            return;
        }

        match timeout(
            PERSIST_TIMEOUT,
            common::persist_user_activities(&self.wallet_user_cache, buffer.clone()),
        )
        .await
        {
            Ok(Ok(_)) => buffer.clear(),
            Ok(Err(e)) => tracing::error!("persist events failed: {:?}", e),
            Err(_) => tracing::error!("persist events timeout"),
        }
    }

    async fn persist_perps(buffer: &mut Vec<HlPerpTrade>) -> Option<i64> {
        if buffer.is_empty() {
            return None;
        }
        let new_millis = buffer.last().map(|t| t.timestamp_millis).unwrap_or(0);
        let raw: Vec<_> = buffer
            .iter()
            .map(|t| {
                let exchange = match t.perp_id.split_once(':') {
                    Some((exchange, _)) => Exchanges::from_exchange_name(exchange).unwrap(),
                    None => Exchanges::HyperLiquid,
                };

                let mut raw = RawPerpTrade::from(t);
                raw.exchange = exchange.as_str().to_string();
                raw
            })
            .collect();
        match timeout(PERSIST_TIMEOUT, Self::do_persist_perps(raw)).await {
            Ok(Ok(_)) => {
                buffer.clear();
                Some(new_millis)
            }
            Ok(Err(e)) => {
                tracing::error!("persist perp trades failed: {:?}", e);
                None
            }
            Err(_) => {
                tracing::error!("persist perp trades timeout");
                None
            }
        }
    }

    async fn persist_spots(buffer: &mut Vec<HlSpotTrade>) -> Option<i64> {
        if buffer.is_empty() {
            return None;
        }
        let new_millis = buffer.last().map(|t| t.timestamp_millis).unwrap_or(0);
        let raw: Vec<_> = buffer.iter().map(RawTrade::from).collect();
        match timeout(PERSIST_TIMEOUT, Self::do_persist_spots(raw)).await {
            Ok(Ok(_)) => {
                buffer.clear();
                Some(new_millis)
            }
            Ok(Err(e)) => {
                tracing::error!("persist spot trades failed: {:?}", e);
                None
            }
            Err(_) => {
                tracing::error!("persist spot trades timeout");
                None
            }
        }
    }

    async fn do_persist_perps(trades: Vec<RawPerpTrade>) -> Result<()> {
        crate::utils::get_clickhouse().await.upsert_perp_trades(&trades, None).await?;
        Ok(())
    }

    async fn do_persist_spots(trades: Vec<RawTrade>) -> Result<()> {
        crate::utils::get_clickhouse().await.upsert_trades(&trades, None).await?;
        Ok(())
    }
}
