use std::{collections::HashSet, sync::Arc, time::Duration};

use tokio_util::sync::CancellationToken;

use crate::{
    cache::block_cache::BlockCache,
    config::Config,
    parsers::AsyncRx,
    processors::{Processor, ProcessorBuilder},
    types::{
        block::{HyperBlock, order_status::OrderStatusEvent, raw_book_diff::RawBookDiffEvent},
        state::{
            State, books::PerpsBooks, meta::PerpMeta, spot_books::SpotBooks, spot_meta::SpotMeta,
        },
    },
    utils::get_redis,
};

#[derive(Default)]
struct SharedState {
    perp_books: PerpsBooks,
    spot_books: SpotBooks,
    perp_meta: PerpMeta,
    spot_meta: SpotMeta,
    cur_block: u64,
    cur_block_timestamp: i64,
    delta_perp_idxs: HashSet<u16>,
    delta_spot_idxs: HashSet<u64>,
}

pub struct BooksProcessor {
    state_rx: AsyncRx<Arc<State>>,
    order_status_rx: AsyncRx<Arc<HyperBlock<OrderStatusEvent>>>,
    order_diff_rx: AsyncRx<Arc<HyperBlock<RawBookDiffEvent>>>,
    shared_state: SharedState,
    order_status_cache: BlockCache<OrderStatusEvent>,
    order_diff_cache: BlockCache<RawBookDiffEvent>,
    cancel: CancellationToken,
}

impl Processor for BooksProcessor {
    async fn run(mut self) -> anyhow::Result<()> {
        tracing::info!("Books processor init");
        let state = self.state_rx.recv().await.expect("state channel disconnected");
        self.handle_state(state).await.expect("handle state error");

        // 15 seconds persistence interval
        let push_interval_in_mills = Config::get().push_books_interval_millis;
        let mut persist_tick = tokio::time::interval(Duration::from_millis(push_interval_in_mills));

        loop {
            tokio::select! {
                _ = persist_tick.tick() => {
                    if let Err(e) = self.persist(false).await {
                        tracing::error!("Books processor persist error {}", e);
                    }
                    persist_tick.reset();
                }
                order_status_block = self.order_status_rx.recv() => {
                    let order_status_block = match order_status_block {
                        Some(order_status_block) => order_status_block,
                        None => {
                            return Err(anyhow::anyhow!("order status channel disconnected"));
                        }
                    };
                    if order_status_block.block_number <= self.shared_state.cur_block {
                        tracing::warn!("skip order status block: {}", order_status_block.block_number);
                        continue;
                    }
                    let block_number = order_status_block.block_number;
                    self.order_status_cache.insert(order_status_block);

                    // If we have the corresponding order_diff, process them together
                    if self.order_diff_cache.get(block_number).is_some()
                        && let Err(e) = self.chase_block(block_number, false) {
                            tracing::error!("Books processor chase block error: {}", e);
                        }
                }
                order_diff_block = self.order_diff_rx.recv() => {
                    let order_diff_block = match order_diff_block {
                        Some(order_diff_block) => order_diff_block,
                        None => {
                            return Err(anyhow::anyhow!("order diff channel disconnected"));
                        }
                    };
                    if order_diff_block.block_number <= self.shared_state.cur_block {
                        tracing::warn!("skip order diff block: {}", order_diff_block.block_number);
                        continue;
                    }
                    let block_number = order_diff_block.block_number;
                    self.order_diff_cache.insert(order_diff_block);

                    // If we have the corresponding order_status, process them together
                    if self.order_status_cache.get(block_number).is_some()
                        && let Err(e) = self.chase_block(block_number, false) {
                            tracing::error!("Books processor chase block error: {}", e);
                        }
                }
                state = self.state_rx.recv() => {
                    let state = match state {
                        Some(state) => state,
                        None => {
                            return Err(anyhow::anyhow!("state channel disconnected"));
                        }
                    };
                    self.handle_state(state).await?;
                }
                _ = self.cancel.cancelled() => {
                    tracing::info!("Books processor cancelled");
                    return Ok(());
                }
            }
        }
    }

    fn name() -> &'static str {
        "books"
    }

    async fn build(builder: &ProcessorBuilder) -> Self {
        let order_status_rx = builder.parsers.order_status.subscribe(Self::name()).await;
        let order_diff_rx = builder.parsers.order_diff.subscribe(Self::name()).await;
        let state_rx = builder.parsers.state.subscribe(Self::name()).await;
        Self::new(order_status_rx, order_diff_rx, state_rx, builder.cancel.clone())
    }
}

impl BooksProcessor {
    pub fn new(
        order_status_rx: AsyncRx<Arc<HyperBlock<OrderStatusEvent>>>,
        order_diff_rx: AsyncRx<Arc<HyperBlock<RawBookDiffEvent>>>,
        state_rx: AsyncRx<Arc<State>>,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            state_rx,
            order_status_rx,
            order_diff_rx,
            shared_state: SharedState::default(),
            order_status_cache: BlockCache::with_rbuffer(10000),
            order_diff_cache: BlockCache::with_rbuffer(10000),
            cancel,
        }
    }

    async fn handle_state(&mut self, state: Arc<State>) -> anyhow::Result<()> {
        tracing::info!("handle state at height: {}", state.context.height);
        // Update shared state
        self.shared_state.perp_books = state.perp_books.clone();
        self.shared_state.spot_books = state.spot_books.clone();
        self.shared_state.perp_meta = state.perp_meta.clone();
        self.shared_state.spot_meta = state.spot_meta.clone();

        // Update current block
        let cur_block = self.shared_state.cur_block;
        self.shared_state.cur_block = state.context.height;
        self.shared_state.cur_block_timestamp = state.context.time.and_utc().timestamp_millis();

        // Clear deltas
        self.shared_state.delta_perp_idxs.clear();
        self.shared_state.delta_spot_idxs.clear();

        // Chase blocks if we were behind
        if cur_block > self.shared_state.cur_block {
            self.chase_block(cur_block, true)?;
        }

        // Full persist after state update
        self.persist(true).await?;

        Ok(())
    }

    fn handle_block_update(
        &mut self,
        order_status: &HyperBlock<OrderStatusEvent>,
        order_diff: &HyperBlock<RawBookDiffEvent>,
    ) -> anyhow::Result<i64> {
        tracing::debug!(
            "Applying update for block {} with {} status events and {} diff events",
            order_status.block_number,
            order_status.events.len(),
            order_diff.events.len()
        );

        // Apply update to perp books and collect deltas
        match self.shared_state.perp_books.apply_update(
            order_status,
            order_diff,
            &self.shared_state.perp_meta,
        ) {
            Ok(deltas) => {
                self.shared_state.delta_perp_idxs.extend(deltas);
            }
            Err(e) => {
                tracing::error!("Failed to apply update to perp books: {}", e);
            }
        }

        // Apply update to spot books and collect deltas
        match self.shared_state.spot_books.apply_update(
            order_status,
            order_diff,
            &self.shared_state.spot_meta,
        ) {
            Ok(deltas) => {
                self.shared_state.delta_spot_idxs.extend(deltas);
            }
            Err(e) => {
                tracing::error!("Failed to apply update to spot books: {}", e);
            }
        }

        // Return the latest timestamp
        Ok(order_status
            .block_time
            .and_utc()
            .timestamp_millis()
            .max(order_diff.block_time.and_utc().timestamp_millis()))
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

        for i in (cur_block + 1)..=block_number {
            // Check if we have both order_status and order_diff for this block
            let has_status = self.order_status_cache.get(i).is_some();
            let has_diff = self.order_diff_cache.get(i).is_some();

            if has_status && has_diff {
                // Check if this block is sequential
                if i != self.shared_state.cur_block + 1 {
                    tracing::warn!(
                        "Applying non-sequential block: expected {}, got {} (gap: {})",
                        self.shared_state.cur_block + 1,
                        i,
                        i as i64 - (self.shared_state.cur_block + 1) as i64
                    );
                }

                // Clone the blocks to avoid borrow checker issues
                let order_status = self.order_status_cache.get(i).cloned().unwrap();
                let order_diff = self.order_diff_cache.get(i).cloned().unwrap();

                match self.handle_block_update(&order_status, &order_diff) {
                    Ok(timestamp) => {
                        latest_timestamp = latest_timestamp.max(timestamp);
                        // Update cur_block after successfully applying this block
                        self.shared_state.cur_block = i;
                    }
                    Err(e) => {
                        tracing::error!("Failed to handle block update for block {}: {}", i, e);
                    }
                }
            } else {
                // If we don't have both blocks, skip this iteration
                tracing::debug!(
                    "Missing block data for block {}: status={} diff={}",
                    i,
                    has_status,
                    has_diff
                );
            }
        }

        self.shared_state.cur_block = block_number;
        self.shared_state.cur_block_timestamp = latest_timestamp;

        Ok(())
    }

    async fn persist(&mut self, full_persist: bool) -> anyhow::Result<()> {
        let now = std::time::Instant::now();
        let block_number = self.shared_state.cur_block;
        let books = &self.shared_state.perp_books;
        let spot_books = &self.shared_state.spot_books;
        let meta = &self.shared_state.perp_meta;
        let spot_meta = &self.shared_state.spot_meta;
        let timestamp = self.shared_state.cur_block_timestamp;

        let converted_books = if full_persist {
            // Full persist: convert all books
            let mut all_books = Vec::new();
            let perp_books = PerpsBooks::convert_books_to_perp_books(books, timestamp, meta);
            let spot_books_converted =
                SpotBooks::convert_books_to_spot_books(spot_books, timestamp, spot_meta);

            all_books.extend(perp_books);
            all_books.extend(spot_books_converted);

            all_books
        } else {
            // Delta persist: only convert books with deltas
            let delta_perp_idxs: Vec<u16> = self.shared_state.delta_perp_idxs.drain().collect();
            let delta_spot_idxs: Vec<u64> = self.shared_state.delta_spot_idxs.drain().collect();

            if delta_perp_idxs.is_empty() && delta_spot_idxs.is_empty() {
                tracing::debug!("No deltas to persist at block {}", block_number);
                return Ok(());
            }

            let mut delta_books = Vec::new();

            // Convert perp books with deltas
            for &asset_idx in &delta_perp_idxs {
                if let (Some(universe_item), Some(book_orders)) = (
                    meta.get_universe_by_asset_id(asset_idx as u64),
                    books.get_book_orders(asset_idx),
                ) {
                    let book = PerpsBooks::convert_single_perp_book(
                        &universe_item.name,
                        book_orders,
                        universe_item.sz_decimals as u8,
                        timestamp,
                    );
                    delta_books.push(book);
                }
            }

            // Convert spot books with deltas
            for &asset_idx in &delta_spot_idxs {
                if let Some(book_orders) = spot_books.get_book_orders(asset_idx) &&
                    let Some(token) =
                        spot_meta.tokens.iter().find(|t| t.spots.contains(&asset_idx))
                {
                    let book = SpotBooks::convert_single_spot_book(
                        &spot_meta.universe[asset_idx as usize].name,
                        book_orders,
                        token.sz_decimals,
                        timestamp,
                    );

                    delta_books.push(book);
                }
            }

            delta_books
        };

        let convert_time = now.elapsed();
        if converted_books.is_empty() {
            return Ok(());
        }

        let len = converted_books.len();

        // Use batch write for better performance (single Redis pipeline)
        let redis_client = get_redis().await;
        if let Err(e) = redis_client.set_snapshots(&converted_books).await {
            tracing::error!("Failed to batch write {} books: {}", len, e);
            return Err(e.into());
        }

        tracing::info!(
            "Persisted {} books to Redis at block {} in convert time: {}ms and total time: {}ms",
            len,
            block_number,
            convert_time.as_millis(),
            now.elapsed().as_millis()
        );

        Ok(())
    }
}
