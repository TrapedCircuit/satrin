use std::path::PathBuf;

use crate::{
    types::{
        actions::AbciBlock,
        block::{
            HyperBlock, fill::NodeFillEvent, misc::MiscEvent, order_status::OrderStatusEvent,
            raw_book_diff::RawBookDiffEvent,
        },
    },
    utils::get_clickhouse,
    watcher::Upstream,
};
use satrin_core::{
    Store, rocksdb::RocksDB, schema::network::hyperliquid::Hyperliquid, singleton::Singleton,
    types::Exchange,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub mod state;
pub mod tailer;
use state::StateParser;
use tailer::BlockTailer;

pub(crate) type AsyncTx<T> = mpsc::Sender<T>;
pub(crate) type AsyncRx<T> = mpsc::Receiver<T>;

pub struct Parsers {
    pub state: StateParser,
    /// node fills
    pub node_fills: BlockTailer<HyperBlock<NodeFillEvent>>,
    pub latest_node_fills: BlockTailer<HyperBlock<NodeFillEvent>>,
    /// order status
    pub order_status: BlockTailer<HyperBlock<OrderStatusEvent>>,
    pub order_diff: BlockTailer<HyperBlock<RawBookDiffEvent>>,
    pub order_status_group: BlockTailer<HyperBlock<OrderStatusEvent>>,
    /// misc events
    pub misc_events: BlockTailer<HyperBlock<MiscEvent>>,
    pub latest_misc_events: BlockTailer<HyperBlock<MiscEvent>>,
    /// actions
    pub actions: BlockTailer<AbciBlock>,
    cancel: CancellationToken,
}

impl Parsers {
    pub fn new(upstream: &Upstream, cancel: CancellationToken) -> Self {
        // Subscribe to upstream watchers based on parser needs
        let abci_state_rx = upstream.abci_state.subscribe();
        let state = StateParser::new(abci_state_rx);

        let order_status_rx = upstream.order_status.subscribe();
        let order_status = BlockTailer::new(order_status_rx, cancel.clone(), "order_status");

        let node_fills_rx = upstream.node_fills.subscribe();
        let node_fills = BlockTailer::new(node_fills_rx, cancel.clone(), "node_fills");

        let latest_node_fills_rx = upstream.latest_node_fills.subscribe();
        let latest_node_fills =
            BlockTailer::new(latest_node_fills_rx, cancel.clone(), "latest_node_fills");

        let order_status_group_rx = upstream.order_status_group.subscribe();
        let order_status_group =
            BlockTailer::new(order_status_group_rx, cancel.clone(), "order_status_group");

        let misc_events_rx = upstream.misc_events.subscribe();
        let misc_events = BlockTailer::new(misc_events_rx, cancel.clone(), "misc_events");

        let latest_misc_events_rx = upstream.latest_misc_event.subscribe();
        let latest_misc_events =
            BlockTailer::new(latest_misc_events_rx, cancel.clone(), "latest_misc_events");

        let order_diff_rx = upstream.order_diff.subscribe();
        let order_diff = BlockTailer::new(order_diff_rx, cancel.clone(), "order_diff");

        let actions_rx = upstream.actions.subscribe();
        let actions = BlockTailer::new(actions_rx, cancel.clone(), "actions");

        Self {
            state,
            order_status,
            order_diff,
            node_fills,
            order_status_group,
            misc_events,
            latest_node_fills,
            latest_misc_events,
            actions,
            cancel,
        }
    }

    /// Run all parsers concurrently with internal subscription management
    pub async fn run(self) {
        // spawn node_fills parser first, avoid be blocked by state parser initialization
        let clickhouse = get_clickhouse().await;

        let node_fills_task = tokio::spawn(async move {
            let latest_timestamp_hour = {
                let perp_millis = clickhouse
                    .get_latest_exchange_trade_timestamp_millis(
                        Hyperliquid::EXCHANGE_NAME.to_string(),
                    )
                    .await
                    .expect("clickhouse");

                let spot_millis = clickhouse
                    .get_latest_exchange_trade_timestamp_millis(
                        Hyperliquid::EXCHANGE_NAME.to_string(),
                    )
                    .await
                    .expect("pg");

                // stage-1 filter, find min timestamp file that matches
                let millis = match (perp_millis, spot_millis) {
                    (Some(perp_millis), Some(spot_millis)) => perp_millis.min(spot_millis),
                    (Some(v), None) => v, // if no spot trades, based on perp trades
                    _ => 0,
                };
                millis / 3600 / 1000
            };
            let filter = move |file: &PathBuf| {
                let file_timestamp_hour =
                    crate::watcher::hourly_file_name_to_timestamp(file) / 3600;
                // tracing::info!(
                //     "db.hour {latest_timestamp_hour} vs. file.hour {file_timestamp_hour}"
                // );
                file_timestamp_hour >= latest_timestamp_hour
            };
            self.node_fills.with_path_filter(Box::new(filter)).run().await.unwrap();
        });

        // node_status depends on state initialization
        let (state_height, state_task) = self.state.start().await.unwrap();

        let latest_hour = {
            let millis = clickhouse
                .get_latest_exchange_trade_timestamp_millis(Hyperliquid::EXCHANGE_NAME.to_string())
                .await
                .expect("clickhouse")
                .unwrap_or(0);
            millis / 3600 / 1000
        };

        let order_status_group_task = tokio::spawn(async move {
            let filter = move |file: &PathBuf| {
                let file_timestamp_hour =
                    crate::watcher::hourly_file_name_to_timestamp(file) / 3600;
                file_timestamp_hour >= latest_hour
            };
            self.order_status_group.with_path_filter(Box::new(filter)).run().await.unwrap();
        });

        let misc_events_tasks = tokio::spawn(async move {
            let filter = move |file: &PathBuf| {
                let file_timestamp_hour =
                    crate::watcher::hourly_file_name_to_timestamp(file) / 3600;
                file_timestamp_hour >= latest_hour
            };
            self.misc_events.with_path_filter(Box::new(filter)).run().await.unwrap();
        });

        // latest parsers with state height optimization
        let latest_node_fills_task = tokio::spawn(async move {
            if let Err(e) = self.latest_node_fills.with_initial_height(state_height).run().await {
                tracing::error!("Latest node fills parser error: {}", e);
            }
        });

        let latest_order_status_task = tokio::spawn(async move {
            if let Err(e) = self.order_status.with_initial_height(state_height).run().await {
                tracing::error!("Order status parser error: {}", e);
            }
        });

        let latest_misc_events_task = tokio::spawn(async move {
            if let Err(e) = self.latest_misc_events.with_initial_height(state_height).run().await {
                tracing::error!("Latest misc events parser error: {}", e);
            }
        });

        let latest_order_diff_task = tokio::spawn(async move {
            if let Err(e) = self.order_diff.with_initial_height(state_height).run().await {
                tracing::error!("Order diff parser error: {}", e);
            }
        });

        let last_processed_round =
            RocksDB::open_singleton::<u64>("last_processed_round").load().unwrap().unwrap_or(0);
        let actions_task = tokio::spawn(async move {
            if let Err(e) = self.actions.with_initial_height(last_processed_round).run().await {
                tracing::error!("Actions parser error: {}", e);
            }
        });

        tokio::select! {
            _ = self.cancel.cancelled() => {
                tracing::info!("parsers cancelled");
            }
            _ = node_fills_task => {
                tracing::info!("Node fills parser stopped");
            }
            _ = latest_node_fills_task => {
                tracing::info!("Latest node fills parser stopped");
            }
            _ = state_task => {
                tracing::info!("State parser stopped");
            }
            _ = latest_order_status_task => {
                tracing::info!("Node status parser stopped");
            }
            _ = order_status_group_task => {
                tracing::info!("Order status group parser stopped");
            }
            _ = misc_events_tasks => {
                tracing::info!("Misc events parser stopped");
            }
            _ = latest_misc_events_task => {
                tracing::info!("Latest misc events parser stopped");
            }
            _ = latest_order_diff_task => {
                tracing::info!("Order diff parser stopped");
            }
            _ = actions_task => {
                tracing::info!("Actions parser stopped");
            }
        }

        tracing::info!("parsers stopped");
    }
}
