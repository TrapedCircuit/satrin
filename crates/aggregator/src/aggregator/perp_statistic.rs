use std::time::Duration;

use satrin_core::types::timeframe::Timeframe;
use tokio::task::JoinHandle;
use tracing::{error, info};

use crate::utils::{get_clickhouse, get_postgres};

/// Timeframes to aggregate statistics for
const TIMEFRAMES: &[Timeframe] =
    &[Timeframe::M15, Timeframe::M30, Timeframe::H1, Timeframe::H4, Timeframe::D1, Timeframe::D7];

pub struct PerpStatisticAggregator;

impl PerpStatisticAggregator {
    pub fn run() -> JoinHandle<()> {
        tokio::spawn(async move {
            info!("PerpStatisticAggregator started");

            let now = chrono::Utc::now().timestamp_millis();
            // First run: full aggregation from max timeframe (7d) ago
            let mut last_ts = now - Timeframe::D7.duration_ms();

            loop {
                let now = chrono::Utc::now().timestamp_millis();

                if let Err(e) = Self::aggregate_all(&mut last_ts, now).await {
                    error!("PerpStatisticAggregator failed: {:?}", e);
                }

                // After first run, poll every second for incremental updates
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        })
    }

    async fn aggregate_all(last_ts: &mut i64, to_ts: i64) -> anyhow::Result<()> {
        let ch = get_clickhouse().await;
        let pg = get_postgres().await;

        let from_ts = *last_ts;

        // Step 1: Get IDs for trade only (state and position use optimized queries)
        let (perp_trade_ids, asset_trade_ids, asset_position_ids) = tokio::try_join!(
            ch.get_recent_perp_trade_ids(from_ts, to_ts),
            ch.get_recent_perp_asset_trade_ids(from_ts, to_ts),
            ch.get_recent_perp_asset_position_ids(from_ts, to_ts),
        )?;

        // Step 2: For each timeframe, get stats and upsert
        // State and position queries use optimized merged queries (no separate ID fetch needed)
        for &tf in TIMEFRAMES {
            let now = std::time::Instant::now();
            // Get statistics - run sequentially to reduce memory pressure
            // Each query with uniqMerge can use 300-500MB, parallel execution caused OOM
            let perp_trade = ch.get_perp_trade_statistics_by_ids(&perp_trade_ids, tf).await?;
            let perp_state = ch.get_recent_perp_state_statistics(from_ts, to_ts, tf).await?;
            let perp_position_res =
                ch.get_recent_perp_position_statistics(from_ts, to_ts, tf).await?;
            let asset_trade =
                ch.get_perp_asset_trade_statistics_by_ids(&asset_trade_ids, tf).await?;
            let asset_state = ch.get_recent_perp_asset_state_statistics(from_ts, to_ts, tf).await?;
            let asset_position =
                ch.get_perp_asset_position_statistics_by_ids(&asset_position_ids, tf).await?;

            let (perp_position_all, perp_position_lb) = perp_position_res;

            let get_stats_elapsed = now.elapsed();

            let total_upsert = perp_trade.len() +
                perp_state.len() +
                perp_position_all.len() +
                perp_position_lb.len() +
                asset_trade.len() +
                asset_state.len() +
                asset_position.len();

            // Skip if nothing to upsert
            if total_upsert == 0 {
                tracing::warn!("No perp statistics to upsert for timeframe: {}", tf);
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }

            // Upsert to PostgreSQL
            // Note: perp_position_all and perp_position_lb go to the same table,
            // so we merge them to avoid deadlock from concurrent upserts
            let mut perp_position_merged = perp_position_all.clone();
            perp_position_merged.extend(perp_position_lb.clone());

            // Group by target table to avoid deadlock:
            // - perp_trade, perp_state → perp_statistic (sequential)
            // - asset_trade, asset_state, asset_position → perp_asset_statistic (sequential)
            // - perp_position → perp_position_statistic (independent)
            tokio::try_join!(
                async {
                    pg.query().upsert_windowed_perp_trade_statistics(&perp_trade).await?;
                    pg.query().upsert_windowed_perp_state_statistics(&perp_state).await
                },
                pg.query().upsert_windowed_perp_position_statistics(&perp_position_merged),
                async {
                    pg.query().upsert_windowed_perp_asset_trade_statistics(&asset_trade).await?;
                    pg.query().upsert_windowed_perp_asset_state_statistics(&asset_state).await?;
                    pg.query().upsert_windowed_perp_asset_position_statistics(&asset_position).await
                },
            )?;

            let total_elapsed = now.elapsed();
            let upsert_elapsed = total_elapsed - get_stats_elapsed;

            tracing::info!(
                tf = %tf,
                total = ?total_elapsed,
                get_stats = ?get_stats_elapsed,
                upsert = ?upsert_elapsed,
                perp_trade = perp_trade.len(),
                perp_state = perp_state.len(),
                perp_pos_all = perp_position_all.len(),
                perp_pos_lb = perp_position_lb.len(),
                asset_trade = asset_trade.len(),
                asset_state = asset_state.len(),
                asset_pos = asset_position.len(),
                "PerpStatisticAggregator done"
            );
        }

        *last_ts = to_ts;

        Ok(())
    }
}
