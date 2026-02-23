use std::time::Duration;

use satrin_core::types::timeframe::Timeframe;
use tokio::task::JoinHandle;
use tracing::{error, info};

use crate::utils::{get_clickhouse, get_postgres};

/// Timeframes to aggregate statistics for
const TIMEFRAMES: &[Timeframe] =
    &[Timeframe::M15, Timeframe::M30, Timeframe::H1, Timeframe::H4, Timeframe::D1, Timeframe::D7];

pub struct SpotStatisticAggregator;

impl SpotStatisticAggregator {
    pub fn run() -> JoinHandle<()> {
        tokio::spawn(async move {
            info!("SpotStatisticAggregator started");

            // Stagger start to avoid running heavy queries at the same time as
            // PerpStatisticAggregator
            tokio::time::sleep(Duration::from_secs(30)).await;

            let now = chrono::Utc::now().timestamp_millis();
            // First run: full aggregation from max timeframe (7d) ago
            let mut last_ts = now - Timeframe::D7.duration_ms();

            loop {
                let now = chrono::Utc::now().timestamp_millis();

                match Self::aggregate_all(&mut last_ts, now).await {
                    Ok(()) => last_ts = now,
                    Err(e) => error!("SpotStatisticAggregator failed: {:?}", e),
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

        // Step 1: Get trade IDs (state queries no longer need separate ID fetch)
        let (pool_trade_ids, token_trade_ids) = tokio::try_join!(
            ch.get_recent_pool_trade_ids(from_ts, to_ts),
            ch.get_recent_token_trade_ids(from_ts, to_ts),
        )?;

        // Step 2: For each timeframe, get stats and upsert
        // State queries now use optimized merged query (no separate ID fetch needed)
        for &tf in TIMEFRAMES {
            let now = std::time::Instant::now();
            // Get statistics - run sequentially to reduce memory pressure
            // Each query with uniqMerge can use 300-500MB, parallel execution caused OOM
            let pool_trade_stats = ch.get_pool_trade_statistics_by_ids(&pool_trade_ids, tf).await?;
            let token_trade_stats =
                ch.get_token_trade_statistics_by_ids(&token_trade_ids, tf).await?;
            let pool_state_stats = ch.get_recent_pool_state_statistics(from_ts, to_ts, tf).await?;
            let token_state_stats =
                ch.get_recent_token_state_statistics(from_ts, to_ts, tf).await?;

            let get_stats_elapsed = now.elapsed();

            let total_upsert = pool_trade_stats.len() +
                pool_state_stats.len() +
                token_trade_stats.len() +
                token_state_stats.len();
            // Skip if nothing to upsert
            if total_upsert == 0 {
                tracing::warn!("No spot statistics to upsert for timeframe: {}", tf);
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }

            // Upsert to PostgreSQL
            // Note: pool_trade and pool_state both write to pool_statistic table,
            // token_trade and token_state both write to token_statistic table.
            // Sequential upsert per table to avoid deadlock, but different tables can run in
            // parallel.
            tokio::try_join!(
                async {
                    pg.query().upsert_windowed_pool_trade_statistics(&pool_trade_stats).await?;
                    pg.query().upsert_windowed_pool_state_statistics(&pool_state_stats).await
                },
                async {
                    pg.query().upsert_windowed_token_trade_statistics(&token_trade_stats).await?;
                    pg.query().upsert_windowed_token_state_statistics(&token_state_stats).await
                },
            )?;

            let total_elapsed = now.elapsed();
            let upsert_elapsed = total_elapsed - get_stats_elapsed;

            tracing::info!(
                tf = %tf,
                total = ?total_elapsed,
                get_stats = ?get_stats_elapsed,
                upsert = ?upsert_elapsed,
                pool_trade = pool_trade_stats.len(),
                pool_state = pool_state_stats.len(),
                token_trade = token_trade_stats.len(),
                token_state = token_state_stats.len(),
                "SpotStatisticAggregator done"
            );
        }

        *last_ts = to_ts;

        Ok(())
    }
}
