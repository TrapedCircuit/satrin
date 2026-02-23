use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct PerpAssetPositionStatistic {
    // Long position stats
    pub long_ntl: f64,
    pub long_size: f64,
    pub long_traders: u64,
    pub long_entry_avg: f64,
    pub long_pnl: f64,
    pub long_liq_px_dist: f64,

    // Short position stats
    pub short_ntl: f64,
    pub short_size: f64,
    pub short_traders: u64,
    pub short_entry_avg: f64,
    pub short_pnl: f64,
    pub short_liq_px_dist: f64,
}

#[cfg(feature = "datahub")]
pub mod ch_impl {
    use super::*;
    use crate::{
        datahub::{clickhouse::ClickHouseClient, error::Result},
        schema::stats::{Windowed, perp_asset::PerpAssetId},
        types::timeframe::Timeframe,
    };
    use std::collections::HashMap;

    /// Max IDs per batch to avoid SQL query length limits
    const BATCH_SIZE: usize = 500;

    /// Row struct for ClickHouse deserialization
    #[derive(Debug, Clone, clickhouse::Row, serde::Deserialize)]
    struct PerpAssetPositionStatRow {
        network: String,
        asset_id: String,
        updated_at: i64,
        long_ntl: f64,
        long_size: f64,
        long_traders: u64,
        long_entry_avg: f64,
        long_pnl: f64,
        long_liq_px_dist: f64,
        short_ntl: f64,
        short_size: f64,
        short_traders: u64,
        short_entry_avg: f64,
        short_pnl: f64,
        short_liq_px_dist: f64,
        is_current: bool,
    }

    impl PerpAssetPositionStatRow {
        fn into_stat(self) -> PerpAssetPositionStatistic {
            PerpAssetPositionStatistic {
                long_ntl: self.long_ntl,
                long_size: self.long_size,
                long_traders: self.long_traders,
                long_entry_avg: self.long_entry_avg,
                long_pnl: self.long_pnl,
                long_liq_px_dist: self.long_liq_px_dist,
                short_ntl: self.short_ntl,
                short_size: self.short_size,
                short_traders: self.short_traders,
                short_entry_avg: self.short_entry_avg,
                short_pnl: self.short_pnl,
                short_liq_px_dist: self.short_liq_px_dist,
            }
        }
    }

    impl ClickHouseClient {
        /// Get IDs of perp assets that were updated within [from_ts, to_ts].
        pub async fn get_recent_perp_asset_position_ids(
            &self,
            from_ts: i64,
            to_ts: i64,
        ) -> Result<Vec<PerpAssetId>> {
            let sql = r#"
                SELECT network, asset_id
                FROM perp_asset_position_statistic_5m
                WHERE ts >= now() - INTERVAL 8 DAY
                GROUP BY network, asset_id
                HAVING maxMerge(updated_at) >= ? AND maxMerge(updated_at) <= ?
            "#;

            let rows =
                self.client.query(sql).bind(from_ts).bind(to_ts).fetch_all::<PerpAssetId>().await?;

            Ok(rows)
        }

        /// Get perp asset position statistics for specific asset IDs.
        /// - Current: latest aggregated position stats for the given assets
        /// - Previous: aggregated position stats at (current.ts - timeframe)
        ///
        /// IDs are processed in batches to avoid SQL query length limits.
        pub async fn get_perp_asset_position_statistics_by_ids(
            &self,
            ids: &[PerpAssetId],
            tf: Timeframe,
        ) -> Result<Vec<Windowed<PerpAssetId, PerpAssetPositionStatistic>>> {
            if ids.is_empty() {
                return Ok(vec![]);
            }

            let tf_secs = tf.duration_secs();
            let mut all_results = Vec::with_capacity(ids.len());

            // Process in batches to avoid SQL query length limits
            for chunk in ids.chunks(BATCH_SIZE) {
                // Build WHERE clause for IDs
                let id_conditions: Vec<String> = chunk
                    .iter()
                    .map(|id| {
                        format!("(network = '{}' AND asset_id = '{}')", id.network, id.asset_id)
                    })
                    .collect();
                let id_filter = id_conditions.join(" OR ");

                // 只需要 2 倍 timeframe 的 lookback，不需要 8 天
                // 因为 position 是快照数据，只需要 current 和 previous 两个时间点
                let lookback_secs = tf_secs * 2;
                // Note: traders uses uniqMerge (changed from countMerge)
                // liq_px_size uses sumMerge (cascaded from perp level)
                let sql = format!(
                    r#"
                    WITH latest AS (
                        SELECT network, asset_id, max(ts) AS max_ts
                        FROM perp_asset_position_statistic_5m
                        WHERE ({id_filter}) AND ts >= now() - INTERVAL {lookback_secs} SECOND
                        GROUP BY network, asset_id
                    )
                    -- Current rows
                    SELECT
                        s.network, s.asset_id,
                        toInt64(toUnixTimestamp(s.ts) * 1000) AS updated_at,
                        sumMerge(s.long_ntl) AS long_ntl,
                        sumMerge(s.long_size) AS long_size,
                        uniqMerge(s.long_traders) AS long_traders,
                        COALESCE(sumMerge(s.long_entry_sum) / nullIf(sumMerge(s.long_size_for_entry), 0), 0) AS long_entry_avg,
                        sumMerge(s.long_pnl) AS long_pnl,
                        COALESCE(1 - sumMerge(s.long_liq_px_sum) / nullIf(sumMerge(s.long_liq_ntl), 0), 0) AS long_liq_px_dist,
                        sumMerge(s.short_ntl) AS short_ntl,
                        sumMerge(s.short_size) AS short_size,
                        uniqMerge(s.short_traders) AS short_traders,
                        COALESCE(sumMerge(s.short_entry_sum) / nullIf(sumMerge(s.short_size_for_entry), 0), 0) AS short_entry_avg,
                        sumMerge(s.short_pnl) AS short_pnl,
                        COALESCE(sumMerge(s.short_liq_px_sum) / nullIf(sumMerge(s.short_liq_ntl), 0) - 1, 0) AS short_liq_px_dist,
                        true AS is_current
                    FROM perp_asset_position_statistic_5m s
                    INNER JOIN latest l ON s.network = l.network AND s.asset_id = l.asset_id AND s.ts = l.max_ts
                    GROUP BY s.network, s.asset_id, s.ts

                    UNION ALL

                    -- Previous rows (latest before max_ts - timeframe, with time bound)
                    SELECT
                        s.network, s.asset_id,
                        toInt64(toUnixTimestamp(s.ts) * 1000) AS updated_at,
                        sumMerge(s.long_ntl) AS long_ntl,
                        sumMerge(s.long_size) AS long_size,
                        uniqMerge(s.long_traders) AS long_traders,
                        COALESCE(sumMerge(s.long_entry_sum) / nullIf(sumMerge(s.long_size_for_entry), 0), 0) AS long_entry_avg,
                        sumMerge(s.long_pnl) AS long_pnl,
                        COALESCE(1 - sumMerge(s.long_liq_px_sum) / nullIf(sumMerge(s.long_liq_ntl), 0), 0) AS long_liq_px_dist,
                        sumMerge(s.short_ntl) AS short_ntl,
                        sumMerge(s.short_size) AS short_size,
                        uniqMerge(s.short_traders) AS short_traders,
                        COALESCE(sumMerge(s.short_entry_sum) / nullIf(sumMerge(s.short_size_for_entry), 0), 0) AS short_entry_avg,
                        sumMerge(s.short_pnl) AS short_pnl,
                        COALESCE(sumMerge(s.short_liq_px_sum) / nullIf(sumMerge(s.short_liq_ntl), 0) - 1, 0) AS short_liq_px_dist,
                        false AS is_current
                    FROM perp_asset_position_statistic_5m s
                    INNER JOIN latest l ON s.network = l.network AND s.asset_id = l.asset_id
                    WHERE s.ts <= l.max_ts - INTERVAL {tf_secs} SECOND
                        AND s.ts >= l.max_ts - INTERVAL {lookback_secs} SECOND
                    GROUP BY s.network, s.asset_id, s.ts
                    ORDER BY s.network, s.asset_id, s.ts DESC
                    LIMIT 1 BY s.network, s.asset_id
                    "#,
                    id_filter = id_filter,
                    tf_secs = tf_secs,
                    lookback_secs = lookback_secs,
                );

                let rows = self.client.query(&sql).fetch_all::<PerpAssetPositionStatRow>().await?;

                // Group rows by ID, collect current/previous pairs
                let mut map: HashMap<
                    (String, String),
                    (Option<PerpAssetPositionStatRow>, Option<PerpAssetPositionStatRow>),
                > = HashMap::new();
                for row in rows {
                    let key = (row.network.clone(), row.asset_id.clone());
                    let entry = map.entry(key).or_insert((None, None));
                    if row.is_current {
                        entry.0 = Some(row);
                    } else {
                        entry.1 = Some(row);
                    }
                }

                // Convert to Windowed
                for ((network, asset_id), (current, previous)) in map {
                    if let Some(cur) = current {
                        let updated_at = cur.updated_at;
                        let cur_stat = cur.into_stat();
                        let prev_stat =
                            previous.map(|p| p.into_stat()).unwrap_or_else(|| cur_stat.clone());
                        all_results.push(Windowed {
                            key: PerpAssetId { network, asset_id },
                            tf,
                            updated_at,
                            current: cur_stat,
                            previous: prev_stat,
                        });
                    }
                }
            }

            Ok(all_results)
        }
    }
}

#[cfg(feature = "datahub")]
pub mod pg_impl {
    use super::*;
    use crate::{
        datahub::{error::Result, postgres::PgHandle},
        schema::stats::{Windowed, dedup_windowed, perp_asset::PerpAssetId},
    };
    use sqlx::{PgExecutor, Postgres, QueryBuilder};

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        /// Upsert position statistics into the perp_asset_statistic wide table.
        /// Only updates position-related columns (long_ntl, long_size, long_traders,
        /// long_entry_avg, long_pnl, long_liq_px_dist, short_ntl, short_size, short_traders,
        /// short_entry_avg, short_pnl, short_liq_px_dist).
        pub async fn upsert_windowed_perp_asset_position_statistics(
            self,
            statistics: &[Windowed<PerpAssetId, PerpAssetPositionStatistic>],
        ) -> Result<()>
        where
            E: Copy,
        {
            if statistics.is_empty() {
                return Ok(());
            }

            let deduped = dedup_windowed(statistics);
            // 17 columns → 65535/17 ≈ 3855, use 3800 for safety
            let chunk_size = 3800;

            for chunk in deduped.chunks(chunk_size) {
                // Flatten to (is_current, windowed_ref) pairs
                let rows: Vec<_> = chunk.iter().flat_map(|w| [(true, *w), (false, *w)]).collect();

                // Insert into wide table, only updating position columns on conflict
                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                    "INSERT INTO perp_asset_statistic (network, asset_id, timeframe, is_current, updated_at, long_ntl, long_size, long_traders, long_entry_avg, long_pnl, long_liq_px_dist, short_ntl, short_size, short_traders, short_entry_avg, short_pnl, short_liq_px_dist) ",
                );

                qb.push_values(rows, |mut b, (is_current, w)| {
                    let stat = if is_current { &w.current } else { &w.previous };
                    b.push_bind(&w.key.network)
                        .push_bind(&w.key.asset_id)
                        .push_bind(w.tf.as_str())
                        .push_bind(is_current)
                        .push_bind(w.updated_at)
                        .push_bind(stat.long_ntl)
                        .push_bind(stat.long_size)
                        .push_bind(stat.long_traders as i64)
                        .push_bind(stat.long_entry_avg)
                        .push_bind(stat.long_pnl)
                        .push_bind(stat.long_liq_px_dist)
                        .push_bind(stat.short_ntl)
                        .push_bind(stat.short_size)
                        .push_bind(stat.short_traders as i64)
                        .push_bind(stat.short_entry_avg)
                        .push_bind(stat.short_pnl)
                        .push_bind(stat.short_liq_px_dist);
                });

                // Only update position columns on conflict
                qb.push(
                    " ON CONFLICT (network, asset_id, timeframe, is_current) DO UPDATE SET \
                    updated_at = GREATEST(perp_asset_statistic.updated_at, EXCLUDED.updated_at), \
                    long_ntl = EXCLUDED.long_ntl, \
                    long_size = EXCLUDED.long_size, \
                    long_traders = EXCLUDED.long_traders, \
                    long_entry_avg = EXCLUDED.long_entry_avg, \
                    long_pnl = EXCLUDED.long_pnl, \
                    long_liq_px_dist = EXCLUDED.long_liq_px_dist, \
                    short_ntl = EXCLUDED.short_ntl, \
                    short_size = EXCLUDED.short_size, \
                    short_traders = EXCLUDED.short_traders, \
                    short_entry_avg = EXCLUDED.short_entry_avg, \
                    short_pnl = EXCLUDED.short_pnl, \
                    short_liq_px_dist = EXCLUDED.short_liq_px_dist",
                );

                qb.build().execute(self.executor).await?;
            }
            Ok(())
        }
    }
}
