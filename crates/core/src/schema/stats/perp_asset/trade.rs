use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct PerpAssetTradeStatistic {
    pub best_perp_id: String,
    pub latest_px: f64,
    pub volume: f64,
    pub buy_volume: f64,
    pub sell_volume: f64,
    pub txns: u64,
    pub buy_txns: u64,
    pub sell_txns: u64,
    pub makers: u64,
    pub buyers: u64,
    pub sellers: u64,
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

    /// Row struct for ClickHouse deserialization
    #[derive(Debug, Clone, clickhouse::Row, serde::Deserialize)]
    struct PerpAssetTradeStatRow {
        network: String,
        asset_id: String,
        updated_at: i64,
        best_perp_id: String,
        latest_px: f64,
        volume: f64,
        buy_volume: f64,
        sell_volume: f64,
        txns: u64,
        buy_txns: u64,
        sell_txns: u64,
        makers: u64,
        buyers: u64,
        sellers: u64,
        is_current: bool,
    }

    impl PerpAssetTradeStatRow {
        fn into_stat(self) -> PerpAssetTradeStatistic {
            PerpAssetTradeStatistic {
                best_perp_id: self.best_perp_id,
                latest_px: self.latest_px,
                volume: self.volume,
                buy_volume: self.buy_volume,
                sell_volume: self.sell_volume,
                txns: self.txns,
                buy_txns: self.buy_txns,
                sell_txns: self.sell_txns,
                makers: self.makers,
                buyers: self.buyers,
                sellers: self.sellers,
            }
        }
    }

    /// Max IDs per batch to avoid SQL query length limits
    const BATCH_SIZE: usize = 500;

    impl ClickHouseClient {
        /// Get IDs of perp assets that were updated within [from_ts, to_ts].
        pub async fn get_recent_perp_asset_trade_ids(
            &self,
            from_ts: i64,
            to_ts: i64,
        ) -> Result<Vec<PerpAssetId>> {
            let sql = r#"
                SELECT network, asset_id
                FROM perp_asset_trade_statistic_5m
                GROUP BY network, asset_id
                HAVING maxMerge(updated_at) >= ? AND maxMerge(updated_at) <= ?
            "#;

            let rows =
                self.client.query(sql).bind(from_ts).bind(to_ts).fetch_all::<PerpAssetId>().await?;

            Ok(rows)
        }

        /// Get perp asset trade statistics for specific asset IDs.
        /// Returns current and previous window stats based on the timeframe.
        /// IDs are processed in batches to avoid SQL query length limits.
        pub async fn get_perp_asset_trade_statistics_by_ids(
            &self,
            ids: &[PerpAssetId],
            tf: Timeframe,
        ) -> Result<Vec<Windowed<PerpAssetId, PerpAssetTradeStatistic>>> {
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
                        format!("(a.network = '{}' AND a.asset_id = '{}')", id.network, id.asset_id)
                    })
                    .collect();
                let id_filter = id_conditions.join(" OR ");

                // 使用 UNION ALL 返回 current 和 previous 两行
                // 关键优化: 添加时间范围过滤，避免扫描全表
                let sql = format!(
                    r#"
                    -- Current window (last tf_secs seconds)
                    SELECT
                        a.network,
                        a.asset_id,
                        maxMerge(a.updated_at) AS updated_at,
                        argMaxMerge(a.best_perp_id) AS best_perp_id,
                        argMaxMerge(a.px) AS latest_px,
                        sumMerge(a.volume) AS volume,
                        sumMerge(a.buy_volume) AS buy_volume,
                        sumMerge(a.sell_volume) AS sell_volume,
                        countMerge(a.txns) AS txns,
                        sumMerge(a.buy_txns) AS buy_txns,
                        sumMerge(a.sell_txns) AS sell_txns,
                        uniqMerge(a.makers) AS makers,
                        uniqMerge(a.buyers) AS buyers,
                        uniqMerge(a.sellers) AS sellers,
                        true AS is_current
                    FROM perp_asset_trade_statistic_5m AS a
                    WHERE ({id_filter})
                      AND a.ts >= now() - INTERVAL {tf_secs} SECOND
                    GROUP BY a.network, a.asset_id

                    UNION ALL

                    -- Previous window (tf_secs to 2*tf_secs seconds ago)
                    SELECT
                        a.network,
                        a.asset_id,
                        maxMerge(a.updated_at) AS updated_at,
                        argMaxMerge(a.best_perp_id) AS best_perp_id,
                        argMaxMerge(a.px) AS latest_px,
                        sumMerge(a.volume) AS volume,
                        sumMerge(a.buy_volume) AS buy_volume,
                        sumMerge(a.sell_volume) AS sell_volume,
                        countMerge(a.txns) AS txns,
                        sumMerge(a.buy_txns) AS buy_txns,
                        sumMerge(a.sell_txns) AS sell_txns,
                        uniqMerge(a.makers) AS makers,
                        uniqMerge(a.buyers) AS buyers,
                        uniqMerge(a.sellers) AS sellers,
                        false AS is_current
                    FROM perp_asset_trade_statistic_5m AS a
                    WHERE ({id_filter})
                      AND a.ts >= now() - INTERVAL {tf_secs2} SECOND
                      AND a.ts < now() - INTERVAL {tf_secs} SECOND
                    GROUP BY a.network, a.asset_id
                    "#,
                    tf_secs = tf_secs,
                    tf_secs2 = tf_secs * 2,
                    id_filter = id_filter,
                );

                let rows = self.client.query(&sql).fetch_all::<PerpAssetTradeStatRow>().await?;

                // Group rows by ID, collect current/previous pairs
                let mut map: HashMap<
                    (String, String),
                    (Option<PerpAssetTradeStatRow>, Option<PerpAssetTradeStatRow>),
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
        /// Upsert trade statistics into the perp_asset_statistic wide table.
        /// Only updates trade-related columns (best_perp_id, latest_px, volume, buy_volume,
        /// sell_volume, txns, buy_txns, sell_txns, makers, buyers, sellers).
        pub async fn upsert_windowed_perp_asset_trade_statistics(
            self,
            statistics: &[Windowed<PerpAssetId, PerpAssetTradeStatistic>],
        ) -> Result<()>
        where
            E: Copy,
        {
            if statistics.is_empty() {
                return Ok(());
            }

            let deduped = dedup_windowed(statistics);
            // 16 columns → 65535/16 ≈ 4095, use 4000 for safety
            let chunk_size = 4000;

            for chunk in deduped.chunks(chunk_size) {
                // Flatten to (is_current, windowed_ref) pairs
                let rows: Vec<_> = chunk.iter().flat_map(|w| [(true, *w), (false, *w)]).collect();

                // Insert into wide table, only updating trade columns on conflict
                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                    "INSERT INTO perp_asset_statistic (network, asset_id, timeframe, is_current, updated_at, best_perp_id, latest_px, volume, buy_volume, sell_volume, txns, buy_txns, sell_txns, makers, buyers, sellers) ",
                );

                qb.push_values(rows, |mut b, (is_current, w)| {
                    let stat = if is_current { &w.current } else { &w.previous };
                    b.push_bind(&w.key.network)
                        .push_bind(&w.key.asset_id)
                        .push_bind(w.tf.as_str())
                        .push_bind(is_current)
                        .push_bind(w.updated_at)
                        .push_bind(&stat.best_perp_id)
                        .push_bind(stat.latest_px)
                        .push_bind(stat.volume)
                        .push_bind(stat.buy_volume)
                        .push_bind(stat.sell_volume)
                        .push_bind(stat.txns as i64)
                        .push_bind(stat.buy_txns as i64)
                        .push_bind(stat.sell_txns as i64)
                        .push_bind(stat.makers as i64)
                        .push_bind(stat.buyers as i64)
                        .push_bind(stat.sellers as i64);
                });

                // Only update trade columns on conflict
                qb.push(
                    " ON CONFLICT (network, asset_id, timeframe, is_current) DO UPDATE SET \
                    updated_at = GREATEST(perp_asset_statistic.updated_at, EXCLUDED.updated_at), \
                    best_perp_id = EXCLUDED.best_perp_id, \
                    latest_px = EXCLUDED.latest_px, \
                    volume = EXCLUDED.volume, \
                    buy_volume = EXCLUDED.buy_volume, \
                    sell_volume = EXCLUDED.sell_volume, \
                    txns = EXCLUDED.txns, \
                    buy_txns = EXCLUDED.buy_txns, \
                    sell_txns = EXCLUDED.sell_txns, \
                    makers = EXCLUDED.makers, \
                    buyers = EXCLUDED.buyers, \
                    sellers = EXCLUDED.sellers",
                );

                qb.build().execute(self.executor).await?;
            }
            Ok(())
        }
    }
}
