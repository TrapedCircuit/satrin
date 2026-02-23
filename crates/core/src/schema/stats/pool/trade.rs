use serde::{Deserialize, Serialize};

/// Pool statistic with a single timeframe's stats
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct PoolTradeStatistic {
    pub latest_px: f64,
    pub quote_px: f64,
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
        schema::stats::{Windowed, pool::PoolId},
        types::timeframe::Timeframe,
    };
    use std::collections::HashMap;

    /// Row struct for ClickHouse deserialization
    #[derive(Debug, Clone, clickhouse::Row, serde::Deserialize)]
    struct PoolTradeStatRow {
        network: String,
        exchange: String,
        pool_id: String,
        updated_at: i64,
        px: f64,
        quote_px: f64,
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

    impl PoolTradeStatRow {
        fn into_stat(self) -> PoolTradeStatistic {
            PoolTradeStatistic {
                latest_px: self.px,
                quote_px: self.quote_px,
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
        /// Get IDs of pools that were updated within [from_ts, to_ts].
        pub async fn get_recent_pool_trade_ids(
            &self,
            from_ts: i64,
            to_ts: i64,
        ) -> Result<Vec<PoolId>> {
            let sql = r#"
                SELECT network, exchange, pool_id
                FROM pool_trade_statistic_5m
                GROUP BY network, exchange, pool_id
                HAVING maxMerge(updated_at) >= ? AND maxMerge(updated_at) <= ?
            "#;

            let rows =
                self.client.query(sql).bind(from_ts).bind(to_ts).fetch_all::<PoolId>().await?;

            Ok(rows)
        }

        /// Get pool trade statistics for specific pool IDs.
        /// Returns current and previous window stats based on the timeframe.
        /// IDs are processed in batches to avoid SQL query length limits.
        pub async fn get_pool_trade_statistics_by_ids(
            &self,
            ids: &[PoolId],
            tf: Timeframe,
        ) -> Result<Vec<Windowed<PoolId, PoolTradeStatistic>>> {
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
                        format!(
                            "(p.network = '{}' AND p.exchange = '{}' AND p.pool_id = '{}')",
                            id.network, id.exchange, id.pool_id
                        )
                    })
                    .collect();
                let id_filter = id_conditions.join(" OR ");

                // 使用 UNION ALL 返回 current 和 previous 两行
                // 关键优化: 添加时间范围过滤，避免扫描全表
                let sql = format!(
                    r#"
                    -- Current window (last tf_secs seconds)
                    SELECT
                        p.network,
                        p.exchange,
                        p.pool_id,
                        maxMerge(p.updated_at) AS updated_at,
                        argMaxMerge(p.px) AS px,
                        argMaxMerge(p.quote_px) AS quote_px,
                        sumMerge(p.volume) AS volume,
                        sumMerge(p.buy_volume) AS buy_volume,
                        sumMerge(p.sell_volume) AS sell_volume,
                        countMerge(p.txns) AS txns,
                        sumMerge(p.buy_txns) AS buy_txns,
                        sumMerge(p.sell_txns) AS sell_txns,
                        uniqMerge(p.makers) AS makers,
                        uniqMerge(p.buyers) AS buyers,
                        uniqMerge(p.sellers) AS sellers,
                        true AS is_current
                    FROM pool_trade_statistic_5m AS p
                    WHERE ({id_filter})
                      AND p.ts >= now() - INTERVAL {tf_secs} SECOND
                    GROUP BY p.network, p.exchange, p.pool_id

                    UNION ALL

                    -- Previous window (tf_secs to 2*tf_secs seconds ago)
                    SELECT
                        p.network,
                        p.exchange,
                        p.pool_id,
                        maxMerge(p.updated_at) AS updated_at,
                        argMaxMerge(p.px) AS px,
                        argMaxMerge(p.quote_px) AS quote_px,
                        sumMerge(p.volume) AS volume,
                        sumMerge(p.buy_volume) AS buy_volume,
                        sumMerge(p.sell_volume) AS sell_volume,
                        countMerge(p.txns) AS txns,
                        sumMerge(p.buy_txns) AS buy_txns,
                        sumMerge(p.sell_txns) AS sell_txns,
                        uniqMerge(p.makers) AS makers,
                        uniqMerge(p.buyers) AS buyers,
                        uniqMerge(p.sellers) AS sellers,
                        false AS is_current
                    FROM pool_trade_statistic_5m AS p
                    WHERE ({id_filter})
                      AND p.ts >= now() - INTERVAL {tf_secs2} SECOND
                      AND p.ts < now() - INTERVAL {tf_secs} SECOND
                    GROUP BY p.network, p.exchange, p.pool_id
                    "#,
                    tf_secs = tf_secs,
                    tf_secs2 = tf_secs * 2,
                    id_filter = id_filter,
                );

                let rows = self.client.query(&sql).fetch_all::<PoolTradeStatRow>().await?;

                // Group rows by ID, collect current/previous pairs
                type PoolIdToStatWindowed = HashMap<
                    (String, String, String),
                    (Option<PoolTradeStatRow>, Option<PoolTradeStatRow>),
                >;
                let mut map: PoolIdToStatWindowed = HashMap::new();
                for row in rows {
                    let key = (row.network.clone(), row.exchange.clone(), row.pool_id.clone());
                    let entry = map.entry(key).or_insert((None, None));
                    if row.is_current {
                        entry.0 = Some(row);
                    } else {
                        entry.1 = Some(row);
                    }
                }

                // Convert to Windowed
                for ((network, exchange, pool_id), (current, previous)) in map {
                    if let Some(cur) = current {
                        let updated_at = cur.updated_at;
                        let cur_stat = cur.into_stat();
                        let prev_stat =
                            previous.map(|p| p.into_stat()).unwrap_or_else(|| cur_stat.clone());
                        all_results.push(Windowed {
                            key: PoolId { network, exchange, pool_id },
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
        schema::stats::{Windowed, dedup_windowed, pool::PoolId},
    };
    use sqlx::{PgExecutor, Postgres, QueryBuilder};

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        /// Upsert trade statistics into the pool_statistic wide table.
        /// Only updates trade-related columns (latest_px, quote_px, volume, buy_volume,
        /// sell_volume, txns, buy_txns, sell_txns, makers, buyers, sellers).
        pub async fn upsert_windowed_pool_trade_statistics(
            self,
            statistics: &[Windowed<PoolId, PoolTradeStatistic>],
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

                // Insert into wide table, only updating trade columns on conflict
                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                    "INSERT INTO pool_statistic (network, exchange, pool_id, timeframe, is_current, updated_at, latest_px, quote_px, volume, buy_volume, sell_volume, txns, buy_txns, sell_txns, makers, buyers, sellers) ",
                );

                qb.push_values(rows, |mut b, (is_current, w)| {
                    let stat = if is_current { &w.current } else { &w.previous };
                    b.push_bind(&w.key.network)
                        .push_bind(&w.key.exchange)
                        .push_bind(&w.key.pool_id)
                        .push_bind(w.tf.as_str())
                        .push_bind(is_current)
                        .push_bind(w.updated_at)
                        .push_bind(stat.latest_px)
                        .push_bind(stat.quote_px)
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
                    " ON CONFLICT (network, exchange, pool_id, timeframe, is_current) DO UPDATE SET \
                    updated_at = GREATEST(pool_statistic.updated_at, EXCLUDED.updated_at), \
                    latest_px = EXCLUDED.latest_px, \
                    quote_px = EXCLUDED.quote_px, \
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

        /// Get pool trade statistics by network, exchange, and pool_id
        pub async fn get_pool_trade_statistic(
            self,
            network: &str,
            exchange: &str,
            pool_id: &str,
            timeframe: &str,
        ) -> Result<Option<PoolTradeStatistic>> {
            let row = sqlx::query!(
                r#"
                SELECT network, exchange, pool_id, timeframe, updated_at,
                       latest_px, quote_px, volume, buy_volume, sell_volume,
                       txns, buy_txns, sell_txns, makers, buyers, sellers
                FROM pool_statistic
                WHERE network = $1 AND exchange = $2 AND pool_id = $3 AND timeframe = $4 AND is_current = true
                "#,
                network,
                exchange,
                pool_id,
                timeframe
            )
            .fetch_optional(self.executor)
            .await?;

            Ok(row.map(|r| PoolTradeStatistic {
                latest_px: r.latest_px,
                quote_px: r.quote_px,
                volume: r.volume,
                buy_volume: r.buy_volume,
                sell_volume: r.sell_volume,
                txns: r.txns as u64,
                buy_txns: r.buy_txns as u64,
                sell_txns: r.sell_txns as u64,
                makers: r.makers as u64,
                buyers: r.buyers as u64,
                sellers: r.sellers as u64,
            }))
        }
    }
}
