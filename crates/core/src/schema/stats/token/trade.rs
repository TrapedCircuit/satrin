use serde::{Deserialize, Serialize};

/// Token statistic with a single timeframe's stats
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct TokenTradeStatistic {
    pub best_pool_id: String,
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
        schema::stats::{Windowed, token::TokenId},
        types::timeframe::Timeframe,
    };
    use std::collections::HashMap;

    /// Row struct for ClickHouse deserialization
    #[derive(Debug, Clone, clickhouse::Row, serde::Deserialize)]
    struct TokenTradeStatRow {
        network: String,
        token_id: String,
        updated_at: i64,
        best_pool_id: String,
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

    impl TokenTradeStatRow {
        fn into_stat(self) -> TokenTradeStatistic {
            TokenTradeStatistic {
                best_pool_id: self.best_pool_id,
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
        /// Get IDs of tokens that were updated within [from_ts, to_ts].
        pub async fn get_recent_token_trade_ids(
            &self,
            from_ts: i64,
            to_ts: i64,
        ) -> Result<Vec<TokenId>> {
            let sql = r#"
                SELECT network, token_id
                FROM token_trade_statistic_5m
                GROUP BY network, token_id
                HAVING maxMerge(updated_at) >= ? AND maxMerge(updated_at) <= ?
            "#;

            let rows =
                self.client.query(sql).bind(from_ts).bind(to_ts).fetch_all::<TokenId>().await?;

            Ok(rows)
        }

        /// Get token trade statistics for specific token IDs.
        /// Returns current and previous window stats based on the timeframe.
        /// IDs are processed in batches to avoid SQL query length limits.
        pub async fn get_token_trade_statistics_by_ids(
            &self,
            ids: &[TokenId],
            tf: Timeframe,
        ) -> Result<Vec<Windowed<TokenId, TokenTradeStatistic>>> {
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
                        format!("(t.network = '{}' AND t.token_id = '{}')", id.network, id.token_id)
                    })
                    .collect();
                let id_filter = id_conditions.join(" OR ");

                // 使用 UNION ALL 返回 current 和 previous 两行
                // 关键优化: 添加时间范围过滤，避免扫描全表
                let sql = format!(
                    r#"
                    -- Current window (last tf_secs seconds)
                    SELECT
                        t.network,
                        t.token_id,
                        maxMerge(t.updated_at) AS updated_at,
                        argMaxMerge(t.best_pool_id) AS best_pool_id,
                        argMaxMerge(t.px) AS latest_px,
                        sumMerge(t.volume) AS volume,
                        sumMerge(t.buy_volume) AS buy_volume,
                        sumMerge(t.sell_volume) AS sell_volume,
                        countMerge(t.txns) AS txns,
                        sumMerge(t.buy_txns) AS buy_txns,
                        sumMerge(t.sell_txns) AS sell_txns,
                        uniqMerge(t.makers) AS makers,
                        uniqMerge(t.buyers) AS buyers,
                        uniqMerge(t.sellers) AS sellers,
                        true AS is_current
                    FROM token_trade_statistic_5m AS t
                    WHERE ({id_filter})
                      AND t.ts >= now() - INTERVAL {tf_secs} SECOND
                    GROUP BY t.network, t.token_id

                    UNION ALL

                    -- Previous window (tf_secs to 2*tf_secs seconds ago)
                    SELECT
                        t.network,
                        t.token_id,
                        maxMerge(t.updated_at) AS updated_at,
                        argMaxMerge(t.best_pool_id) AS best_pool_id,
                        argMaxMerge(t.px) AS latest_px,
                        sumMerge(t.volume) AS volume,
                        sumMerge(t.buy_volume) AS buy_volume,
                        sumMerge(t.sell_volume) AS sell_volume,
                        countMerge(t.txns) AS txns,
                        sumMerge(t.buy_txns) AS buy_txns,
                        sumMerge(t.sell_txns) AS sell_txns,
                        uniqMerge(t.makers) AS makers,
                        uniqMerge(t.buyers) AS buyers,
                        uniqMerge(t.sellers) AS sellers,
                        false AS is_current
                    FROM token_trade_statistic_5m AS t
                    WHERE ({id_filter})
                      AND t.ts >= now() - INTERVAL {tf_secs2} SECOND
                      AND t.ts < now() - INTERVAL {tf_secs} SECOND
                    GROUP BY t.network, t.token_id
                    "#,
                    tf_secs = tf_secs,
                    tf_secs2 = tf_secs * 2,
                    id_filter = id_filter,
                );

                let rows = self.client.query(&sql).fetch_all::<TokenTradeStatRow>().await?;

                // Group rows by ID, collect current/previous pairs
                let mut map: HashMap<
                    (String, String),
                    (Option<TokenTradeStatRow>, Option<TokenTradeStatRow>),
                > = HashMap::new();
                for row in rows {
                    let key = (row.network.clone(), row.token_id.clone());
                    let entry = map.entry(key).or_insert((None, None));
                    if row.is_current {
                        entry.0 = Some(row);
                    } else {
                        entry.1 = Some(row);
                    }
                }

                // Convert to Windowed
                for ((network, token_id), (current, previous)) in map {
                    if let Some(cur) = current {
                        let updated_at = cur.updated_at;
                        let cur_stat = cur.into_stat();
                        let prev_stat =
                            previous.map(|p| p.into_stat()).unwrap_or_else(|| cur_stat.clone());
                        all_results.push(Windowed {
                            key: TokenId { network, token_id },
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
        schema::stats::{Windowed, dedup_windowed, token::TokenId},
        types::timeframe::Timeframe,
    };
    use sqlx::{FromRow, PgExecutor, Postgres, QueryBuilder};

    /// Internal row for querying token trade stats from PostgreSQL
    #[derive(Debug, Clone, FromRow)]
    struct TokenStatisticRow {
        network: String,
        token_id: String,
        updated_at: i64,
        best_pool_id: String,
        latest_px: f64,
        volume: f64,
        buy_volume: f64,
        sell_volume: f64,
        txns: i64,
        buy_txns: i64,
        sell_txns: i64,
        makers: i64,
        buyers: i64,
        sellers: i64,
        prev_best_pool_id: String,
        prev_latest_px: f64,
        prev_volume: f64,
        prev_buy_volume: f64,
        prev_sell_volume: f64,
        prev_txns: i64,
        prev_buy_txns: i64,
        prev_sell_txns: i64,
        prev_makers: i64,
        prev_buyers: i64,
        prev_sellers: i64,
    }

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        /// Get token trade statistics for a single token
        pub async fn get_windowed_token_trade_statistic(
            self,
            network: &str,
            token_id: &str,
            timeframe: Timeframe,
        ) -> Result<Option<Windowed<TokenId, TokenTradeStatistic>>> {
            let row: Option<TokenStatisticRow> = sqlx::query_as(
                "SELECT c.network, c.token_id, c.updated_at, c.best_pool_id, c.latest_px, \
                 c.volume, c.buy_volume, c.sell_volume, c.txns, c.buy_txns, c.sell_txns, \
                 c.makers, c.buyers, c.sellers, \
                 COALESCE(p.updated_at, 0) as prev_updated_at, \
                 COALESCE(p.best_pool_id, '') as prev_best_pool_id, \
                 COALESCE(p.latest_px, 0) as prev_latest_px, \
                 COALESCE(p.volume, 0) as prev_volume, \
                 COALESCE(p.buy_volume, 0) as prev_buy_volume, \
                 COALESCE(p.sell_volume, 0) as prev_sell_volume, \
                 COALESCE(p.txns, 0) as prev_txns, \
                 COALESCE(p.buy_txns, 0) as prev_buy_txns, \
                 COALESCE(p.sell_txns, 0) as prev_sell_txns, \
                 COALESCE(p.makers, 0) as prev_makers, \
                 COALESCE(p.buyers, 0) as prev_buyers, \
                 COALESCE(p.sellers, 0) as prev_sellers \
                 FROM token_statistic c \
                 LEFT JOIN token_statistic p \
                 ON c.network = p.network AND c.token_id = p.token_id AND c.timeframe = p.timeframe AND p.is_current = false \
                 WHERE c.network = $1 AND c.token_id = $2 AND c.timeframe = $3 AND c.is_current = true",
            )
            .bind(network)
            .bind(token_id)
            .bind(timeframe.as_str())
            .fetch_optional(self.executor)
            .await?;

            Ok(row.map(|row| Windowed {
                key: TokenId { network: row.network.clone(), token_id: row.token_id.clone() },
                tf: timeframe,
                updated_at: row.updated_at,
                current: TokenTradeStatistic {
                    best_pool_id: row.best_pool_id,
                    latest_px: row.latest_px,
                    volume: row.volume,
                    buy_volume: row.buy_volume,
                    sell_volume: row.sell_volume,
                    txns: row.txns as u64,
                    buy_txns: row.buy_txns as u64,
                    sell_txns: row.sell_txns as u64,
                    makers: row.makers as u64,
                    buyers: row.buyers as u64,
                    sellers: row.sellers as u64,
                },
                previous: TokenTradeStatistic {
                    best_pool_id: row.prev_best_pool_id,
                    latest_px: row.prev_latest_px,
                    volume: row.prev_volume,
                    buy_volume: row.prev_buy_volume,
                    sell_volume: row.prev_sell_volume,
                    txns: row.prev_txns as u64,
                    buy_txns: row.prev_buy_txns as u64,
                    sell_txns: row.prev_sell_txns as u64,
                    makers: row.prev_makers as u64,
                    buyers: row.prev_buyers as u64,
                    sellers: row.prev_sellers as u64,
                },
            }))
        }

        /// Upsert trade statistics into the token_statistic wide table.
        /// Only updates trade-related columns (best_pool_id, latest_px, volume, buy_volume,
        /// sell_volume, txns, buy_txns, sell_txns, makers, buyers, sellers).
        pub async fn upsert_windowed_token_trade_statistics(
            self,
            statistics: &[Windowed<TokenId, TokenTradeStatistic>],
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
                    "INSERT INTO token_statistic (network, token_id, timeframe, is_current, updated_at, best_pool_id, latest_px, volume, buy_volume, sell_volume, txns, buy_txns, sell_txns, makers, buyers, sellers) ",
                );

                qb.push_values(rows, |mut b, (is_current, w)| {
                    let stat = if is_current { &w.current } else { &w.previous };
                    b.push_bind(&w.key.network)
                        .push_bind(&w.key.token_id)
                        .push_bind(w.tf.as_str())
                        .push_bind(is_current)
                        .push_bind(w.updated_at)
                        .push_bind(&stat.best_pool_id)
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
                    " ON CONFLICT (network, token_id, timeframe, is_current) DO UPDATE SET \
                    updated_at = GREATEST(token_statistic.updated_at, EXCLUDED.updated_at), \
                    best_pool_id = EXCLUDED.best_pool_id, \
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
