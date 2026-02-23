use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct PoolStateStatistic {
    pub px: f64,
    pub liquidity: f64,
    pub day_volume: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(sqlx::FromRow, clickhouse::Row))]
pub struct PoolStateStatisticWithMeta {
    pub network: String,
    pub exchange: String,
    pub pool_id: String,
    pub base: String,
    pub quote: String,
    pub ts: i64,
    pub px: f64,
    pub liquidity: f64,
    pub day_volume: f64,
}

#[cfg(feature = "datahub")]
pub mod ch_impl {
    use super::*;
    use crate::{
        datahub::{clickhouse::ClickHouseClient, error::Result},
        schema::stats::{Windowed, pool::PoolId},
        types::timeframe::Timeframe,
    };

    #[derive(Debug, Clone, clickhouse::Row, serde::Deserialize)]
    struct PoolStateMergedRow {
        network: String,
        exchange: String,
        pool_id: String,
        ts: i64,
        cur_px: f64,
        cur_liquidity: f64,
        cur_day_volume: f64,
        prev_px: f64,
        prev_liquidity: f64,
        prev_day_volume: f64,
    }

    impl PoolStateMergedRow {
        fn into_windowed(self, tf: Timeframe) -> Windowed<PoolId, PoolStateStatistic> {
            Windowed {
                key: PoolId {
                    network: self.network,
                    exchange: self.exchange,
                    pool_id: self.pool_id,
                },
                tf,
                updated_at: self.ts,
                current: PoolStateStatistic {
                    px: self.cur_px,
                    liquidity: self.cur_liquidity,
                    day_volume: self.cur_day_volume,
                },
                previous: PoolStateStatistic {
                    px: self.prev_px,
                    liquidity: self.prev_liquidity,
                    day_volume: self.prev_day_volume,
                },
            }
        }
    }

    impl ClickHouseClient {
        /// Get pool state statistics for all pools updated within [from_ts, to_ts].
        /// Uses 5-minute pre-aggregated table for fast queries.
        pub async fn get_recent_pool_state_statistics(
            &self,
            from_ts: i64,
            to_ts: i64,
            tf: Timeframe,
        ) -> Result<Vec<Windowed<PoolId, PoolStateStatistic>>> {
            let tf_secs = tf.duration_secs();
            // 只需要 2 倍 timeframe 的 lookback，不需要 8 天
            let lookback_secs = tf_secs * 2;

            // Query from 5m pre-aggregated table: merge buckets then argMax
            let sql = format!(
                r#"
                WITH agg AS (
                    SELECT
                        network, exchange, pool_id,
                        max(ts) AS max_ts,
                        argMax(px, ts) AS cur_px,
                        argMax(liquidity, ts) AS cur_liquidity,
                        argMax(day_volume, ts) AS cur_day_volume,
                        argMaxIf(px, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_px,
                        argMaxIf(liquidity, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_liquidity,
                        argMaxIf(day_volume, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_day_volume
                    FROM (
                        SELECT network, exchange, pool_id, ts,
                            argMaxMerge(px) AS px,
                            argMaxMerge(liquidity) AS liquidity,
                            argMaxMerge(day_volume) AS day_volume
                        FROM pool_state_statistic_5m
                        WHERE ts >= now() - INTERVAL {lookback_secs} SECOND
                          AND (network, exchange, pool_id) IN (
                              SELECT network, exchange, pool_id FROM pool_state_statistic_5m
                              WHERE ts >= now() - INTERVAL {lookback_secs} SECOND
                              GROUP BY network, exchange, pool_id
                              HAVING maxMerge(updated_at) >= {from_ts} AND maxMerge(updated_at) <= {to_ts}
                          )
                        GROUP BY network, exchange, pool_id, ts
                    )
                    GROUP BY network, exchange, pool_id
                )
                SELECT network, exchange, pool_id,
                    toInt64(toUnixTimestamp(max_ts) * 1000) AS ts,
                    cur_px, cur_liquidity, cur_day_volume,
                    prev_px, prev_liquidity, prev_day_volume
                FROM agg
                "#,
            );

            let rows = self.client.query(&sql).fetch_all::<PoolStateMergedRow>().await?;
            Ok(rows.into_iter().map(|r| r.into_windowed(tf)).collect())
        }

        /// Insert pool state statistics into ClickHouse.
        pub async fn upsert_pool_state_statistics(
            &self,
            stats: &[PoolStateStatisticWithMeta],
        ) -> Result<()> {
            if stats.is_empty() {
                return Ok(());
            }
            let mut insert =
                self.client.insert::<PoolStateStatisticWithMeta>("pool_state_statistic").await?;
            for stat in stats {
                insert.write(stat).await?;
            }
            insert.end().await?;
            Ok(())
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
        /// Upsert state statistics into the pool_statistic wide table.
        pub async fn upsert_windowed_pool_state_statistics(
            self,
            statistics: &[Windowed<PoolId, PoolStateStatistic>],
        ) -> Result<()>
        where
            E: Copy,
        {
            if statistics.is_empty() {
                return Ok(());
            }

            let deduped = dedup_windowed(statistics);
            const CHUNK_SIZE: usize = 7200; // 9 columns → 65535/9 ≈ 7281

            for chunk in deduped.chunks(CHUNK_SIZE) {
                let rows: Vec<_> = chunk.iter().flat_map(|w| [(true, *w), (false, *w)]).collect();

                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                    "INSERT INTO pool_statistic (network, exchange, pool_id, timeframe, is_current, updated_at, px, liquidity, day_volume) ",
                );

                qb.push_values(rows, |mut b, (is_current, w)| {
                    let stat = if is_current { &w.current } else { &w.previous };
                    b.push_bind(&w.key.network)
                        .push_bind(&w.key.exchange)
                        .push_bind(&w.key.pool_id)
                        .push_bind(w.tf.as_str())
                        .push_bind(is_current)
                        .push_bind(w.updated_at)
                        .push_bind(stat.px)
                        .push_bind(stat.liquidity)
                        .push_bind(stat.day_volume);
                });

                qb.push(
                    " ON CONFLICT (network, exchange, pool_id, timeframe, is_current) DO UPDATE SET \
                    updated_at = GREATEST(pool_statistic.updated_at, EXCLUDED.updated_at), \
                    px = EXCLUDED.px, \
                    liquidity = EXCLUDED.liquidity, \
                    day_volume = EXCLUDED.day_volume",
                );

                qb.build().execute(self.executor).await?;
            }
            Ok(())
        }
    }
}
