use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct PerpStateStatistic {
    pub px: f64,
    pub open_interest: f64,
    pub liquidity: f64,
    pub funding_rate: f64,
    pub day_volume: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(sqlx::FromRow, clickhouse::Row))]
pub struct PerpStateStatisticWithMeta {
    pub network: String,
    pub exchange: String,
    pub perp_id: String,
    pub base: String,
    pub quote: String,
    pub ts: i64,
    pub px: f64,
    pub open_interest: f64,
    pub liquidity: f64,
    pub funding_rate: f64,
    pub day_volume: f64,
}

#[cfg(feature = "datahub")]
pub mod ch_impl {
    use super::*;
    use crate::{
        datahub::{clickhouse::ClickHouseClient, error::Result},
        schema::stats::{Windowed, perp::PerpId},
        types::timeframe::Timeframe,
    };

    #[derive(Debug, Clone, clickhouse::Row, serde::Deserialize)]
    struct PerpStateMergedRow {
        network: String,
        exchange: String,
        perp_id: String,
        ts: i64,
        cur_px: f64,
        cur_open_interest: f64,
        cur_liquidity: f64,
        cur_funding_rate: f64,
        cur_day_volume: f64,
        prev_px: f64,
        prev_open_interest: f64,
        prev_liquidity: f64,
        prev_funding_rate: f64,
        prev_day_volume: f64,
    }

    impl PerpStateMergedRow {
        fn into_windowed(self, tf: Timeframe) -> Windowed<PerpId, PerpStateStatistic> {
            Windowed {
                key: PerpId {
                    network: self.network,
                    exchange: self.exchange,
                    perp_id: self.perp_id,
                },
                tf,
                updated_at: self.ts,
                current: PerpStateStatistic {
                    px: self.cur_px,
                    open_interest: self.cur_open_interest,
                    liquidity: self.cur_liquidity,
                    funding_rate: self.cur_funding_rate,
                    day_volume: self.cur_day_volume,
                },
                previous: PerpStateStatistic {
                    px: self.prev_px,
                    open_interest: self.prev_open_interest,
                    liquidity: self.prev_liquidity,
                    funding_rate: self.prev_funding_rate,
                    day_volume: self.prev_day_volume,
                },
            }
        }
    }

    impl ClickHouseClient {
        /// Get perp state statistics for all perps updated within [from_ts, to_ts].
        /// Uses 5-minute pre-aggregated table for fast queries.
        pub async fn get_recent_perp_state_statistics(
            &self,
            from_ts: i64,
            to_ts: i64,
            tf: Timeframe,
        ) -> Result<Vec<Windowed<PerpId, PerpStateStatistic>>> {
            let tf_secs = tf.duration_secs();
            // 只需要 2 倍 timeframe 的 lookback，不需要 8 天
            let lookback_secs = tf_secs * 2;

            // Query from 5m pre-aggregated table: merge buckets then argMax
            let sql = format!(
                r#"
                WITH agg AS (
                    SELECT
                        network, exchange, perp_id,
                        max(ts) AS max_ts,
                        argMax(px, ts) AS cur_px,
                        argMax(open_interest, ts) AS cur_open_interest,
                        argMax(liquidity, ts) AS cur_liquidity,
                        argMax(funding_rate, ts) AS cur_funding_rate,
                        argMax(day_volume, ts) AS cur_day_volume,
                        argMaxIf(px, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_px,
                        argMaxIf(open_interest, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_open_interest,
                        argMaxIf(liquidity, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_liquidity,
                        argMaxIf(funding_rate, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_funding_rate,
                        argMaxIf(day_volume, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_day_volume
                    FROM (
                        SELECT network, exchange, perp_id, ts,
                            argMaxMerge(px) AS px,
                            argMaxMerge(open_interest) AS open_interest,
                            argMaxMerge(liquidity) AS liquidity,
                            argMaxMerge(funding_rate) AS funding_rate,
                            argMaxMerge(day_volume) AS day_volume
                        FROM perp_state_statistic_5m
                        WHERE ts >= now() - INTERVAL {lookback_secs} SECOND
                          AND (network, exchange, perp_id) IN (
                              SELECT network, exchange, perp_id FROM perp_state_statistic_5m
                              WHERE ts >= now() - INTERVAL {lookback_secs} SECOND
                              GROUP BY network, exchange, perp_id
                              HAVING maxMerge(updated_at) >= {from_ts} AND maxMerge(updated_at) <= {to_ts}
                          )
                        GROUP BY network, exchange, perp_id, ts
                    )
                    GROUP BY network, exchange, perp_id
                )
                SELECT network, exchange, perp_id,
                    toInt64(toUnixTimestamp(max_ts) * 1000) AS ts,
                    cur_px, cur_open_interest, cur_liquidity, cur_funding_rate, cur_day_volume,
                    prev_px, prev_open_interest, prev_liquidity, prev_funding_rate, prev_day_volume
                FROM agg
                "#,
            );

            let rows = self.client.query(&sql).fetch_all::<PerpStateMergedRow>().await?;
            Ok(rows.into_iter().map(|r| r.into_windowed(tf)).collect())
        }

        /// Insert perp state statistics into ClickHouse.
        pub async fn upsert_perp_state_statistics(
            &self,
            stats: &[PerpStateStatisticWithMeta],
        ) -> Result<()> {
            if stats.is_empty() {
                return Ok(());
            }
            let mut insert =
                self.client.insert::<PerpStateStatisticWithMeta>("perp_state_statistic").await?;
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
        schema::stats::{Windowed, dedup_windowed, perp::PerpId},
    };
    use sqlx::{PgExecutor, Postgres, QueryBuilder};

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        /// Get a single perp state statistic.
        pub async fn get_perp_state_statistic(
            self,
            network: &str,
            exchange: &str,
            perp_id: &str,
            timeframe: &str,
        ) -> Result<Option<PerpStateStatistic>> {
            let row = sqlx::query_as!(
                PerpStateStatistic,
                r#"
                SELECT px, open_interest, liquidity, funding_rate, day_volume
                FROM perp_statistic
                WHERE network = $1 AND exchange = $2 AND perp_id = $3 AND timeframe = $4 AND is_current = true
                "#,
                network,
                exchange,
                perp_id,
                timeframe
            )
            .fetch_optional(self.executor)
            .await?;
            Ok(row)
        }

        /// Upsert state statistics into the perp_statistic wide table.
        pub async fn upsert_windowed_perp_state_statistics(
            self,
            statistics: &[Windowed<PerpId, PerpStateStatistic>],
        ) -> Result<()>
        where
            E: Copy,
        {
            if statistics.is_empty() {
                return Ok(());
            }

            let deduped = dedup_windowed(statistics);
            const CHUNK_SIZE: usize = 5900; // 11 columns → 65535/11 ≈ 5957

            for chunk in deduped.chunks(CHUNK_SIZE) {
                let rows: Vec<_> = chunk.iter().flat_map(|w| [(true, *w), (false, *w)]).collect();

                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                    "INSERT INTO perp_statistic (network, exchange, perp_id, timeframe, is_current, updated_at, px, open_interest, liquidity, funding_rate, day_volume) ",
                );

                qb.push_values(rows, |mut b, (is_current, w)| {
                    let stat = if is_current { &w.current } else { &w.previous };
                    b.push_bind(&w.key.network)
                        .push_bind(&w.key.exchange)
                        .push_bind(&w.key.perp_id)
                        .push_bind(w.tf.as_str())
                        .push_bind(is_current)
                        .push_bind(w.updated_at)
                        .push_bind(stat.px)
                        .push_bind(stat.open_interest)
                        .push_bind(stat.liquidity)
                        .push_bind(stat.funding_rate)
                        .push_bind(stat.day_volume);
                });

                qb.push(
                    " ON CONFLICT (network, exchange, perp_id, timeframe, is_current) DO UPDATE SET \
                    updated_at = GREATEST(perp_statistic.updated_at, EXCLUDED.updated_at), \
                    px = EXCLUDED.px, \
                    open_interest = EXCLUDED.open_interest, \
                    liquidity = EXCLUDED.liquidity, \
                    funding_rate = EXCLUDED.funding_rate, \
                    day_volume = EXCLUDED.day_volume",
                );

                qb.build().execute(self.executor).await?;
            }
            Ok(())
        }
    }
}
