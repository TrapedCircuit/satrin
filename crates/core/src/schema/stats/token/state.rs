use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct TokenStateStatistic {
    pub px: f64,
    pub market_cap: Option<f64>,
    pub fdv: Option<f64>,
    pub liquidity: f64,
    pub day_volume: f64,
}

#[cfg(feature = "datahub")]
pub mod ch_impl {
    use super::*;
    use crate::{
        datahub::{clickhouse::ClickHouseClient, error::Result},
        schema::stats::{Windowed, token::TokenId},
        types::timeframe::Timeframe,
    };

    #[derive(Debug, Clone, clickhouse::Row, serde::Deserialize)]
    struct TokenStateMergedRow {
        network: String,
        token_id: String,
        ts: i64,
        cur_px: f64,
        cur_market_cap: Option<f64>,
        cur_fdv: Option<f64>,
        cur_liquidity: f64,
        cur_day_volume: f64,
        prev_px: f64,
        prev_liquidity: f64,
        prev_day_volume: f64,
    }

    impl TokenStateMergedRow {
        fn into_windowed(self, tf: Timeframe) -> Windowed<TokenId, TokenStateStatistic> {
            Windowed {
                key: TokenId { network: self.network, token_id: self.token_id },
                tf,
                updated_at: self.ts,
                current: TokenStateStatistic {
                    px: self.cur_px,
                    market_cap: self.cur_market_cap,
                    fdv: self.cur_fdv,
                    liquidity: self.cur_liquidity,
                    day_volume: self.cur_day_volume,
                },
                previous: TokenStateStatistic {
                    px: self.prev_px,
                    market_cap: None,
                    fdv: None,
                    liquidity: self.prev_liquidity,
                    day_volume: self.prev_day_volume,
                },
            }
        }
    }

    impl ClickHouseClient {
        /// Get token state statistics for all tokens updated within [from_ts, to_ts].
        /// Uses 5-minute pre-aggregated table for fast queries.
        pub async fn get_recent_token_state_statistics(
            &self,
            from_ts: i64,
            to_ts: i64,
            tf: Timeframe,
        ) -> Result<Vec<Windowed<TokenId, TokenStateStatistic>>> {
            let tf_secs = tf.duration_secs();
            // 只需要 2 倍 timeframe 的 lookback，不需要 8 天
            let lookback_secs = tf_secs * 2;

            // Query from 5m pre-aggregated table: merge buckets then argMax
            let sql = format!(
                r#"
                WITH agg AS (
                    SELECT
                        network, token_id,
                        max(ts) AS max_ts,
                        argMax(px, ts) AS cur_px,
                        argMax(liquidity, ts) AS cur_liquidity,
                        argMax(day_volume, ts) AS cur_day_volume,
                        argMaxIf(px, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_px,
                        argMaxIf(liquidity, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_liquidity,
                        argMaxIf(day_volume, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_day_volume
                    FROM (
                        SELECT network, token_id, ts,
                            argMaxMerge(px) AS px,
                            sumMerge(liquidity) AS liquidity,
                            sumMerge(day_volume) AS day_volume
                        FROM token_state_statistic_5m
                        WHERE ts >= now() - INTERVAL {lookback_secs} SECOND
                          AND (network, token_id) IN (
                              SELECT network, token_id FROM token_state_statistic_5m
                              WHERE ts >= now() - INTERVAL {lookback_secs} SECOND
                              GROUP BY network, token_id
                              HAVING maxMerge(updated_at) >= {from_ts} AND maxMerge(updated_at) <= {to_ts}
                          )
                        GROUP BY network, token_id, ts
                    )
                    GROUP BY network, token_id
                )
                SELECT a.network, a.token_id,
                    toInt64(toUnixTimestamp(a.max_ts) * 1000) AS ts,
                    a.cur_px,
                    if(t.circulating_supply IS NOT NULL, a.cur_px * toFloat64(t.circulating_supply), NULL) AS cur_market_cap,
                    if(t.total_supply IS NOT NULL, a.cur_px * toFloat64(t.total_supply), NULL) AS cur_fdv,
                    a.cur_liquidity, a.cur_day_volume,
                    a.prev_px, a.prev_liquidity, a.prev_day_volume
                FROM agg a
                LEFT JOIN token t ON a.network = t.network AND a.token_id = t.token_id
                "#,
            );

            let rows = self.client.query(&sql).fetch_all::<TokenStateMergedRow>().await?;
            Ok(rows.into_iter().map(|r| r.into_windowed(tf)).collect())
        }
    }
}

#[cfg(feature = "datahub")]
pub mod pg_impl {
    use super::*;
    use crate::{
        datahub::{error::Result, postgres::PgHandle},
        schema::stats::{Windowed, dedup_windowed, token::TokenId},
    };
    use sqlx::{PgExecutor, Postgres, QueryBuilder};

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        /// Upsert state statistics into the token_statistic wide table.
        pub async fn upsert_windowed_token_state_statistics(
            self,
            statistics: &[Windowed<TokenId, TokenStateStatistic>],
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
                    "INSERT INTO token_statistic (network, token_id, timeframe, is_current, updated_at, px, market_cap, fdv, liquidity, day_volume) ",
                );

                qb.push_values(rows, |mut b, (is_current, w)| {
                    let stat = if is_current { &w.current } else { &w.previous };
                    b.push_bind(&w.key.network)
                        .push_bind(&w.key.token_id)
                        .push_bind(w.tf.as_str())
                        .push_bind(is_current)
                        .push_bind(w.updated_at)
                        .push_bind(stat.px)
                        .push_bind(stat.market_cap)
                        .push_bind(stat.fdv)
                        .push_bind(stat.liquidity)
                        .push_bind(stat.day_volume);
                });

                qb.push(
                    " ON CONFLICT (network, token_id, timeframe, is_current) DO UPDATE SET \
                    updated_at = GREATEST(token_statistic.updated_at, EXCLUDED.updated_at), \
                    px = EXCLUDED.px, \
                    market_cap = EXCLUDED.market_cap, \
                    fdv = EXCLUDED.fdv, \
                    liquidity = EXCLUDED.liquidity, \
                    day_volume = EXCLUDED.day_volume",
                );

                qb.build().execute(self.executor).await?;
            }
            Ok(())
        }
    }
}
