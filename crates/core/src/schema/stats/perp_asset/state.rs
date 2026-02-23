use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct PerpAssetStateStatistic {
    pub px: f64,
    pub market_cap: Option<f64>,
    pub fdv: Option<f64>,
    pub liquidity: f64,
    pub open_interest: f64,
    pub funding_rate: f64,
    pub day_volume: f64,
}

#[cfg(feature = "datahub")]
pub mod ch_impl {
    use super::*;
    use crate::{
        datahub::{clickhouse::ClickHouseClient, error::Result},
        schema::stats::{Windowed, perp_asset::PerpAssetId},
        types::timeframe::Timeframe,
    };

    #[derive(Debug, Clone, clickhouse::Row, serde::Deserialize)]
    struct PerpAssetStateMergedRow {
        network: String,
        asset_id: String,
        ts: i64,
        cur_px: f64,
        cur_market_cap: Option<f64>,
        cur_fdv: Option<f64>,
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

    impl PerpAssetStateMergedRow {
        fn into_windowed(self, tf: Timeframe) -> Windowed<PerpAssetId, PerpAssetStateStatistic> {
            Windowed {
                key: PerpAssetId { network: self.network, asset_id: self.asset_id },
                tf,
                updated_at: self.ts,
                current: PerpAssetStateStatistic {
                    px: self.cur_px,
                    market_cap: self.cur_market_cap,
                    fdv: self.cur_fdv,
                    open_interest: self.cur_open_interest,
                    liquidity: self.cur_liquidity,
                    funding_rate: self.cur_funding_rate,
                    day_volume: self.cur_day_volume,
                },
                previous: PerpAssetStateStatistic {
                    px: self.prev_px,
                    market_cap: None,
                    fdv: None,
                    open_interest: self.prev_open_interest,
                    liquidity: self.prev_liquidity,
                    funding_rate: self.prev_funding_rate,
                    day_volume: self.prev_day_volume,
                },
            }
        }
    }

    impl ClickHouseClient {
        /// Get perp asset state statistics for all assets updated within [from_ts, to_ts].
        /// Uses 5-minute pre-aggregated table for fast queries.
        pub async fn get_recent_perp_asset_state_statistics(
            &self,
            from_ts: i64,
            to_ts: i64,
            tf: Timeframe,
        ) -> Result<Vec<Windowed<PerpAssetId, PerpAssetStateStatistic>>> {
            let tf_secs = tf.duration_secs();
            // 只需要 2 倍 timeframe 的 lookback，不需要 8 天
            let lookback_secs = tf_secs * 2;

            // Query from 5m pre-aggregated table: merge buckets then argMax
            let sql = format!(
                r#"
                WITH agg AS (
                    SELECT
                        network, asset_id,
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
                        SELECT network, asset_id, ts,
                            argMaxMerge(px) AS px,
                            sumMerge(open_interest) AS open_interest,
                            sumMerge(liquidity) AS liquidity,
                            avgMerge(funding_rate) AS funding_rate,
                            sumMerge(day_volume) AS day_volume
                        FROM perp_asset_state_statistic_5m
                        WHERE ts >= now() - INTERVAL {lookback_secs} SECOND
                          AND (network, asset_id) IN (
                              SELECT network, asset_id FROM perp_asset_state_statistic_5m
                              WHERE ts >= now() - INTERVAL {lookback_secs} SECOND
                              GROUP BY network, asset_id
                              HAVING maxMerge(updated_at) >= {from_ts} AND maxMerge(updated_at) <= {to_ts}
                          )
                        GROUP BY network, asset_id, ts
                    )
                    GROUP BY network, asset_id
                )
                SELECT ag.network, ag.asset_id,
                    toInt64(toUnixTimestamp(ag.max_ts) * 1000) AS ts,
                    ag.cur_px,
                    if(a.circulating_supply IS NOT NULL, ag.cur_px * toFloat64(a.circulating_supply), NULL) AS cur_market_cap,
                    if(a.total_supply IS NOT NULL, ag.cur_px * toFloat64(a.total_supply), NULL) AS cur_fdv,
                    ag.cur_open_interest, ag.cur_liquidity, ag.cur_funding_rate, ag.cur_day_volume,
                    ag.prev_px, ag.prev_open_interest, ag.prev_liquidity, ag.prev_funding_rate, ag.prev_day_volume
                FROM agg ag
                LEFT JOIN perp_asset a ON ag.network = a.network AND ag.asset_id = a.asset_id
                "#,
            );

            let rows = self.client.query(&sql).fetch_all::<PerpAssetStateMergedRow>().await?;
            Ok(rows.into_iter().map(|r| r.into_windowed(tf)).collect())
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
        /// Upsert state statistics into the perp_asset_statistic wide table.
        pub async fn upsert_windowed_perp_asset_state_statistics(
            self,
            statistics: &[Windowed<PerpAssetId, PerpAssetStateStatistic>],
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
                    "INSERT INTO perp_asset_statistic (network, asset_id, timeframe, is_current, updated_at, px, market_cap, fdv, open_interest, liquidity, funding_rate, day_volume) ",
                );

                qb.push_values(rows, |mut b, (is_current, w)| {
                    let stat = if is_current { &w.current } else { &w.previous };
                    b.push_bind(&w.key.network)
                        .push_bind(&w.key.asset_id)
                        .push_bind(w.tf.as_str())
                        .push_bind(is_current)
                        .push_bind(w.updated_at)
                        .push_bind(stat.px)
                        .push_bind(stat.market_cap)
                        .push_bind(stat.fdv)
                        .push_bind(stat.open_interest)
                        .push_bind(stat.liquidity)
                        .push_bind(stat.funding_rate)
                        .push_bind(stat.day_volume);
                });

                qb.push(
                    " ON CONFLICT (network, asset_id, timeframe, is_current) DO UPDATE SET \
                    updated_at = GREATEST(perp_asset_statistic.updated_at, EXCLUDED.updated_at), \
                    px = EXCLUDED.px, \
                    market_cap = EXCLUDED.market_cap, \
                    fdv = EXCLUDED.fdv, \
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
