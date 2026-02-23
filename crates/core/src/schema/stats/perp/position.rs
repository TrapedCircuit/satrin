use serde::{Deserialize, Serialize};

/// Perp positions stats are "snapshot" semantic, we only store the lastest copy
/// in redis, it's not affected by timeframe (and it contains no windowed data).
/// Currently, it's already aggregated result (by hypurr/leaderboard.rs), we won't
/// re-aggregate on it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct PerpPositionsStatsSnapshot {
    pub network: String,
    pub exchange: String,
    pub perp_id: String,
    pub is_full: bool,

    pub base: String,
    pub quote: String,

    // ** Long position statistics **
    /// Long NTL
    pub long_ntl: f64,
    /// Long SZ
    pub long_sz: f64,
    /// Long PNL
    pub long_pnl: f64,
    /// Long Traders
    pub long_traders: u64,
    /// Long Avg Entry
    pub long_avg_entry: f64,
    /// Long Liq Dist
    pub long_liq_dist: f64,

    // ** Short position statistics **
    /// Short NTL
    pub short_ntl: f64,
    /// Short SZ
    pub short_sz: f64,
    /// Short PNL
    pub short_pnl: f64,
    /// Short Traders
    pub short_traders: u64,
    /// Short Avg Entry
    pub short_avg_entry: f64,
    /// Short Liq Dist
    pub short_liq_dist: f64,

    /// update timestamp in milliseconds
    pub updated_at: i64,
}

pub type PerpLeaderboardStatistics = PerpPositionsStatsSnapshot;

/// Key for perp position statistics (includes is_leaderboard as part of key)
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct PerpPositionKey {
    pub network: String,
    pub exchange: String,
    pub perp_id: String,
    pub is_leaderboard: bool,
}

#[cfg(feature = "datahub")]
impl crate::schema::stats::DedupeKey for PerpPositionKey {
    type Key<'a> = (&'a str, &'a str, &'a str, &'a str, bool);
    fn dedup_key(&self, tf: &crate::types::timeframe::Timeframe) -> Self::Key<'_> {
        (
            self.network.as_str(),
            self.exchange.as_str(),
            self.perp_id.as_str(),
            tf.as_str(),
            self.is_leaderboard,
        )
    }
}

/// Windowed perp position statistic
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(sqlx::FromRow))]
pub struct PerpPositionStatistic {
    pub long_ntl: f64,
    #[serde(rename(serialize = "long_sz"))]
    pub long_size: f64,
    pub long_traders: u64,
    #[serde(rename(serialize = "long_entry"))]
    pub long_entry_avg: f64,
    pub long_pnl: f64,
    #[serde(rename(serialize = "long_liq_dist"))]
    pub long_liq_px_dist: f64,

    pub short_ntl: f64,
    #[serde(rename(serialize = "short_sz"))]
    pub short_size: f64,
    pub short_traders: u64,
    #[serde(rename(serialize = "short_entry"))]
    pub short_entry_avg: f64,
    pub short_pnl: f64,
    #[serde(rename(serialize = "short_liq_dist"))]
    pub short_liq_px_dist: f64,
}

/// Perp position statistics from ClickHouse (5-minute buckets)
/// Corresponds to perp_position_statistic_5m and perp_asset_position_statistic_5m tables
#[cfg(feature = "datahub")]
#[derive(Debug, Clone, Serialize, Deserialize, clickhouse::Row)]
pub struct PerpPositionStatistic5m {
    pub ts: u32, // Unix timestamp (ClickHouse DateTime)
    pub network: String,
    pub perp_id: String,

    // Long position stats (aggregated)
    pub long_ntl: f64,
    pub long_size: f64,
    pub long_traders: u64,
    pub long_entry_avg: f64,
    pub long_pnl: f64,
    pub long_liq_px_dist: f64,

    // Short position stats (aggregated)
    pub short_ntl: f64,
    pub short_size: f64,
    pub short_traders: u64,
    pub short_entry_avg: f64,
    pub short_pnl: f64,
    pub short_liq_px_dist: f64,
}

/// Asset position statistics from ClickHouse (5-minute buckets)
/// Aggregates all perps for a given asset
#[cfg(feature = "datahub")]
#[derive(Debug, Clone, Serialize, Deserialize, clickhouse::Row)]
pub struct AssetPositionStatistic5m {
    pub ts: u32,
    pub network: String,
    pub asset_id: String, // base token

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

/// Leaderboard (top 10% users) position statistics
#[cfg(feature = "datahub")]
pub type PerpPositionLbStatistic5m = PerpPositionStatistic5m;

#[cfg(feature = "datahub")]
pub type AssetPositionLbStatistic5m = AssetPositionStatistic5m;

#[cfg(feature = "datahub")]
pub mod redis_impl {
    use std::collections::HashMap;

    use redis::AsyncCommands;

    use super::PerpPositionsStatsSnapshot as PerpAggregatedStats;
    use crate::datahub::{
        error::Result,
        redis::{RedisClient, RedisValue, parse::*},
    };

    // by leaderboard
    const PERP_LB_KEY_PREFIX: &str = "perp_v2_lb:";
    // by full-market
    const PERP_FM_KEY_PREFIX: &str = "perp_v2_fm:";

    // Human-readable constants for short field names
    const FIELD_NETWORK: &str = "n";
    const FIELD_EXCHANGE: &str = "e";
    const FIELD_IS_FULL: &str = "f";
    const FIELD_BASE: &str = "b";
    const FIELD_QUOTE: &str = "q";
    const FIELD_LONG_NTL: &str = "ln";
    const FIELD_SHORT_NTL: &str = "sn";
    const FIELD_LONG_SZ: &str = "ls";
    const FIELD_SHORT_SZ: &str = "ss";
    const FIELD_LONG_TRADERS: &str = "lt";
    const FIELD_SHORT_TRADERS: &str = "st";
    const FIELD_LONG_ENTRY: &str = "le";
    const FIELD_SHORT_ENTRY: &str = "se";
    const FIELD_LONG_PNL: &str = "lp";
    const FIELD_SHORT_PNL: &str = "sp";
    const FIELD_LONG_LIQ_DIST: &str = "lld";
    const FIELD_SHORT_LIQ_DIST: &str = "sld";
    const FIELD_UPDATE_TIMESTAMP: &str = "ut";

    fn key(perp_id: &str, is_leaderboard: bool) -> String {
        let prefix = if is_leaderboard { PERP_LB_KEY_PREFIX } else { PERP_FM_KEY_PREFIX };
        format!("{}{}", prefix, perp_id)
    }

    // perp state
    fn perp_stats_to_hash(stats: &PerpAggregatedStats) -> Vec<(&'static str, RedisValue)> {
        vec![
            (FIELD_NETWORK, RedisValue::String(stats.network.clone())),
            (FIELD_EXCHANGE, RedisValue::String(stats.exchange.clone())),
            (FIELD_IS_FULL, RedisValue::Bool(stats.is_full)),
            (FIELD_BASE, RedisValue::String(stats.base.clone())),
            (FIELD_QUOTE, RedisValue::String(stats.quote.clone())),
            (FIELD_LONG_NTL, RedisValue::Float64(stats.long_ntl)),
            (FIELD_SHORT_NTL, RedisValue::Float64(stats.short_ntl)),
            (FIELD_LONG_SZ, RedisValue::Float64(stats.long_sz)),
            (FIELD_SHORT_SZ, RedisValue::Float64(stats.short_sz)),
            (FIELD_LONG_TRADERS, RedisValue::UInt64(stats.long_traders)),
            (FIELD_SHORT_TRADERS, RedisValue::UInt64(stats.short_traders)),
            (FIELD_LONG_ENTRY, RedisValue::Float64(stats.long_avg_entry)),
            (FIELD_SHORT_ENTRY, RedisValue::Float64(stats.short_avg_entry)),
            (FIELD_LONG_PNL, RedisValue::Float64(stats.long_pnl)),
            (FIELD_SHORT_PNL, RedisValue::Float64(stats.short_pnl)),
            (FIELD_LONG_LIQ_DIST, RedisValue::Float64(stats.long_liq_dist)),
            (FIELD_SHORT_LIQ_DIST, RedisValue::Float64(stats.short_liq_dist)),
            (FIELD_UPDATE_TIMESTAMP, RedisValue::Int64(stats.updated_at)),
        ]
    }

    fn hash_to_perp_stats(
        perp_id: &str,
        hash_data: &HashMap<String, String>,
    ) -> Option<PerpAggregatedStats> {
        let network = parse_string_from_map(hash_data, FIELD_NETWORK).ok()?;
        let exchange = parse_string_from_map(hash_data, FIELD_EXCHANGE).ok()?;
        let is_full = parse_bool_from_map(hash_data, FIELD_IS_FULL).ok()?;
        let base = parse_string_from_map(hash_data, FIELD_BASE).ok()?;
        let quote = parse_string_from_map(hash_data, FIELD_QUOTE).ok()?;
        let long_ntl = parse_f64_from_map(hash_data, FIELD_LONG_NTL).ok()?;
        let short_ntl = parse_f64_from_map(hash_data, FIELD_SHORT_NTL).ok()?;
        let long_sz = parse_f64_from_map(hash_data, FIELD_LONG_SZ).ok()?;
        let short_sz = parse_f64_from_map(hash_data, FIELD_SHORT_SZ).ok()?;
        let long_traders = parse_u64_from_map(hash_data, FIELD_LONG_TRADERS).ok()?;
        let short_traders = parse_u64_from_map(hash_data, FIELD_SHORT_TRADERS).ok()?;
        let long_avg_entry = parse_f64_from_map(hash_data, FIELD_LONG_ENTRY).ok()?;
        let short_avg_entry = parse_f64_from_map(hash_data, FIELD_SHORT_ENTRY).ok()?;
        let long_pnl = parse_f64_from_map(hash_data, FIELD_LONG_PNL).ok()?;
        let short_pnl = parse_f64_from_map(hash_data, FIELD_SHORT_PNL).ok()?;
        let long_liq_dist = parse_f64_from_map(hash_data, FIELD_LONG_LIQ_DIST).ok()?;
        let short_liq_dist = parse_f64_from_map(hash_data, FIELD_SHORT_LIQ_DIST).ok()?;
        let updated_at = parse_i64_from_map(hash_data, FIELD_UPDATE_TIMESTAMP).ok()?;

        let stats = PerpAggregatedStats {
            perp_id: perp_id.to_string(),
            network,
            exchange,
            is_full,
            base,
            quote,
            long_ntl,
            short_ntl,
            long_sz,
            short_sz,
            long_traders,
            short_traders,
            long_avg_entry,
            short_avg_entry,
            long_pnl,
            short_pnl,
            long_liq_dist,
            short_liq_dist,
            updated_at,
        };
        Some(stats)
    }

    impl RedisClient {
        pub async fn set_perp_stats(
            &self,
            perp_stats: &PerpAggregatedStats,
            is_leaderboard: bool,
        ) -> Result<()> {
            let key = key(&perp_stats.perp_id, is_leaderboard);
            let mut conn = self.get_connection();
            let hash_data = perp_stats_to_hash(perp_stats);

            let _: () = conn.hset_multiple(key, &hash_data).await?;

            Ok(())
        }

        pub async fn get_perp_stats(
            &self,
            perp_id: &str,
            is_leaderboard: bool,
        ) -> Result<Option<PerpAggregatedStats>> {
            let key = key(perp_id, is_leaderboard);
            let mut conn = self.get_connection();

            let hash_data: HashMap<String, String> = conn.hgetall(&key).await?;

            if hash_data.is_empty() {
                return Ok(None);
            }

            Ok(hash_to_perp_stats(perp_id, &hash_data))
        }
    }
}

#[cfg(feature = "datahub")]
pub mod ch_impl {
    use super::*;
    use crate::{
        datahub::{clickhouse::ClickHouseClient, error::Result},
        schema::stats::Windowed,
        types::timeframe::Timeframe,
    };

    impl ClickHouseClient {
        /// Get perp position statistics for all perps updated within [from_ts, to_ts].
        /// Uses optimized single query with argMaxIf for both current and previous values.
        /// Returns (all_users_stats, leaderboard_stats)
        pub async fn get_recent_perp_position_statistics(
            &self,
            from_ts: i64,
            to_ts: i64,
            tf: Timeframe,
        ) -> Result<(
            Vec<Windowed<PerpPositionKey, PerpPositionStatistic>>,
            Vec<Windowed<PerpPositionKey, PerpPositionStatistic>>,
        )> {
            let tf_secs = tf.duration_secs();
            // 只需要 2 倍 timeframe 的 lookback，不需要 8 天
            // 因为 position 是快照数据，只需要 current 和 previous 两个时间点
            let lookback_secs = tf_secs * 2;

            // All users stats
            let all_users = self
                .get_recent_perp_position_stats_internal(
                    from_ts,
                    to_ts,
                    tf_secs,
                    lookback_secs,
                    false,
                    tf,
                )
                .await?;

            // Leaderboard stats
            let leaderboard = self
                .get_recent_perp_position_stats_internal(
                    from_ts,
                    to_ts,
                    tf_secs,
                    lookback_secs,
                    true,
                    tf,
                )
                .await?;

            Ok((all_users, leaderboard))
        }

        /// Internal helper for optimized perp position query
        async fn get_recent_perp_position_stats_internal(
            &self,
            from_ts: i64,
            to_ts: i64,
            tf_secs: i64,
            lookback_secs: i64,
            is_leaderboard: bool,
            tf: Timeframe,
        ) -> Result<Vec<Windowed<PerpPositionKey, PerpPositionStatistic>>> {
            // For leaderboard, use pre-computed table (REFRESH MV auto-updates)
            // For all users, use perp_position_statistic_5m with uniqMerge
            let sql = if is_leaderboard {
                // Leaderboard uses pre-computed table with already-merged stats
                format!(
                    r#"
                    WITH agg AS (
                        SELECT network, exchange, perp_id,
                            max(ts) AS max_ts,
                            argMax(long_ntl, ts) AS cur_long_ntl,
                            argMax(long_size, ts) AS cur_long_size,
                            argMax(long_traders, ts) AS cur_long_traders,
                            argMax(long_entry_avg, ts) AS cur_long_entry_avg,
                            argMax(long_pnl, ts) AS cur_long_pnl,
                            argMax(COALESCE(long_liq_px_dist, 0), ts) AS cur_long_liq_px_dist,
                            argMax(short_ntl, ts) AS cur_short_ntl,
                            argMax(short_size, ts) AS cur_short_size,
                            argMax(short_traders, ts) AS cur_short_traders,
                            argMax(short_entry_avg, ts) AS cur_short_entry_avg,
                            argMax(short_pnl, ts) AS cur_short_pnl,
                            argMax(COALESCE(short_liq_px_dist, 0), ts) AS cur_short_liq_px_dist,
                            argMaxIf(long_ntl, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_long_ntl,
                            argMaxIf(long_size, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_long_size,
                            argMaxIf(long_traders, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_long_traders,
                            argMaxIf(long_entry_avg, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_long_entry_avg,
                            argMaxIf(long_pnl, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_long_pnl,
                            argMaxIf(COALESCE(long_liq_px_dist, 0), ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_long_liq_px_dist,
                            argMaxIf(short_ntl, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_short_ntl,
                            argMaxIf(short_size, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_short_size,
                            argMaxIf(short_traders, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_short_traders,
                            argMaxIf(short_entry_avg, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_short_entry_avg,
                            argMaxIf(short_pnl, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_short_pnl,
                            argMaxIf(COALESCE(short_liq_px_dist, 0), ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_short_liq_px_dist
                        FROM perp_leaderboard_statistic_5m
                        WHERE ts >= now() - INTERVAL {lookback_secs} SECOND
                          AND (network, exchange, perp_id) IN (
                              SELECT network, exchange, perp_id FROM perp_leaderboard_statistic_5m
                              WHERE ts BETWEEN fromUnixTimestamp64Milli({from_ts}) AND fromUnixTimestamp64Milli({to_ts})
                          )
                        GROUP BY network, exchange, perp_id
                    )
                    SELECT network, exchange, perp_id, toInt64(toUnixTimestamp(max_ts) * 1000) AS updated_at,
                        cur_long_ntl, cur_long_size, cur_long_traders, cur_long_entry_avg, cur_long_pnl, cur_long_liq_px_dist,
                        cur_short_ntl, cur_short_size, cur_short_traders, cur_short_entry_avg, cur_short_pnl, cur_short_liq_px_dist,
                        prev_long_ntl, prev_long_size, prev_long_traders, prev_long_entry_avg, prev_long_pnl, prev_long_liq_px_dist,
                        prev_short_ntl, prev_short_size, prev_short_traders, prev_short_entry_avg, prev_short_pnl, prev_short_liq_px_dist
                    FROM agg
                    "#,
                )
            } else {
                // All users: aggregate from perp_position_statistic_5m with uniqMerge
                format!(
                    r#"
                    WITH agg AS (
                        SELECT network, exchange, perp_id,
                            max(ts) AS max_ts,
                            argMax(long_ntl, ts) AS cur_long_ntl,
                            argMax(long_size, ts) AS cur_long_size,
                            argMax(long_traders, ts) AS cur_long_traders,
                            argMax(long_entry_avg, ts) AS cur_long_entry_avg,
                            argMax(long_pnl, ts) AS cur_long_pnl,
                            argMax(long_liq_px_dist, ts) AS cur_long_liq_px_dist,
                            argMax(short_ntl, ts) AS cur_short_ntl,
                            argMax(short_size, ts) AS cur_short_size,
                            argMax(short_traders, ts) AS cur_short_traders,
                            argMax(short_entry_avg, ts) AS cur_short_entry_avg,
                            argMax(short_pnl, ts) AS cur_short_pnl,
                            argMax(short_liq_px_dist, ts) AS cur_short_liq_px_dist,
                            argMaxIf(long_ntl, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_long_ntl,
                            argMaxIf(long_size, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_long_size,
                            argMaxIf(long_traders, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_long_traders,
                            argMaxIf(long_entry_avg, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_long_entry_avg,
                            argMaxIf(long_pnl, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_long_pnl,
                            argMaxIf(long_liq_px_dist, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_long_liq_px_dist,
                            argMaxIf(short_ntl, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_short_ntl,
                            argMaxIf(short_size, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_short_size,
                            argMaxIf(short_traders, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_short_traders,
                            argMaxIf(short_entry_avg, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_short_entry_avg,
                            argMaxIf(short_pnl, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_short_pnl,
                            argMaxIf(short_liq_px_dist, ts, ts <= now() - INTERVAL {tf_secs} SECOND) AS prev_short_liq_px_dist
                        FROM (
                            SELECT network, exchange, perp_id, ts,
                                sumMerge(long_ntl) AS long_ntl,
                                sumMerge(long_size) AS long_size,
                                uniqMerge(long_traders) AS long_traders,
                                COALESCE(sumMerge(long_entry_sum) / nullIf(sumMerge(long_size_for_entry), 0), 0) AS long_entry_avg,
                                sumMerge(long_pnl) AS long_pnl,
                                COALESCE(1 - sumMerge(long_liq_px_sum) / nullIf(sumMerge(long_liq_ntl), 0), 0) AS long_liq_px_dist,
                                sumMerge(short_ntl) AS short_ntl,
                                sumMerge(short_size) AS short_size,
                                uniqMerge(short_traders) AS short_traders,
                                COALESCE(sumMerge(short_entry_sum) / nullIf(sumMerge(short_size_for_entry), 0), 0) AS short_entry_avg,
                                sumMerge(short_pnl) AS short_pnl,
                                COALESCE(sumMerge(short_liq_px_sum) / nullIf(sumMerge(short_liq_ntl), 0) - 1, 0) AS short_liq_px_dist
                            FROM perp_position_statistic_5m
                            WHERE ts >= now() - INTERVAL {lookback_secs} SECOND
                              AND (network, exchange, perp_id) IN (
                                  SELECT network, exchange, perp_id FROM perp_position_statistic_5m
                                  WHERE ts >= now() - INTERVAL {lookback_secs} SECOND
                                  GROUP BY network, exchange, perp_id
                                  HAVING maxMerge(updated_at) >= {from_ts} AND maxMerge(updated_at) <= {to_ts}
                              )
                            GROUP BY network, exchange, perp_id, ts
                        )
                        GROUP BY network, exchange, perp_id
                    )
                    SELECT network, exchange, perp_id, toInt64(toUnixTimestamp(max_ts) * 1000) AS updated_at,
                        cur_long_ntl, cur_long_size, cur_long_traders, cur_long_entry_avg, cur_long_pnl, cur_long_liq_px_dist,
                        cur_short_ntl, cur_short_size, cur_short_traders, cur_short_entry_avg, cur_short_pnl, cur_short_liq_px_dist,
                        prev_long_ntl, prev_long_size, prev_long_traders, prev_long_entry_avg, prev_long_pnl, prev_long_liq_px_dist,
                        prev_short_ntl, prev_short_size, prev_short_traders, prev_short_entry_avg, prev_short_pnl, prev_short_liq_px_dist
                    FROM agg
                    "#,
                )
            };

            #[derive(Debug, Clone, clickhouse::Row, serde::Deserialize)]
            struct Row {
                network: String,
                exchange: String,
                perp_id: String,
                updated_at: i64,
                cur_long_ntl: f64,
                cur_long_size: f64,
                cur_long_traders: u64,
                cur_long_entry_avg: f64,
                cur_long_pnl: f64,
                cur_long_liq_px_dist: f64,
                cur_short_ntl: f64,
                cur_short_size: f64,
                cur_short_traders: u64,
                cur_short_entry_avg: f64,
                cur_short_pnl: f64,
                cur_short_liq_px_dist: f64,
                prev_long_ntl: f64,
                prev_long_size: f64,
                prev_long_traders: u64,
                prev_long_entry_avg: f64,
                prev_long_pnl: f64,
                prev_long_liq_px_dist: f64,
                prev_short_ntl: f64,
                prev_short_size: f64,
                prev_short_traders: u64,
                prev_short_entry_avg: f64,
                prev_short_pnl: f64,
                prev_short_liq_px_dist: f64,
            }

            impl Row {
                fn into_windowed(
                    self,
                    is_leaderboard: bool,
                    tf: Timeframe,
                ) -> Windowed<PerpPositionKey, PerpPositionStatistic> {
                    Windowed {
                        key: PerpPositionKey {
                            network: self.network,
                            exchange: self.exchange,
                            perp_id: self.perp_id,
                            is_leaderboard,
                        },
                        tf,
                        updated_at: self.updated_at,
                        current: PerpPositionStatistic {
                            long_ntl: self.cur_long_ntl,
                            long_size: self.cur_long_size,
                            long_traders: self.cur_long_traders,
                            long_entry_avg: self.cur_long_entry_avg,
                            long_pnl: self.cur_long_pnl,
                            long_liq_px_dist: self.cur_long_liq_px_dist,
                            short_ntl: self.cur_short_ntl,
                            short_size: self.cur_short_size,
                            short_traders: self.cur_short_traders,
                            short_entry_avg: self.cur_short_entry_avg,
                            short_pnl: self.cur_short_pnl,
                            short_liq_px_dist: self.cur_short_liq_px_dist,
                        },
                        previous: PerpPositionStatistic {
                            long_ntl: self.prev_long_ntl,
                            long_size: self.prev_long_size,
                            long_traders: self.prev_long_traders,
                            long_entry_avg: self.prev_long_entry_avg,
                            long_pnl: self.prev_long_pnl,
                            long_liq_px_dist: self.prev_long_liq_px_dist,
                            short_ntl: self.prev_short_ntl,
                            short_size: self.prev_short_size,
                            short_traders: self.prev_short_traders,
                            short_entry_avg: self.prev_short_entry_avg,
                            short_pnl: self.prev_short_pnl,
                            short_liq_px_dist: self.prev_short_liq_px_dist,
                        },
                    }
                }
            }

            let rows = self.client.query(&sql).fetch_all::<Row>().await?;
            Ok(rows.into_iter().map(|r| r.into_windowed(is_leaderboard, tf)).collect())
        }
    }
}

#[cfg(feature = "datahub")]
pub mod pg_impl {
    use super::*;
    use crate::{
        datahub::{error::Result, postgres::PgHandle},
        schema::stats::{Windowed, dedup_windowed},
        types::timeframe::Timeframe,
    };
    use sqlx::{PgExecutor, Postgres, QueryBuilder, Row};

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        /// Upsert windowed perp position statistics
        pub async fn upsert_windowed_perp_position_statistics(
            self,
            stats: &[Windowed<PerpPositionKey, PerpPositionStatistic>],
        ) -> Result<()>
        where
            E: Copy,
        {
            if stats.is_empty() {
                return Ok(());
            }

            let deduped = dedup_windowed(stats);
            // 19 columns → 65535/19 ≈ 3449, use 3400 for safety
            let chunk_size = 3400;

            for chunk in deduped.chunks(chunk_size) {
                // Flatten to (is_current, windowed_ref) pairs
                let rows: Vec<_> = chunk.iter().flat_map(|w| [(true, *w), (false, *w)]).collect();

                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                    "INSERT INTO perp_position_statistic (network, exchange, perp_id, timeframe, is_leaderboard, is_current, updated_at, long_ntl, long_size, long_traders, long_entry_avg, long_pnl, long_liq_px_dist, short_ntl, short_size, short_traders, short_entry_avg, short_pnl, short_liq_px_dist) ",
                );

                qb.push_values(rows, |mut b, (is_current, w)| {
                    let stat = if is_current { &w.current } else { &w.previous };
                    b.push_bind(&w.key.network)
                        .push_bind(&w.key.exchange)
                        .push_bind(&w.key.perp_id)
                        .push_bind(w.tf.as_str())
                        .push_bind(w.key.is_leaderboard)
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

                qb.push(
                    " ON CONFLICT (network, exchange, perp_id, timeframe, is_leaderboard, is_current) DO UPDATE SET \
                     updated_at = EXCLUDED.updated_at, \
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

        /// Query perp position statistics by (network, exchange, perp_id, timeframe,
        /// is_leaderboard)
        pub async fn get_perp_position_statistic(
            self,
            network: &str,
            exchange: &str,
            perp_id: &str,
            timeframe: Timeframe,
            is_leaderboard: bool,
        ) -> Result<Option<Windowed<PerpPositionKey, PerpPositionStatistic>>> {
            let row = sqlx::query(
                r#"
                SELECT
                    c.network, c.exchange, c.perp_id, c.timeframe, c.is_leaderboard, c.updated_at,
                    c.long_ntl, c.long_size, c.long_traders, c.long_entry_avg, c.long_pnl, c.long_liq_px_dist,
                    c.short_ntl, c.short_size, c.short_traders, c.short_entry_avg, c.short_pnl, c.short_liq_px_dist,
                    COALESCE(p.updated_at, 0) AS prev_updated_at,
                    COALESCE(p.long_ntl, 0) AS prev_long_ntl,
                    COALESCE(p.long_size, 0) AS prev_long_size,
                    COALESCE(p.long_traders, 0) AS prev_long_traders,
                    COALESCE(p.long_entry_avg, 0) AS prev_long_entry_avg,
                    COALESCE(p.long_pnl, 0) AS prev_long_pnl,
                    COALESCE(p.long_liq_px_dist, 0) AS prev_long_liq_px_dist,
                    COALESCE(p.short_ntl, 0) AS prev_short_ntl,
                    COALESCE(p.short_size, 0) AS prev_short_size,
                    COALESCE(p.short_traders, 0) AS prev_short_traders,
                    COALESCE(p.short_entry_avg, 0) AS prev_short_entry_avg,
                    COALESCE(p.short_pnl, 0) AS prev_short_pnl,
                    COALESCE(p.short_liq_px_dist, 0) AS prev_short_liq_px_dist
                FROM perp_position_statistic c
                LEFT JOIN perp_position_statistic p
                    ON c.network = p.network AND c.exchange = p.exchange AND c.perp_id = p.perp_id
                    AND c.timeframe = p.timeframe AND c.is_leaderboard = p.is_leaderboard AND p.is_current = false
                WHERE c.network = $1 AND c.exchange = $2 AND c.perp_id = $3 AND c.timeframe = $4
                  AND c.is_leaderboard = $5 AND c.is_current = true
                "#,
            )
            .bind(network)
            .bind(exchange)
            .bind(perp_id)
            .bind(timeframe.as_str())
            .bind(is_leaderboard)
            .fetch_optional(self.executor)
            .await?;

            if let Some(row) = row {
                Ok(Some(Windowed {
                    key: PerpPositionKey {
                        network: row.try_get("network")?,
                        exchange: row.try_get("exchange")?,
                        perp_id: row.try_get("perp_id")?,
                        is_leaderboard: row.try_get("is_leaderboard")?,
                    },
                    tf: timeframe,
                    updated_at: row.try_get("updated_at")?,
                    current: PerpPositionStatistic {
                        long_ntl: row.try_get("long_ntl")?,
                        long_size: row.try_get("long_size")?,
                        long_traders: row.try_get::<i64, _>("long_traders")? as u64,
                        long_entry_avg: row.try_get("long_entry_avg")?,
                        long_pnl: row.try_get("long_pnl")?,
                        long_liq_px_dist: row.try_get("long_liq_px_dist")?,
                        short_ntl: row.try_get("short_ntl")?,
                        short_size: row.try_get("short_size")?,
                        short_traders: row.try_get::<i64, _>("short_traders")? as u64,
                        short_entry_avg: row.try_get("short_entry_avg")?,
                        short_pnl: row.try_get("short_pnl")?,
                        short_liq_px_dist: row.try_get("short_liq_px_dist")?,
                    },
                    previous: PerpPositionStatistic {
                        long_ntl: row.try_get("prev_long_ntl").unwrap_or(0.0),
                        long_size: row.try_get("prev_long_size").unwrap_or(0.0),
                        long_traders: row.try_get::<i64, _>("prev_long_traders").unwrap_or(0)
                            as u64,
                        long_entry_avg: row.try_get("prev_long_entry_avg").unwrap_or(0.0),
                        long_pnl: row.try_get("prev_long_pnl").unwrap_or(0.0),
                        long_liq_px_dist: row.try_get("prev_long_liq_px_dist").unwrap_or(0.0),
                        short_ntl: row.try_get("prev_short_ntl").unwrap_or(0.0),
                        short_size: row.try_get("prev_short_size").unwrap_or(0.0),
                        short_traders: row.try_get::<i64, _>("prev_short_traders").unwrap_or(0)
                            as u64,
                        short_entry_avg: row.try_get("prev_short_entry_avg").unwrap_or(0.0),
                        short_pnl: row.try_get("prev_short_pnl").unwrap_or(0.0),
                        short_liq_px_dist: row.try_get("prev_short_liq_px_dist").unwrap_or(0.0),
                    },
                }))
            } else {
                Ok(None)
            }
        }
    }
}
