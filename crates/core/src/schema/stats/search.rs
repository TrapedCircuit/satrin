use serde::{Deserialize, Serialize};

/// Key structure for perp asset statistics
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PerpAssetKey {
    pub network: String,
    pub asset_id: String,
    pub timeframe: String,
}

/// Windowed data container with current and previous snapshots
#[derive(Debug, Clone)]
pub struct Windowed<K, S> {
    pub key: K,
    pub current: S,
    pub previous: S,
}

/// Flat perp asset statistic structure for Redis storage
/// Uses `#[serde(flatten)]` to compose multiple sub-structures
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerpAssetStatistic {
    pub network: String,
    pub asset_id: String,
    pub timeframe: String,
    pub updated_at: i64,

    #[serde(flatten)]
    pub state: PerpAssetStateStatistic,
    #[serde(flatten)]
    pub trade: PerpAssetTradeStatistic,
    #[serde(flatten)]
    pub position: PerpAssetPositionStatistic,

    // Pre-computed delta fields (current vs previous)
    // Set to 0.0 for previous snapshots, computed for current snapshots
    #[serde(default)]
    pub price_change_delta: f64,
    #[serde(default)]
    pub volume_change_delta: f64,
    #[serde(default)]
    pub oi_change_delta: f64,
}

/// State statistics (price, OI, funding, etc.)
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PerpAssetStateStatistic {
    pub px: f64,
    pub market_cap: Option<f64>,
    pub fdv: Option<f64>,
    pub liquidity: f64,
    pub open_interest: f64,
    pub funding_rate: f64,
    pub day_volume: f64,
}

/// Trade statistics (volume, txns, makers, etc.)
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PerpAssetTradeStatistic {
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

/// Position statistics (long/short notional, size, traders, etc.)
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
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

impl PerpAssetStatistic {
    /// Compute delta: (current - previous) / previous
    pub fn compute_delta(current: f64, previous: f64) -> f64 {
        if previous > 0.0 {
            (current - previous) / previous
        } else {
            0.0
        }
    }
}

impl<K> Windowed<K, PerpAssetStatistic> {
    /// Compute and set delta fields on current snapshot based on previous
    pub fn compute_deltas(&mut self) {
        self.current.price_change_delta = PerpAssetStatistic::compute_delta(
            self.current.trade.latest_px,
            self.previous.trade.latest_px,
        );
        self.current.volume_change_delta = PerpAssetStatistic::compute_delta(
            self.current.trade.volume,
            self.previous.trade.volume,
        );
        self.current.oi_change_delta = PerpAssetStatistic::compute_delta(
            self.current.state.open_interest,
            self.previous.state.open_interest,
        );
        // Previous snapshot deltas stay at 0.0 (default)
    }
}

// ============================================================================
// Redis Search Implementation
// ============================================================================

#[cfg(feature = "datahub")]
pub mod redis_impl {
    use super::*;
    use crate::datahub::{
        error::Result,
        redis::{RedisClient, RedisValue, parse::parse_redis_search_result},
    };
    use redis::AsyncCommands;
    use std::collections::HashMap;

    // Redis key prefixes - separate current and previous for optimized indexing
    // Only current data is indexed for search, previous is stored for reference only
    const KEY_PREFIX_CURRENT: &str = "perp_asset:cur:";
    const KEY_PREFIX_PREVIOUS: &str = "perp_asset:prev:";
    const INDEX_NAME: &str = "perp_asset_idx";

    // Short field names for Redis storage efficiency
    const F_NETWORK: &str = "nw";
    const F_ASSET_ID: &str = "aid";
    const F_TIMEFRAME: &str = "tf";
    const F_UPDATED_AT: &str = "ua";
    // State fields
    const F_PX: &str = "px";
    const F_MARKET_CAP: &str = "mc";
    const F_FDV: &str = "fdv";
    const F_LIQUIDITY: &str = "liq";
    const F_OPEN_INTEREST: &str = "oi";
    const F_FUNDING_RATE: &str = "fr";
    const F_DAY_VOLUME: &str = "dv";
    // Trade fields
    const F_LATEST_PX: &str = "lpx";
    const F_VOLUME: &str = "vol";
    const F_BUY_VOLUME: &str = "bvol";
    const F_SELL_VOLUME: &str = "svol";
    const F_TXNS: &str = "tx";
    const F_BUY_TXNS: &str = "btx";
    const F_SELL_TXNS: &str = "stx";
    const F_MAKERS: &str = "mk";
    const F_BUYERS: &str = "by";
    const F_SELLERS: &str = "sl";
    // Position fields
    const F_LONG_NTL: &str = "lntl";
    const F_LONG_SIZE: &str = "lsz";
    const F_LONG_TRADERS: &str = "ltr";
    const F_LONG_ENTRY_AVG: &str = "lea";
    const F_LONG_PNL: &str = "lpnl";
    const F_LONG_LIQ_PX_DIST: &str = "lliq";
    const F_SHORT_NTL: &str = "sntl";
    const F_SHORT_SIZE: &str = "ssz";
    const F_SHORT_TRADERS: &str = "str";
    const F_SHORT_ENTRY_AVG: &str = "sea";
    const F_SHORT_PNL: &str = "spnl";
    const F_SHORT_LIQ_PX_DIST: &str = "sliq";
    // Derived fields (only meaningful for is_current=true)
    const F_PRICE_CHANGE_DELTA: &str = "pcd";
    const F_VOLUME_CHANGE_DELTA: &str = "vcd";
    const F_OI_CHANGE_DELTA: &str = "oicd";

    /// Sort options for queries
    #[derive(Debug, Clone, Copy, Default)]
    pub enum SortBy {
        #[default]
        Volume,
        PriceChangeDelta,
        OpenInterest,
        FundingRate,
        UpdatedAt,
    }

    impl SortBy {
        fn as_field(&self) -> &'static str {
            match self {
                Self::Volume => F_VOLUME,
                Self::PriceChangeDelta => F_PRICE_CHANGE_DELTA,
                Self::OpenInterest => F_OPEN_INTEREST,
                Self::FundingRate => F_FUNDING_RATE,
                Self::UpdatedAt => F_UPDATED_AT,
            }
        }
    }

    /// Query filters for searching perp asset statistics
    #[derive(Debug, Clone, Default)]
    pub struct QueryFilters {
        pub network: Option<String>,
        pub timeframe: Option<String>,
        pub volume_min: Option<f64>,
        pub volume_max: Option<f64>,
        pub funding_min: Option<f64>,
        pub funding_max: Option<f64>,
        pub open_interest_min: Option<f64>,
        pub open_interest_max: Option<f64>,
        pub sort_by: SortBy,
        pub sort_desc: bool,
        pub limit: Option<u32>,
        pub offset: Option<u32>,
    }

    impl RedisClient {
        // ====================================================================
        // Key Construction
        // ====================================================================

        fn perp_asset_key(network: &str, asset_id: &str, timeframe: &str, is_current: bool) -> String {
            let prefix = if is_current { KEY_PREFIX_CURRENT } else { KEY_PREFIX_PREVIOUS };
            format!("{}{}:{}:{}", prefix, network, asset_id, timeframe)
        }

        // ====================================================================
        // Index Management
        // ====================================================================

        /// Create the Redis Search index for perp asset statistics
        pub async fn create_perp_asset_index(&self) -> Result<()> {
            let mut conn = self.get_connection();

            // Check if index exists
            let existing: Vec<String> = redis::cmd("FT._LIST").query_async(&mut conn).await?;
            if existing.contains(&INDEX_NAME.to_string()) {
                tracing::debug!("Index {} already exists", INDEX_NAME);
                return Ok(());
            }

            let start = std::time::Instant::now();
            tracing::info!("Creating Redis Search index: {}", INDEX_NAME);

            // Only index current data (KEY_PREFIX_CURRENT)
            // Previous data is stored separately and not indexed (for reference only)
            let _: () = redis::cmd("FT.CREATE")
                .arg(INDEX_NAME)
                .arg("ON")
                .arg("HASH")
                .arg("PREFIX")
                .arg("1")
                .arg(KEY_PREFIX_CURRENT) // Only index current prefix!
                .arg("SCHEMA")
                // Key fields - TAG for exact match filtering
                .arg(F_NETWORK)
                .arg("TAG")
                .arg(F_ASSET_ID)
                .arg("TAG")
                .arg(F_TIMEFRAME)
                .arg("TAG")
                // Timestamps - NUMERIC SORTABLE
                .arg(F_UPDATED_AT)
                .arg("NUMERIC")
                .arg("SORTABLE")
                // State fields - NUMERIC SORTABLE for filtering/sorting
                .arg(F_OPEN_INTEREST)
                .arg("NUMERIC")
                .arg("SORTABLE")
                .arg(F_FUNDING_RATE)
                .arg("NUMERIC")
                .arg("SORTABLE")
                .arg(F_LIQUIDITY)
                .arg("NUMERIC")
                .arg("SORTABLE")
                // Trade fields
                .arg(F_VOLUME)
                .arg("NUMERIC")
                .arg("SORTABLE")
                .arg(F_LATEST_PX)
                .arg("NUMERIC")
                .arg("SORTABLE")
                .arg(F_TXNS)
                .arg("NUMERIC")
                .arg("SORTABLE")
                .arg(F_MAKERS)
                .arg("NUMERIC")
                .arg("SORTABLE")
                // Position fields
                .arg(F_LONG_NTL)
                .arg("NUMERIC")
                .arg("SORTABLE")
                .arg(F_SHORT_NTL)
                .arg("NUMERIC")
                .arg("SORTABLE")
                // Derived fields - key for sorting
                .arg(F_PRICE_CHANGE_DELTA)
                .arg("NUMERIC")
                .arg("SORTABLE")
                .arg(F_VOLUME_CHANGE_DELTA)
                .arg("NUMERIC")
                .arg("SORTABLE")
                .arg(F_OI_CHANGE_DELTA)
                .arg("NUMERIC")
                .arg("SORTABLE")
                .query_async(&mut conn)
                .await?;

            tracing::info!("Index {} created in {:?}", INDEX_NAME, start.elapsed());
            Ok(())
        }

        /// Drop the Redis Search index
        pub async fn drop_perp_asset_index(&self) -> Result<()> {
            let mut conn = self.get_connection();
            let existing: Vec<String> = redis::cmd("FT._LIST").query_async(&mut conn).await?;
            if existing.contains(&INDEX_NAME.to_string()) {
                let _: () = redis::cmd("FT.DROPINDEX")
                    .arg(INDEX_NAME)
                    .query_async(&mut conn)
                    .await?;
                tracing::info!("Index {} dropped", INDEX_NAME);
            }
            Ok(())
        }

        // ====================================================================
        // Data Write Operations
        // ====================================================================

        /// Convert a PerpAssetStatistic to Redis hash fields
        fn stat_to_hash(stat: &PerpAssetStatistic) -> Vec<(&'static str, RedisValue)> {
            let mut fields = vec![
                // Key fields
                (F_NETWORK, RedisValue::String(stat.network.clone())),
                (F_ASSET_ID, RedisValue::String(stat.asset_id.clone())),
                (F_TIMEFRAME, RedisValue::String(stat.timeframe.clone())),
                (F_UPDATED_AT, RedisValue::Int64(stat.updated_at)),
                // State fields
                (F_PX, RedisValue::Float64(stat.state.px)),
                (F_LIQUIDITY, RedisValue::Float64(stat.state.liquidity)),
                (F_OPEN_INTEREST, RedisValue::Float64(stat.state.open_interest)),
                (F_FUNDING_RATE, RedisValue::Float64(stat.state.funding_rate)),
                (F_DAY_VOLUME, RedisValue::Float64(stat.state.day_volume)),
                // Trade fields
                (F_LATEST_PX, RedisValue::Float64(stat.trade.latest_px)),
                (F_VOLUME, RedisValue::Float64(stat.trade.volume)),
                (F_BUY_VOLUME, RedisValue::Float64(stat.trade.buy_volume)),
                (F_SELL_VOLUME, RedisValue::Float64(stat.trade.sell_volume)),
                (F_TXNS, RedisValue::UInt64(stat.trade.txns)),
                (F_BUY_TXNS, RedisValue::UInt64(stat.trade.buy_txns)),
                (F_SELL_TXNS, RedisValue::UInt64(stat.trade.sell_txns)),
                (F_MAKERS, RedisValue::UInt64(stat.trade.makers)),
                (F_BUYERS, RedisValue::UInt64(stat.trade.buyers)),
                (F_SELLERS, RedisValue::UInt64(stat.trade.sellers)),
                // Position fields
                (F_LONG_NTL, RedisValue::Float64(stat.position.long_ntl)),
                (F_LONG_SIZE, RedisValue::Float64(stat.position.long_size)),
                (F_LONG_TRADERS, RedisValue::UInt64(stat.position.long_traders)),
                (F_LONG_ENTRY_AVG, RedisValue::Float64(stat.position.long_entry_avg)),
                (F_LONG_PNL, RedisValue::Float64(stat.position.long_pnl)),
                (F_LONG_LIQ_PX_DIST, RedisValue::Float64(stat.position.long_liq_px_dist)),
                (F_SHORT_NTL, RedisValue::Float64(stat.position.short_ntl)),
                (F_SHORT_SIZE, RedisValue::Float64(stat.position.short_size)),
                (F_SHORT_TRADERS, RedisValue::UInt64(stat.position.short_traders)),
                (F_SHORT_ENTRY_AVG, RedisValue::Float64(stat.position.short_entry_avg)),
                (F_SHORT_PNL, RedisValue::Float64(stat.position.short_pnl)),
                (F_SHORT_LIQ_PX_DIST, RedisValue::Float64(stat.position.short_liq_px_dist)),
                // Derived fields
                (F_PRICE_CHANGE_DELTA, RedisValue::Float64(stat.price_change_delta)),
                (F_VOLUME_CHANGE_DELTA, RedisValue::Float64(stat.volume_change_delta)),
                (F_OI_CHANGE_DELTA, RedisValue::Float64(stat.oi_change_delta)),
            ];

            // Optional fields
            if let Some(mc) = stat.state.market_cap {
                fields.push((F_MARKET_CAP, RedisValue::Float64(mc)));
            }
            if let Some(fdv) = stat.state.fdv {
                fields.push((F_FDV, RedisValue::Float64(fdv)));
            }

            fields
        }

        /// Set perp asset statistics from windowed data (saves both current and previous)
        /// This is the primary write method - computes deltas and stores both snapshots
        pub async fn set_perp_asset_statistics_windowed(
            &self,
            windowed: &[Windowed<PerpAssetKey, PerpAssetStatistic>],
        ) -> Result<()> {
            if windowed.is_empty() {
                return Ok(());
            }

            let mut conn = self.get_connection();
            let mut pipe = redis::pipe();

            for w in windowed {
                // Clone and compute deltas
                let mut current = w.current.clone();
                current.price_change_delta = PerpAssetStatistic::compute_delta(
                    w.current.trade.latest_px,
                    w.previous.trade.latest_px,
                );
                current.volume_change_delta = PerpAssetStatistic::compute_delta(
                    w.current.trade.volume,
                    w.previous.trade.volume,
                );
                current.oi_change_delta = PerpAssetStatistic::compute_delta(
                    w.current.state.open_interest,
                    w.previous.state.open_interest,
                );

                // Save current snapshot (with computed deltas)
                let current_key = Self::perp_asset_key(
                    &w.key.network,
                    &w.key.asset_id,
                    &w.key.timeframe,
                    true,
                );
                let current_hash = Self::stat_to_hash(&current);
                pipe.hset_multiple(&current_key, &current_hash).ignore();

                // Save previous snapshot (deltas stay at 0.0)
                let previous_key = Self::perp_asset_key(
                    &w.key.network,
                    &w.key.asset_id,
                    &w.key.timeframe,
                    false,
                );
                let previous_hash = Self::stat_to_hash(&w.previous);
                pipe.hset_multiple(&previous_key, &previous_hash).ignore();
            }

            let _: () = pipe.query_async(&mut conn).await?;
            Ok(())
        }

        // ====================================================================
        // Data Read Operations
        // ====================================================================

        /// Parse hash data to PerpAssetStatistic
        fn hash_to_stat(hash: &HashMap<String, String>) -> Result<PerpAssetStatistic> {
            use crate::datahub::redis::parse::*;

            Ok(PerpAssetStatistic {
                network: parse_string_from_map(hash, F_NETWORK)?,
                asset_id: parse_string_from_map(hash, F_ASSET_ID)?,
                timeframe: parse_string_from_map(hash, F_TIMEFRAME)?,
                updated_at: parse_i64_from_map(hash, F_UPDATED_AT)?,
                state: PerpAssetStateStatistic {
                    px: parse_f64_from_map(hash, F_PX)?,
                    market_cap: parse_f64_from_map(hash, F_MARKET_CAP).ok(),
                    fdv: parse_f64_from_map(hash, F_FDV).ok(),
                    liquidity: parse_f64_from_map(hash, F_LIQUIDITY)?,
                    open_interest: parse_f64_from_map(hash, F_OPEN_INTEREST)?,
                    funding_rate: parse_f64_from_map(hash, F_FUNDING_RATE)?,
                    day_volume: parse_f64_from_map(hash, F_DAY_VOLUME)?,
                },
                trade: PerpAssetTradeStatistic {
                    latest_px: parse_f64_from_map(hash, F_LATEST_PX)?,
                    volume: parse_f64_from_map(hash, F_VOLUME)?,
                    buy_volume: parse_f64_from_map(hash, F_BUY_VOLUME)?,
                    sell_volume: parse_f64_from_map(hash, F_SELL_VOLUME)?,
                    txns: parse_u64_from_map(hash, F_TXNS)?,
                    buy_txns: parse_u64_from_map(hash, F_BUY_TXNS)?,
                    sell_txns: parse_u64_from_map(hash, F_SELL_TXNS)?,
                    makers: parse_u64_from_map(hash, F_MAKERS)?,
                    buyers: parse_u64_from_map(hash, F_BUYERS)?,
                    sellers: parse_u64_from_map(hash, F_SELLERS)?,
                },
                position: PerpAssetPositionStatistic {
                    long_ntl: parse_f64_from_map(hash, F_LONG_NTL)?,
                    long_size: parse_f64_from_map(hash, F_LONG_SIZE)?,
                    long_traders: parse_u64_from_map(hash, F_LONG_TRADERS)?,
                    long_entry_avg: parse_f64_from_map(hash, F_LONG_ENTRY_AVG)?,
                    long_pnl: parse_f64_from_map(hash, F_LONG_PNL)?,
                    long_liq_px_dist: parse_f64_from_map(hash, F_LONG_LIQ_PX_DIST)?,
                    short_ntl: parse_f64_from_map(hash, F_SHORT_NTL)?,
                    short_size: parse_f64_from_map(hash, F_SHORT_SIZE)?,
                    short_traders: parse_u64_from_map(hash, F_SHORT_TRADERS)?,
                    short_entry_avg: parse_f64_from_map(hash, F_SHORT_ENTRY_AVG)?,
                    short_pnl: parse_f64_from_map(hash, F_SHORT_PNL)?,
                    short_liq_px_dist: parse_f64_from_map(hash, F_SHORT_LIQ_PX_DIST)?,
                },
                price_change_delta: parse_f64_from_map(hash, F_PRICE_CHANGE_DELTA).unwrap_or(0.0),
                volume_change_delta: parse_f64_from_map(hash, F_VOLUME_CHANGE_DELTA).unwrap_or(0.0),
                oi_change_delta: parse_f64_from_map(hash, F_OI_CHANGE_DELTA).unwrap_or(0.0),
            })
        }

        /// Get a single perp asset statistic by key
        pub async fn get_perp_asset_statistic(
            &self,
            network: &str,
            asset_id: &str,
            timeframe: &str,
            is_current: bool,
        ) -> Result<Option<PerpAssetStatistic>> {
            let key = Self::perp_asset_key(network, asset_id, timeframe, is_current);
            let hash: HashMap<String, String> = self.get_connection().hgetall(&key).await?;
            if hash.is_empty() {
                return Ok(None);
            }
            Ok(Some(Self::hash_to_stat(&hash)?))
        }

        /// Get windowed perp asset statistics (both current and previous)
        pub async fn get_perp_asset_statistic_windowed(
            &self,
            network: &str,
            asset_id: &str,
            timeframe: &str,
        ) -> Result<Option<Windowed<PerpAssetKey, PerpAssetStatistic>>> {
            let current = self.get_perp_asset_statistic(network, asset_id, timeframe, true).await?;
            let previous = self.get_perp_asset_statistic(network, asset_id, timeframe, false).await?;

            match (current, previous) {
                (Some(c), Some(p)) => Ok(Some(Windowed {
                    key: PerpAssetKey {
                        network: network.to_string(),
                        asset_id: asset_id.to_string(),
                        timeframe: timeframe.to_string(),
                    },
                    current: c,
                    previous: p,
                })),
                _ => Ok(None),
            }
        }

        /// Build FT.SEARCH query string from filters
        fn build_search_query(filters: &QueryFilters) -> String {
            let mut parts = Vec::new();

            // Note: No need to filter by is_current since index only contains current records

            // Network filter (exact match)
            if let Some(ref network) = filters.network {
                parts.push(format!("@{}:{{{}}}", F_NETWORK, network));
            }

            // Timeframe filter (exact match)
            if let Some(ref tf) = filters.timeframe {
                parts.push(format!("@{}:{{{}}}", F_TIMEFRAME, tf));
            }

            // Volume range filter
            match (filters.volume_min, filters.volume_max) {
                (Some(min), Some(max)) => {
                    parts.push(format!("@{}:[{} {}]", F_VOLUME, min, max));
                }
                (Some(min), None) => {
                    parts.push(format!("@{}:[{} +inf]", F_VOLUME, min));
                }
                (None, Some(max)) => {
                    parts.push(format!("@{}:[-inf {}]", F_VOLUME, max));
                }
                _ => {}
            }

            // Funding rate range filter
            match (filters.funding_min, filters.funding_max) {
                (Some(min), Some(max)) => {
                    parts.push(format!("@{}:[{} {}]", F_FUNDING_RATE, min, max));
                }
                (Some(min), None) => {
                    parts.push(format!("@{}:[{} +inf]", F_FUNDING_RATE, min));
                }
                (None, Some(max)) => {
                    parts.push(format!("@{}:[-inf {}]", F_FUNDING_RATE, max));
                }
                _ => {}
            }

            // Open interest range filter
            match (filters.open_interest_min, filters.open_interest_max) {
                (Some(min), Some(max)) => {
                    parts.push(format!("@{}:[{} {}]", F_OPEN_INTEREST, min, max));
                }
                (Some(min), None) => {
                    parts.push(format!("@{}:[{} +inf]", F_OPEN_INTEREST, min));
                }
                (None, Some(max)) => {
                    parts.push(format!("@{}:[-inf {}]", F_OPEN_INTEREST, max));
                }
                _ => {}
            }

            // If no filters, match all
            if parts.is_empty() {
                "*".to_string()
            } else {
                parts.join(" ")
            }
        }

        /// Search perp asset statistics with filters and sorting
        pub async fn search_perp_asset_statistics(
            &self,
            filters: QueryFilters,
        ) -> Result<Vec<PerpAssetStatistic>> {
            let mut conn = self.get_connection();

            let query = Self::build_search_query(&filters);
            let sort_field = filters.sort_by.as_field();
            let sort_order = if filters.sort_desc { "DESC" } else { "ASC" };
            let limit = filters.limit.unwrap_or(100).min(1000);
            let offset = filters.offset.unwrap_or(0);

            tracing::debug!(
                "FT.SEARCH {} '{}' SORTBY {} {} LIMIT {} {}",
                INDEX_NAME,
                query,
                sort_field,
                sort_order,
                offset,
                limit
            );

            let result: redis::Value = redis::cmd("FT.SEARCH")
                .arg(INDEX_NAME)
                .arg(&query)
                .arg("SORTBY")
                .arg(sort_field)
                .arg(sort_order)
                .arg("LIMIT")
                .arg(offset)
                .arg(limit)
                .query_async(&mut conn)
                .await?;

            let parsed = parse_redis_search_result(result);
            let mut stats = Vec::with_capacity(parsed.len());

            for hash in parsed {
                match Self::hash_to_stat(&hash) {
                    Ok(stat) => stats.push(stat),
                    Err(e) => {
                        tracing::warn!("Failed to parse perp asset stat: {}", e);
                    }
                }
            }

            Ok(stats)
        }

        /// Get top perp assets by volume for a specific network and timeframe
        pub async fn get_top_perp_assets_by_volume(
            &self,
            network: &str,
            timeframe: &str,
            limit: u32,
        ) -> Result<Vec<PerpAssetStatistic>> {
            self.search_perp_asset_statistics(QueryFilters {
                network: Some(network.to_string()),
                timeframe: Some(timeframe.to_string()),
                sort_by: SortBy::Volume,
                sort_desc: true,
                limit: Some(limit),
                ..Default::default()
            })
            .await
        }

        /// Get top perp assets by price change delta
        pub async fn get_top_perp_assets_by_price_change(
            &self,
            network: &str,
            timeframe: &str,
            limit: u32,
            gainers: bool, // true for gainers (desc), false for losers (asc)
        ) -> Result<Vec<PerpAssetStatistic>> {
            self.search_perp_asset_statistics(QueryFilters {
                network: Some(network.to_string()),
                timeframe: Some(timeframe.to_string()),
                sort_by: SortBy::PriceChangeDelta,
                sort_desc: gainers,
                limit: Some(limit),
                ..Default::default()
            })
            .await
        }

        /// Delete a perp asset statistic (both current and previous)
        pub async fn delete_perp_asset_statistic(
            &self,
            network: &str,
            asset_id: &str,
            timeframe: &str,
        ) -> Result<bool> {
            let key_current = Self::perp_asset_key(network, asset_id, timeframe, true);
            let key_previous = Self::perp_asset_key(network, asset_id, timeframe, false);
            let deleted: i64 =
                self.get_connection().del(&[&key_current, &key_previous]).await?;
            Ok(deleted > 0)
        }

        // ====================================================================
        // Sorted Set Rankings (Pre-computed for O(log N) access)
        // ====================================================================

        /// Sorted Set key pattern: perp_asset:rank:{ranking_type}:{network}:{timeframe}
        fn ranking_key(ranking_type: &str, network: &str, timeframe: &str) -> String {
            format!("perp_asset:rank:{}:{}:{}", ranking_type, network, timeframe)
        }

        /// Compute trend score: combines volume and day_volume for trending assets
        ///
        /// Formula: score = volume + day_volume * DAY_VOLUME_WEIGHT
        ///
        /// This creates a blended ranking where:
        /// - Higher volume = higher score (primary factor)
        /// - Higher day_volume boosts the score (secondary factor)
        ///
        /// The weight (0.5) means day_volume contributes half as much as volume.
        /// Adjust based on your product needs.
        pub fn compute_trend_score(volume: f64, day_volume: f64) -> f64 {
            const DAY_VOLUME_WEIGHT: f64 = 0.5;
            volume + day_volume * DAY_VOLUME_WEIGHT
        }

        /// Alternative: Strict hierarchical score (volume first, day_volume as tiebreaker)
        ///
        /// Formula: score = volume * 1e15 + day_volume
        ///
        /// This ensures volume ALWAYS dominates - day_volume only matters when
        /// volume is exactly equal (rare in practice).
        ///
        /// Limitation: Assumes both values < 1e15 to avoid overflow
        pub fn compute_trend_score_hierarchical(volume: f64, day_volume: f64) -> f64 {
            const SCALE: f64 = 1e15;
            volume * SCALE + day_volume
        }

        /// Update trend ranking for an asset
        ///
        /// Call this whenever you update a perp asset statistic.
        /// Time complexity: O(log N)
        pub async fn update_trend_ranking(
            &self,
            network: &str,
            timeframe: &str,
            asset_id: &str,
            volume: f64,
            day_volume: f64,
        ) -> Result<()> {
            let key = Self::ranking_key("trend", network, timeframe);
            let score = Self::compute_trend_score(volume, day_volume);

            let _: () = redis::cmd("ZADD")
                .arg(&key)
                .arg(score)
                .arg(asset_id)
                .query_async(&mut self.get_connection())
                .await?;

            Ok(())
        }

        /// Batch update trend rankings for multiple assets
        ///
        /// More efficient than calling update_trend_ranking in a loop.
        /// Time complexity: O(M * log N) where M is the number of assets
        pub async fn update_trend_rankings_batch(
            &self,
            network: &str,
            timeframe: &str,
            assets: &[(String, f64, f64)], // (asset_id, volume, day_volume)
        ) -> Result<()> {
            if assets.is_empty() {
                return Ok(());
            }

            let key = Self::ranking_key("trend", network, timeframe);
            let mut cmd = redis::cmd("ZADD");
            cmd.arg(&key);

            for (asset_id, volume, day_volume) in assets {
                let score = Self::compute_trend_score(*volume, *day_volume);
                cmd.arg(score).arg(asset_id);
            }

            let _: () = cmd.query_async(&mut self.get_connection()).await?;
            Ok(())
        }

        /// Get top trending assets (by pre-computed trend score)
        ///
        /// Time complexity: O(log N + limit)
        /// This is MUCH faster than FT.SEARCH for large datasets!
        pub async fn get_top_trending_assets(
            &self,
            network: &str,
            timeframe: &str,
            limit: u32,
            offset: u32,
        ) -> Result<Vec<(String, f64)>> {
            let key = Self::ranking_key("trend", network, timeframe);

            // ZREVRANGE returns highest scores first
            let results: Vec<(String, f64)> = redis::cmd("ZREVRANGE")
                .arg(&key)
                .arg(offset)
                .arg(offset + limit - 1)
                .arg("WITHSCORES")
                .query_async(&mut self.get_connection())
                .await?;

            Ok(results)
        }

        /// Get top trending assets with full details
        ///
        /// This combines the fast Sorted Set lookup with Hash details retrieval.
        /// Time complexity: O(log N + limit * HGETALL)
        pub async fn get_top_trending_assets_with_details(
            &self,
            network: &str,
            timeframe: &str,
            limit: u32,
            offset: u32,
        ) -> Result<Vec<PerpAssetStatistic>> {
            // Step 1: Get asset_ids from sorted set (fast: O(log N))
            let ranked: Vec<(String, f64)> = self
                .get_top_trending_assets(network, timeframe, limit, offset)
                .await?;

            if ranked.is_empty() {
                return Ok(vec![]);
            }

            // Step 2: Fetch full details for each asset (parallel HGETALL)
            let mut results = Vec::with_capacity(ranked.len());
            for (asset_id, _score) in ranked {
                if let Some(stat) = self
                    .get_perp_asset_statistic(network, &asset_id, timeframe, true)
                    .await?
                {
                    results.push(stat);
                }
            }

            Ok(results)
        }

        /// Remove an asset from trend ranking (e.g., when delisted)
        pub async fn remove_from_trend_ranking(
            &self,
            network: &str,
            timeframe: &str,
            asset_id: &str,
        ) -> Result<bool> {
            let key = Self::ranking_key("trend", network, timeframe);
            let removed: i64 = redis::cmd("ZREM")
                .arg(&key)
                .arg(asset_id)
                .query_async(&mut self.get_connection())
                .await?;
            Ok(removed > 0)
        }

        /// Get an asset's current rank in the trend ranking
        /// Returns None if the asset is not in the ranking
        pub async fn get_asset_trend_rank(
            &self,
            network: &str,
            timeframe: &str,
            asset_id: &str,
        ) -> Result<Option<u64>> {
            let key = Self::ranking_key("trend", network, timeframe);

            // ZREVRANK returns rank from highest score (0 = top)
            let rank: Option<u64> = redis::cmd("ZREVRANK")
                .arg(&key)
                .arg(asset_id)
                .query_async(&mut self.get_connection())
                .await?;

            Ok(rank)
        }

        /// Get total count of assets in trend ranking
        pub async fn get_trend_ranking_count(
            &self,
            network: &str,
            timeframe: &str,
        ) -> Result<u64> {
            let key = Self::ranking_key("trend", network, timeframe);
            let count: u64 = redis::cmd("ZCARD")
                .arg(&key)
                .query_async(&mut self.get_connection())
                .await?;
            Ok(count)
        }

        /// Set expiration on trend ranking (useful for time-based rankings)
        pub async fn set_trend_ranking_expiry(
            &self,
            network: &str,
            timeframe: &str,
            seconds: u64,
        ) -> Result<()> {
            let key = Self::ranking_key("trend", network, timeframe);
            let _: () = redis::cmd("EXPIRE")
                .arg(&key)
                .arg(seconds)
                .query_async(&mut self.get_connection())
                .await?;
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_test_windowed(
        asset_id: &str,
        current_px: f64,
        previous_px: f64,
        current_volume: f64,
        previous_volume: f64,
    ) -> Windowed<PerpAssetKey, PerpAssetStatistic> {
        Windowed {
            key: PerpAssetKey {
                network: "hyperliquid".to_string(),
                asset_id: asset_id.to_string(),
                timeframe: "1h".to_string(),
            },
            current: PerpAssetStatistic {
                network: "hyperliquid".to_string(),
                asset_id: asset_id.to_string(),
                timeframe: "1h".to_string(),
                updated_at: 1705000000000,
                state: PerpAssetStateStatistic {
                    px: current_px,
                    open_interest: 1000000.0,
                    funding_rate: 0.0001,
                    liquidity: 500000.0,
                    ..Default::default()
                },
                trade: PerpAssetTradeStatistic {
                    latest_px: current_px,
                    volume: current_volume,
                    buy_volume: current_volume * 0.6,
                    sell_volume: current_volume * 0.4,
                    txns: 1000,
                    ..Default::default()
                },
                position: PerpAssetPositionStatistic {
                    long_ntl: 500000.0,
                    short_ntl: 400000.0,
                    ..Default::default()
                },
                price_change_delta: 0.0,
                volume_change_delta: 0.0,
                oi_change_delta: 0.0,
            },
            previous: PerpAssetStatistic {
                network: "hyperliquid".to_string(),
                asset_id: asset_id.to_string(),
                timeframe: "1h".to_string(),
                updated_at: 1704996400000,
                state: PerpAssetStateStatistic {
                    px: previous_px,
                    open_interest: 900000.0,
                    funding_rate: 0.00008,
                    liquidity: 480000.0,
                    ..Default::default()
                },
                trade: PerpAssetTradeStatistic {
                    latest_px: previous_px,
                    volume: previous_volume,
                    buy_volume: previous_volume * 0.55,
                    sell_volume: previous_volume * 0.45,
                    txns: 800,
                    ..Default::default()
                },
                position: PerpAssetPositionStatistic {
                    long_ntl: 450000.0,
                    short_ntl: 380000.0,
                    ..Default::default()
                },
                price_change_delta: 0.0,
                volume_change_delta: 0.0,
                oi_change_delta: 0.0,
            },
        }
    }

    #[test]
    fn test_windowed_compute_deltas() {
        let mut windowed = create_test_windowed("BTC", 50000.0, 48000.0, 5000000.0, 4000000.0);

        // Before compute_deltas, deltas should be 0.0 (default)
        assert_eq!(windowed.current.price_change_delta, 0.0);

        // Compute deltas
        windowed.compute_deltas();

        // Check current snapshot
        assert_eq!(windowed.current.network, "hyperliquid");
        assert_eq!(windowed.current.asset_id, "BTC");
        assert_eq!(windowed.current.timeframe, "1h");
        assert_eq!(windowed.current.trade.latest_px, 50000.0);
        assert_eq!(windowed.current.trade.volume, 5000000.0);

        // Check previous snapshot
        assert_eq!(windowed.previous.trade.latest_px, 48000.0);
        assert_eq!(windowed.previous.trade.volume, 4000000.0);

        // Check price change delta on current: (50000 - 48000) / 48000 ≈ 0.0417
        assert!((windowed.current.price_change_delta - 0.041666666).abs() < 0.001);

        // Check volume change delta: (5000000 - 4000000) / 4000000 = 0.25
        assert!((windowed.current.volume_change_delta - 0.25).abs() < 0.001);

        // Previous snapshot deltas should stay 0.0
        assert_eq!(windowed.previous.price_change_delta, 0.0);
        assert_eq!(windowed.previous.volume_change_delta, 0.0);
    }
}

#[cfg(all(test, feature = "datahub"))]
mod redis_tests {
    use super::*;
    use crate::datahub::redis::RedisClient;
    use redis_impl::{QueryFilters, SortBy};

    fn create_test_windowed(
        asset_id: &str,
        current_px: f64,
        previous_px: f64,
        current_volume: f64,
        previous_volume: f64,
        funding_rate: f64,
    ) -> Windowed<PerpAssetKey, PerpAssetStatistic> {
        Windowed {
            key: PerpAssetKey {
                network: "hyperliquid".to_string(),
                asset_id: asset_id.to_string(),
                timeframe: "1h".to_string(),
            },
            current: PerpAssetStatistic {
                network: "hyperliquid".to_string(),
                asset_id: asset_id.to_string(),
                timeframe: "1h".to_string(),
                updated_at: 1705000000000,
                state: PerpAssetStateStatistic {
                    px: current_px,
                    open_interest: current_volume * 0.2,
                    funding_rate,
                    liquidity: current_volume * 0.1,
                    day_volume: current_volume,
                    ..Default::default()
                },
                trade: PerpAssetTradeStatistic {
                    latest_px: current_px,
                    volume: current_volume,
                    buy_volume: current_volume * 0.6,
                    sell_volume: current_volume * 0.4,
                    txns: (current_volume / 1000.0) as u64,
                    buy_txns: (current_volume / 1000.0 * 0.6) as u64,
                    sell_txns: (current_volume / 1000.0 * 0.4) as u64,
                    makers: 100,
                    buyers: 60,
                    sellers: 40,
                },
                position: PerpAssetPositionStatistic {
                    long_ntl: current_volume * 0.1,
                    long_size: current_volume * 0.002,
                    long_traders: 50,
                    short_ntl: current_volume * 0.08,
                    short_size: current_volume * 0.0016,
                    short_traders: 40,
                    ..Default::default()
                },
                price_change_delta: 0.0,
                volume_change_delta: 0.0,
                oi_change_delta: 0.0,
            },
            previous: PerpAssetStatistic {
                network: "hyperliquid".to_string(),
                asset_id: asset_id.to_string(),
                timeframe: "1h".to_string(),
                updated_at: 1704996400000,
                state: PerpAssetStateStatistic {
                    px: previous_px,
                    open_interest: previous_volume * 0.2,
                    funding_rate: funding_rate * 0.9,
                    liquidity: previous_volume * 0.1,
                    day_volume: previous_volume,
                    ..Default::default()
                },
                trade: PerpAssetTradeStatistic {
                    latest_px: previous_px,
                    volume: previous_volume,
                    buy_volume: previous_volume * 0.55,
                    sell_volume: previous_volume * 0.45,
                    txns: (previous_volume / 1000.0) as u64,
                    buy_txns: (previous_volume / 1000.0 * 0.55) as u64,
                    sell_txns: (previous_volume / 1000.0 * 0.45) as u64,
                    makers: 90,
                    buyers: 50,
                    sellers: 40,
                },
                position: PerpAssetPositionStatistic {
                    long_ntl: previous_volume * 0.09,
                    long_size: previous_volume * 0.0018,
                    long_traders: 45,
                    short_ntl: previous_volume * 0.07,
                    short_size: previous_volume * 0.0014,
                    short_traders: 35,
                    ..Default::default()
                },
                price_change_delta: 0.0,
                volume_change_delta: 0.0,
                oi_change_delta: 0.0,
            },
        }
    }

    async fn get_redis_client() -> RedisClient {
        let redis_url =
            std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379/0".to_string());
        RedisClient::new(&redis_url).await.expect("Failed to connect to Redis")
    }

    async fn cleanup_test_data(redis: &RedisClient) {
        // Delete all test keys
        let assets = ["BTC", "ETH", "SOL", "ARB", "DOGE"];
        for asset in assets {
            let _ = redis.delete_perp_asset_statistic("hyperliquid", asset, "1h").await;
        }
    }

    #[tokio::test]
    async fn test_redis_index_creation() {
        let redis = get_redis_client().await;

        // Drop and recreate index
        let _ = redis.drop_perp_asset_index().await;
        redis.create_perp_asset_index().await.expect("Failed to create index");

        // Creating again should be idempotent
        redis.create_perp_asset_index().await.expect("Index creation should be idempotent");
    }

    #[tokio::test]
    async fn test_redis_set_and_get_windowed() {
        let redis = get_redis_client().await;
        cleanup_test_data(&redis).await;
        redis.create_perp_asset_index().await.unwrap();

        // Create test data
        let windowed = vec![create_test_windowed("BTC", 50000.0, 48000.0, 5000000.0, 4000000.0, 0.0001)];

        // Save windowed data
        redis.set_perp_asset_statistics_windowed(&windowed).await.expect("Failed to save");

        // Get windowed data back
        let result = redis
            .get_perp_asset_statistic_windowed("hyperliquid", "BTC", "1h")
            .await
            .expect("Failed to get");

        assert!(result.is_some());
        let pair = result.unwrap();

        assert_eq!(pair.current.trade.latest_px, 50000.0);
        assert_eq!(pair.previous.trade.latest_px, 48000.0);

        // Check delta calculation
        let expected_delta = (50000.0 - 48000.0) / 48000.0;
        assert!((pair.current.price_change_delta - expected_delta).abs() < 0.0001);

        cleanup_test_data(&redis).await;
    }

    #[tokio::test]
    async fn test_redis_search_by_volume() {
        let redis = get_redis_client().await;
        cleanup_test_data(&redis).await;
        redis.create_perp_asset_index().await.unwrap();

        // Create test data with different volumes
        let test_data = vec![
            create_test_windowed("BTC", 50000.0, 48000.0, 10000000.0, 9000000.0, 0.0001),
            create_test_windowed("ETH", 3000.0, 2900.0, 5000000.0, 4500000.0, 0.00015),
            create_test_windowed("SOL", 100.0, 95.0, 2000000.0, 1800000.0, 0.0002),
        ];

        redis.set_perp_asset_statistics_windowed(&test_data).await.expect("Failed to save");

        // Wait for indexing
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        // Search top by volume
        let results = redis
            .get_top_perp_assets_by_volume("hyperliquid", "1h", 10)
            .await
            .expect("Search failed");

        println!("Search results: {} items", results.len());
        for r in &results {
            println!("  {} - volume: {}, price_delta: {:.4}", r.asset_id, r.trade.volume, r.price_change_delta);
        }

        assert_eq!(results.len(), 3);
        // Should be sorted by volume DESC
        assert_eq!(results[0].asset_id, "BTC");
        assert_eq!(results[1].asset_id, "ETH");
        assert_eq!(results[2].asset_id, "SOL");

        cleanup_test_data(&redis).await;
    }

    #[tokio::test]
    async fn test_redis_search_by_price_change() {
        let redis = get_redis_client().await;
        cleanup_test_data(&redis).await;
        redis.create_perp_asset_index().await.unwrap();

        // Create test data with different price changes
        // BTC: +4.17%, ETH: +3.45%, SOL: +5.26%, ARB: -2%, DOGE: +10%
        let test_data = vec![
            create_test_windowed("BTC", 50000.0, 48000.0, 5000000.0, 4000000.0, 0.0001),   // +4.17%
            create_test_windowed("ETH", 3000.0, 2900.0, 4000000.0, 3500000.0, 0.00012),    // +3.45%
            create_test_windowed("SOL", 100.0, 95.0, 2000000.0, 1800000.0, 0.0002),        // +5.26%
            create_test_windowed("ARB", 1.0, 1.02, 1000000.0, 900000.0, 0.00008),          // -1.96%
            create_test_windowed("DOGE", 0.11, 0.10, 500000.0, 400000.0, 0.00005),         // +10%
        ];

        redis.set_perp_asset_statistics_windowed(&test_data).await.expect("Failed to save");

        // Wait for indexing
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        // Get top gainers
        let gainers = redis
            .get_top_perp_assets_by_price_change("hyperliquid", "1h", 10, true)
            .await
            .expect("Search failed");

        println!("Top gainers:");
        for r in &gainers {
            println!("  {} - price_delta: {:.4}%", r.asset_id, r.price_change_delta * 100.0);
        }

        assert!(!gainers.is_empty());
        // DOGE should be first (highest gain)
        assert_eq!(gainers[0].asset_id, "DOGE");

        // Get top losers
        let losers = redis
            .get_top_perp_assets_by_price_change("hyperliquid", "1h", 10, false)
            .await
            .expect("Search failed");

        println!("Top losers:");
        for r in &losers {
            println!("  {} - price_delta: {:.4}%", r.asset_id, r.price_change_delta * 100.0);
        }

        // ARB should be first (only loser)
        assert_eq!(losers[0].asset_id, "ARB");

        cleanup_test_data(&redis).await;
    }

    #[tokio::test]
    async fn test_redis_search_with_filters() {
        let redis = get_redis_client().await;
        cleanup_test_data(&redis).await;
        redis.create_perp_asset_index().await.unwrap();

        let test_data = vec![
            create_test_windowed("BTC", 50000.0, 48000.0, 10000000.0, 9000000.0, 0.0001),
            create_test_windowed("ETH", 3000.0, 2900.0, 5000000.0, 4500000.0, 0.0003),
            create_test_windowed("SOL", 100.0, 95.0, 2000000.0, 1800000.0, 0.0005),
        ];

        redis.set_perp_asset_statistics_windowed(&test_data).await.expect("Failed to save");
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        // Filter by volume min
        let results = redis
            .search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                volume_min: Some(4000000.0),
                sort_by: SortBy::Volume,
                sort_desc: true,
                ..Default::default()
            })
            .await
            .expect("Search failed");

        println!("Volume >= 4M results: {} items", results.len());
        assert_eq!(results.len(), 2); // BTC and ETH
        assert_eq!(results[0].asset_id, "BTC");
        assert_eq!(results[1].asset_id, "ETH");

        // Filter by funding rate
        let results = redis
            .search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                funding_min: Some(0.0002),
                sort_by: SortBy::FundingRate,
                sort_desc: true,
                ..Default::default()
            })
            .await
            .expect("Search failed");

        println!("Funding >= 0.0002 results: {} items", results.len());
        for r in &results {
            println!("  {} - funding: {}", r.asset_id, r.state.funding_rate);
        }
        assert_eq!(results.len(), 2); // ETH and SOL

        cleanup_test_data(&redis).await;
    }

    #[tokio::test]
    async fn test_redis_delete() {
        let redis = get_redis_client().await;
        cleanup_test_data(&redis).await;
        redis.create_perp_asset_index().await.unwrap();

        let test_data = vec![create_test_windowed("BTC", 50000.0, 48000.0, 5000000.0, 4000000.0, 0.0001)];
        redis.set_perp_asset_statistics_windowed(&test_data).await.expect("Failed to save");

        // Verify data exists
        let result = redis.get_perp_asset_statistic_windowed("hyperliquid", "BTC", "1h").await.unwrap();
        assert!(result.is_some());

        // Delete
        let deleted = redis.delete_perp_asset_statistic("hyperliquid", "BTC", "1h").await.unwrap();
        assert!(deleted);

        // Verify data is gone
        let result = redis.get_perp_asset_statistic_windowed("hyperliquid", "BTC", "1h").await.unwrap();
        assert!(result.is_none());
    }

    // ========================================================================
    // Trend Ranking Tests (Sorted Set)
    // ========================================================================

    async fn cleanup_trend_ranking(redis: &RedisClient) {
        let key = "perp_asset:rank:trend:hyperliquid:1h";
        let _: () = redis::cmd("DEL")
            .arg(key)
            .query_async(&mut redis.get_connection())
            .await
            .unwrap_or(());
    }

    #[tokio::test]
    async fn test_trend_ranking_basic() {
        let redis = get_redis_client().await;
        cleanup_trend_ranking(&redis).await;

        // Add some assets with different trend scores
        // score = volume + day_volume * 0.5
        redis.update_trend_ranking("hyperliquid", "1h", "BTC", 10_000_000.0, 8_000_000.0).await.unwrap();
        // BTC score: 10M + 8M*0.5 = 14M
        redis.update_trend_ranking("hyperliquid", "1h", "ETH", 5_000_000.0, 6_000_000.0).await.unwrap();
        // ETH score: 5M + 6M*0.5 = 8M
        redis.update_trend_ranking("hyperliquid", "1h", "SOL", 2_000_000.0, 10_000_000.0).await.unwrap();
        // SOL score: 2M + 10M*0.5 = 7M
        redis.update_trend_ranking("hyperliquid", "1h", "DOGE", 1_000_000.0, 20_000_000.0).await.unwrap();
        // DOGE score: 1M + 20M*0.5 = 11M

        // Get top trending
        let top = redis.get_top_trending_assets("hyperliquid", "1h", 10, 0).await.unwrap();

        println!("Trend ranking:");
        for (asset_id, score) in &top {
            println!("  {} - score: {:.0}", asset_id, score);
        }

        assert_eq!(top.len(), 4);
        // Expected order: BTC(14M) > DOGE(11M) > ETH(8M) > SOL(7M)
        assert_eq!(top[0].0, "BTC");
        assert_eq!(top[1].0, "DOGE"); // High day_volume boosted DOGE
        assert_eq!(top[2].0, "ETH");
        assert_eq!(top[3].0, "SOL");

        cleanup_trend_ranking(&redis).await;
    }

    #[tokio::test]
    async fn test_trend_ranking_batch_update() {
        let redis = get_redis_client().await;
        cleanup_trend_ranking(&redis).await;

        // Batch update
        let assets = vec![
            ("BTC".to_string(), 10_000_000.0, 5_000_000.0),
            ("ETH".to_string(), 5_000_000.0, 3_000_000.0),
            ("SOL".to_string(), 2_000_000.0, 1_000_000.0),
        ];
        redis.update_trend_rankings_batch("hyperliquid", "1h", &assets).await.unwrap();

        // Verify count
        let count = redis.get_trend_ranking_count("hyperliquid", "1h").await.unwrap();
        assert_eq!(count, 3);

        // Verify ranking
        let top = redis.get_top_trending_assets("hyperliquid", "1h", 10, 0).await.unwrap();
        assert_eq!(top[0].0, "BTC"); // 10M + 5M*0.5 = 12.5M

        cleanup_trend_ranking(&redis).await;
    }

    #[tokio::test]
    async fn test_trend_ranking_pagination() {
        let redis = get_redis_client().await;
        cleanup_trend_ranking(&redis).await;

        // Add 10 assets
        for i in 0..10 {
            let volume = (10 - i) as f64 * 1_000_000.0;
            redis.update_trend_ranking(
                "hyperliquid", "1h",
                &format!("ASSET_{}", i),
                volume,
                volume * 0.5
            ).await.unwrap();
        }

        // Get page 1 (first 3)
        let page1 = redis.get_top_trending_assets("hyperliquid", "1h", 3, 0).await.unwrap();
        assert_eq!(page1.len(), 3);
        assert_eq!(page1[0].0, "ASSET_0"); // Highest volume

        // Get page 2 (next 3)
        let page2 = redis.get_top_trending_assets("hyperliquid", "1h", 3, 3).await.unwrap();
        assert_eq!(page2.len(), 3);
        assert_eq!(page2[0].0, "ASSET_3");

        // Get asset rank
        let rank = redis.get_asset_trend_rank("hyperliquid", "1h", "ASSET_5").await.unwrap();
        assert_eq!(rank, Some(5)); // 0-indexed, so rank 5 is 6th position

        cleanup_trend_ranking(&redis).await;
    }

    #[tokio::test]
    async fn test_trend_ranking_remove() {
        let redis = get_redis_client().await;
        cleanup_trend_ranking(&redis).await;

        redis.update_trend_ranking("hyperliquid", "1h", "BTC", 10_000_000.0, 5_000_000.0).await.unwrap();
        redis.update_trend_ranking("hyperliquid", "1h", "ETH", 5_000_000.0, 3_000_000.0).await.unwrap();

        // Remove BTC
        let removed = redis.remove_from_trend_ranking("hyperliquid", "1h", "BTC").await.unwrap();
        assert!(removed);

        // Verify only ETH remains
        let count = redis.get_trend_ranking_count("hyperliquid", "1h").await.unwrap();
        assert_eq!(count, 1);

        let top = redis.get_top_trending_assets("hyperliquid", "1h", 10, 0).await.unwrap();
        assert_eq!(top[0].0, "ETH");

        cleanup_trend_ranking(&redis).await;
    }

    async fn bench_trend_vs_search_at_scale(count: usize) {
        use std::time::Instant;

        let redis = get_redis_client().await;
        cleanup_trend_ranking(&redis).await;
        let _ = redis.drop_perp_asset_index().await;
        redis.create_perp_asset_index().await.unwrap();

        let iterations = 100;

        println!("\n============================================================");
        println!("  TREND RANKING vs FT.SEARCH BENCHMARK ({} items)", count);
        println!("============================================================\n");

        // Generate and insert data
        println!("--- SETUP ---");
        let setup_start = Instant::now();

        let mut ranking_data = Vec::with_capacity(count);
        let mut windowed_data = Vec::with_capacity(count);

        for i in 0..count {
            let asset_id = format!("ASSET_{:06}", i);
            let seed = i as f64;
            let volume = 100000.0 + (seed * 0.1234567).sin().abs() * 100_000_000_000.0;
            let day_volume = volume * (0.5 + (seed * 0.7654321).cos().abs() * 0.5);

            ranking_data.push((asset_id.clone(), volume, day_volume));

            let base_price = 100.0 + (seed * 0.1234567).sin().abs() * 50000.0;
            let price_change_factor = 0.85 + ((seed * 0.7654321).cos().abs() * 0.30);
            let prev_price = base_price / price_change_factor;
            let prev_volume = volume * 0.9;
            let funding = 0.00001 + (seed * 0.3333333).sin().abs() * 0.001;

            windowed_data.push(create_test_windowed(&asset_id, base_price, prev_price, volume, prev_volume, funding));
        }

        // Insert into Sorted Set (batch)
        for chunk in ranking_data.chunks(5000) {
            redis.update_trend_rankings_batch("hyperliquid", "1h", chunk).await.unwrap();
        }

        // Insert into Hash + Index
        for chunk in windowed_data.chunks(5000) {
            redis.set_perp_asset_statistics_windowed(chunk).await.unwrap();
        }

        println!("Setup complete in {:.2}s", setup_start.elapsed().as_secs_f64());
        tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

        // Benchmark Sorted Set
        println!("\n--- SORTED SET (ZREVRANGE) ---");
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.get_top_trending_assets("hyperliquid", "1h", 100, 0).await;
        }
        let zset_time = start.elapsed().as_secs_f64() * 1000.0 / iterations as f64;
        println!("Top 100 (ZREVRANGE):      {:.3}ms avg", zset_time);

        // Benchmark FT.SEARCH
        println!("\n--- FT.SEARCH (SORTBY volume) ---");
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                sort_by: SortBy::Volume,
                sort_desc: true,
                limit: Some(100),
                ..Default::default()
            }).await;
        }
        let search_time = start.elapsed().as_secs_f64() * 1000.0 / iterations as f64;
        println!("Top 100 (FT.SEARCH):      {:.3}ms avg", search_time);

        // Deep pagination comparison
        let deep_offset = (count / 2) as u32;
        println!("\n--- DEEP PAGINATION (offset={}) ---", deep_offset);
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.get_top_trending_assets("hyperliquid", "1h", 100, deep_offset).await;
        }
        let zset_deep = start.elapsed().as_secs_f64() * 1000.0 / iterations as f64;
        println!("ZREVRANGE deep:           {:.3}ms avg", zset_deep);

        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                sort_by: SortBy::Volume,
                sort_desc: true,
                limit: Some(100),
                offset: Some(deep_offset),
                ..Default::default()
            }).await;
        }
        let search_deep = start.elapsed().as_secs_f64() * 1000.0 / iterations as f64;
        println!("FT.SEARCH deep:           {:.3}ms avg", search_deep);

        println!("\n--- SUMMARY ---");
        println!("Sorted Set is {:.1}x faster for Top 100", search_time / zset_time);
        println!("============================================================\n");

        // Cleanup using KEYS + DEL (faster for large datasets)
        println!("--- CLEANUP ---");
        let cleanup_start = Instant::now();
        cleanup_trend_ranking(&redis).await;

        let mut conn = redis.get_connection();
        for prefix in &["perp_asset:cur:*", "perp_asset:prev:*"] {
            let keys: Vec<String> = redis::cmd("KEYS")
                .arg(prefix)
                .query_async(&mut conn)
                .await
                .unwrap_or_default();

            if !keys.is_empty() {
                for chunk in keys.chunks(1000) {
                    let _: () = redis::cmd("DEL")
                        .arg(chunk)
                        .query_async(&mut conn)
                        .await
                        .unwrap_or(());
                }
            }
        }
        println!("Cleanup complete in {:.2}s", cleanup_start.elapsed().as_secs_f64());
    }

    #[tokio::test]
    #[ignore]
    async fn bench_trend_ranking_100k() {
        bench_trend_vs_search_at_scale(100_000).await;
    }

    #[tokio::test]
    #[ignore]
    async fn bench_trend_ranking_1m() {
        bench_trend_vs_search_at_scale(1_000_000).await;
    }

    // ========================================================================
    // Benchmarks
    // ========================================================================

    fn generate_asset_id(i: usize) -> String {
        format!("BENCH_ASSET_{:04}", i)
    }

    fn create_bench_windowed(
        asset_id: &str,
        i: usize,
    ) -> Windowed<PerpAssetKey, PerpAssetStatistic> {
        // Use pseudo-random but deterministic values for more realistic distribution
        // This ensures all records have unique values, not just 20 buckets
        let seed = i as f64;

        // Price: random walk around base, each asset has unique price
        let base_price = 100.0 + (seed * 0.1234567).sin().abs() * 50000.0;
        // Previous price: small random variation (-15% to +15%)
        let price_change_factor = 0.85 + ((seed * 0.7654321).cos().abs() * 0.30);
        let prev_price = base_price / price_change_factor;

        // Volume: unique values with realistic distribution (100K to 100B range)
        let volume = 100000.0 + (seed * 0.9876543).sin().abs() * 100_000_000_000.0;
        let prev_volume = volume * (0.7 + (seed * 0.1111111).cos().abs() * 0.6);

        // Funding: small values with variation
        let funding = 0.00001 + (seed * 0.3333333).sin().abs() * 0.001;

        create_test_windowed(asset_id, base_price, prev_price, volume, prev_volume, funding)
    }

    async fn cleanup_bench_data(redis: &RedisClient, count: usize) {
        for i in 0..count {
            let asset_id = generate_asset_id(i);
            let _ = redis.delete_perp_asset_statistic("hyperliquid", &asset_id, "1h").await;
        }
    }

    /// Benchmark: Write performance
    #[tokio::test]
    #[ignore] // Run with: cargo test bench_write --features datahub -- --ignored --nocapture
    async fn bench_write_performance() {
        use std::time::Instant;

        let redis = get_redis_client().await;
        redis.create_perp_asset_index().await.unwrap();

        let counts = [10, 100, 500, 1000];

        println!("\n========== WRITE BENCHMARK ==========");
        println!("{:>8} | {:>12} | {:>12} | {:>12}", "Count", "Total (ms)", "Per Item", "Items/sec");
        println!("{:-<8}-+-{:-<12}-+-{:-<12}-+-{:-<12}", "", "", "", "");

        for &count in &counts {
            // Generate test data
            let test_data: Vec<_> = (0..count)
                .map(|i| create_bench_windowed(&generate_asset_id(i), i))
                .collect();

            // Benchmark write
            let start = Instant::now();
            redis.set_perp_asset_statistics_windowed(&test_data).await.unwrap();
            let elapsed = start.elapsed();

            let total_ms = elapsed.as_secs_f64() * 1000.0;
            let per_item_us = (elapsed.as_micros() as f64) / count as f64;
            let items_per_sec = count as f64 / elapsed.as_secs_f64();

            println!(
                "{:>8} | {:>10.2}ms | {:>10.1}µs | {:>10.0}/s",
                count, total_ms, per_item_us, items_per_sec
            );

            // Cleanup
            cleanup_bench_data(&redis, count).await;
        }
    }

    /// Benchmark: Single read performance
    #[tokio::test]
    #[ignore]
    async fn bench_read_single_performance() {
        use std::time::Instant;

        let redis = get_redis_client().await;
        redis.create_perp_asset_index().await.unwrap();

        // Setup: write some data
        let count = 100;
        let test_data: Vec<_> = (0..count)
            .map(|i| create_bench_windowed(&generate_asset_id(i), i))
            .collect();
        redis.set_perp_asset_statistics_windowed(&test_data).await.unwrap();

        // Wait for indexing
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        let iterations = 1000;

        println!("\n========== SINGLE READ BENCHMARK ==========");
        println!("Reading {} random items, {} iterations each\n", count, iterations);

        // Benchmark: get_perp_asset_statistic (single, is_current=true)
        let start = Instant::now();
        for i in 0..iterations {
            let asset_id = generate_asset_id(i % count);
            let _ = redis.get_perp_asset_statistic("hyperliquid", &asset_id, "1h", true).await;
        }
        let elapsed = start.elapsed();
        let avg_us = (elapsed.as_micros() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("get_perp_asset_statistic (single):   {:>8.1}µs avg, {:>10.0} ops/sec", avg_us, ops_per_sec);

        // Benchmark: get_perp_asset_statistic_windowed (current + previous)
        let start = Instant::now();
        for i in 0..iterations {
            let asset_id = generate_asset_id(i % count);
            let _ = redis.get_perp_asset_statistic_windowed("hyperliquid", &asset_id, "1h").await;
        }
        let elapsed = start.elapsed();
        let avg_us = (elapsed.as_micros() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("get_perp_asset_statistic_windowed:   {:>8.1}µs avg, {:>10.0} ops/sec", avg_us, ops_per_sec);

        cleanup_bench_data(&redis, count).await;
    }

    /// Benchmark: Search performance
    #[tokio::test]
    #[ignore]
    async fn bench_search_performance() {
        use std::time::Instant;

        let redis = get_redis_client().await;
        redis.create_perp_asset_index().await.unwrap();

        // Setup: write data
        let count = 500;
        let test_data: Vec<_> = (0..count)
            .map(|i| create_bench_windowed(&generate_asset_id(i), i))
            .collect();
        redis.set_perp_asset_statistics_windowed(&test_data).await.unwrap();

        // Wait for indexing
        tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;

        let iterations = 100;

        println!("\n========== SEARCH BENCHMARK ({} items indexed) ==========", count);
        println!("{:<40} | {:>10} | {:>12}", "Query Type", "Avg (ms)", "Ops/sec");
        println!("{:-<40}-+-{:-<10}-+-{:-<12}", "", "", "");

        // Search: Top 100 by volume
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.get_top_perp_assets_by_volume("hyperliquid", "1h", 100).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("{:<40} | {:>8.2}ms | {:>10.0}/s", "Top 100 by Volume", avg_ms, ops_per_sec);

        // Search: Top 50 gainers
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.get_top_perp_assets_by_price_change("hyperliquid", "1h", 50, true).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("{:<40} | {:>8.2}ms | {:>10.0}/s", "Top 50 Gainers", avg_ms, ops_per_sec);

        // Search: Volume filter + sort
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                volume_min: Some(5000000.0),
                sort_by: SortBy::Volume,
                sort_desc: true,
                limit: Some(50),
                ..Default::default()
            }).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("{:<40} | {:>8.2}ms | {:>10.0}/s", "Volume >= 5M, Top 50", avg_ms, ops_per_sec);

        // Search: Multiple filters
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                volume_min: Some(1000000.0),
                volume_max: Some(50000000.0),
                funding_min: Some(0.00005),
                funding_max: Some(0.0005),
                sort_by: SortBy::PriceChangeDelta,
                sort_desc: true,
                limit: Some(100),
                ..Default::default()
            }).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("{:<40} | {:>8.2}ms | {:>10.0}/s", "Multi-filter + PriceChange sort", avg_ms, ops_per_sec);

        // Search: Full scan (no network/timeframe filter)
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                sort_by: SortBy::Volume,
                sort_desc: true,
                limit: Some(100),
                ..Default::default()
            }).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("{:<40} | {:>8.2}ms | {:>10.0}/s", "Full scan, Top 100 by Volume", avg_ms, ops_per_sec);

        cleanup_bench_data(&redis, count).await;
    }

    /// Benchmark: Pagination performance (waterfall/infinite scroll)
    #[tokio::test]
    #[ignore]
    async fn bench_pagination_performance() {
        use std::time::Instant;

        let redis = get_redis_client().await;
        redis.create_perp_asset_index().await.unwrap();

        // Setup: write more data for realistic pagination test
        let count = 1000;
        let test_data: Vec<_> = (0..count)
            .map(|i| create_bench_windowed(&generate_asset_id(i), i))
            .collect();
        redis.set_perp_asset_statistics_windowed(&test_data).await.unwrap();

        // Wait for indexing
        tokio::time::sleep(tokio::time::Duration::from_millis(300)).await;

        let iterations = 50;
        let page_size = 20u32;

        println!("\n========== PAGINATION BENCHMARK ({} items, page_size={}) ==========", count, page_size);
        println!("{:<50} | {:>10} | {:>12}", "Query Type", "Avg (ms)", "Ops/sec");
        println!("{:-<50}-+-{:-<10}-+-{:-<12}", "", "", "");

        // Simulate waterfall pagination with multi-filter + sort
        let base_filters = || QueryFilters {
            network: Some("hyperliquid".to_string()),
            timeframe: Some("1h".to_string()),
            volume_min: Some(1000000.0),
            sort_by: SortBy::Volume,
            sort_desc: true,
            limit: Some(page_size),
            ..Default::default()
        };

        // Page 1 (offset 0)
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                offset: Some(0),
                ..base_filters()
            }).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("{:<50} | {:>8.2}ms | {:>10.0}/s", "Page 1 (offset=0)", avg_ms, ops_per_sec);

        // Page 5 (offset 80)
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                offset: Some(80),
                ..base_filters()
            }).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("{:<50} | {:>8.2}ms | {:>10.0}/s", "Page 5 (offset=80)", avg_ms, ops_per_sec);

        // Page 10 (offset 180)
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                offset: Some(180),
                ..base_filters()
            }).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("{:<50} | {:>8.2}ms | {:>10.0}/s", "Page 10 (offset=180)", avg_ms, ops_per_sec);

        // Page 25 (offset 480)
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                offset: Some(480),
                ..base_filters()
            }).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("{:<50} | {:>8.2}ms | {:>10.0}/s", "Page 25 (offset=480)", avg_ms, ops_per_sec);

        // Page 50 (offset 980) - near the end
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                offset: Some(980),
                ..base_filters()
            }).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("{:<50} | {:>8.2}ms | {:>10.0}/s", "Page 50 (offset=980)", avg_ms, ops_per_sec);

        println!("\n--- With different sort fields ---\n");

        // Sort by PriceChangeDelta (more complex)
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                volume_min: Some(1000000.0),
                sort_by: SortBy::PriceChangeDelta,
                sort_desc: true,
                limit: Some(page_size),
                offset: Some(100),
                ..Default::default()
            }).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("{:<50} | {:>8.2}ms | {:>10.0}/s", "Sort by PriceChangeDelta, Page 6 (offset=100)", avg_ms, ops_per_sec);

        // Sort by FundingRate
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                funding_min: Some(0.00005),
                sort_by: SortBy::FundingRate,
                sort_desc: true,
                limit: Some(page_size),
                offset: Some(100),
                ..Default::default()
            }).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("{:<50} | {:>8.2}ms | {:>10.0}/s", "Sort by FundingRate, Page 6 (offset=100)", avg_ms, ops_per_sec);

        println!("\n--- Simulating real waterfall scroll (sequential pages) ---\n");

        // Simulate user scrolling through pages 1-10 sequentially
        let start = Instant::now();
        for page in 0..10 {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                offset: Some(page * page_size),
                ..base_filters()
            }).await;
        }
        let elapsed = start.elapsed();
        let total_ms = elapsed.as_secs_f64() * 1000.0;
        let avg_per_page = total_ms / 10.0;
        println!("Scroll through 10 pages sequentially: {:.2}ms total, {:.2}ms/page", total_ms, avg_per_page);

        cleanup_bench_data(&redis, count).await;
    }

    /// Benchmark: Scale test at different data sizes (10K, 100K, 1M)
    #[tokio::test]
    #[ignore]
    async fn bench_scale_10k() {
        bench_at_scale(10_000).await;
    }

    #[tokio::test]
    #[ignore]
    async fn bench_scale_100k() {
        bench_at_scale(100_000).await;
    }

    #[tokio::test]
    #[ignore]
    async fn bench_scale_1m() {
        bench_at_scale(1_000_000).await;
    }

    async fn bench_at_scale(count: usize) {
        use std::time::Instant;

        let redis = get_redis_client().await;

        // Drop and recreate index for clean state
        let _ = redis.drop_perp_asset_index().await;
        redis.create_perp_asset_index().await.unwrap();

        println!("\n============================================================");
        println!("  SCALE BENCHMARK: {} items", count);
        println!("============================================================\n");

        // ========== WRITE PHASE ==========
        println!("--- WRITE PHASE ---");
        let batch_size = 5000.min(count);
        let num_batches = (count + batch_size - 1) / batch_size;

        let write_start = Instant::now();
        for batch_idx in 0..num_batches {
            let start_idx = batch_idx * batch_size;
            let end_idx = (start_idx + batch_size).min(count);

            let batch_data: Vec<_> = (start_idx..end_idx)
                .map(|i| create_bench_windowed(&generate_asset_id(i), i))
                .collect();

            redis.set_perp_asset_statistics_windowed(&batch_data).await.unwrap();

            if (batch_idx + 1) % 10 == 0 || batch_idx == num_batches - 1 {
                let progress = ((batch_idx + 1) * 100) / num_batches;
                let elapsed = write_start.elapsed().as_secs_f64();
                let rate = end_idx as f64 / elapsed;
                println!("  Written {}/{} ({}%) - {:.0} items/sec",
                    end_idx, count, progress, rate);
            }
        }
        let write_elapsed = write_start.elapsed();
        let write_rate = count as f64 / write_elapsed.as_secs_f64();
        println!("\nWrite complete: {} items in {:.2}s ({:.0} items/sec)\n",
            count, write_elapsed.as_secs_f64(), write_rate);

        // Wait for indexing to complete
        println!("Waiting for index sync...");
        tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

        // ========== READ/SEARCH PHASE ==========
        let iterations = 50;
        let page_size = 20u32;

        println!("\n--- SEARCH PERFORMANCE (iterations={}) ---\n", iterations);
        println!("{:<45} | {:>10} | {:>12}", "Query Type", "Avg (ms)", "Ops/sec");
        println!("{:-<45}-+-{:-<10}-+-{:-<12}", "", "", "");

        // Test 1: Top 20 by Volume (first page)
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                sort_by: SortBy::Volume,
                sort_desc: true,
                limit: Some(page_size),
                offset: Some(0),
                ..Default::default()
            }).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("{:<45} | {:>8.2}ms | {:>10.0}/s", "Top 20 by Volume (Page 1)", avg_ms, ops_per_sec);

        // Test 2: Top 100 by Volume
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                sort_by: SortBy::Volume,
                sort_desc: true,
                limit: Some(100),
                offset: Some(0),
                ..Default::default()
            }).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("{:<45} | {:>8.2}ms | {:>10.0}/s", "Top 100 by Volume", avg_ms, ops_per_sec);

        // Test 3: Deep pagination (offset = count/2)
        let deep_offset = (count / 2) as u32;
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                sort_by: SortBy::Volume,
                sort_desc: true,
                limit: Some(page_size),
                offset: Some(deep_offset),
                ..Default::default()
            }).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("{:<45} | {:>8.2}ms | {:>10.0}/s",
            format!("Deep pagination (offset={})", deep_offset), avg_ms, ops_per_sec);

        // Test 4: Multi-filter + sort
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                volume_min: Some(5000000.0),
                volume_max: Some(100000000.0),
                funding_min: Some(0.00005),
                sort_by: SortBy::PriceChangeDelta,
                sort_desc: true,
                limit: Some(page_size),
                offset: Some(0),
                ..Default::default()
            }).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("{:<45} | {:>8.2}ms | {:>10.0}/s", "Multi-filter + PriceChange sort", avg_ms, ops_per_sec);

        // Test 5: Sort by PriceChangeDelta with deep pagination
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                sort_by: SortBy::PriceChangeDelta,
                sort_desc: true,
                limit: Some(page_size),
                offset: Some(deep_offset),
                ..Default::default()
            }).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("{:<45} | {:>8.2}ms | {:>10.0}/s",
            format!("PriceChange sort, deep (offset={})", deep_offset), avg_ms, ops_per_sec);

        // Test 6: Fair comparison - same filter (no range), different sort fields
        // 6a: Sort by Volume
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                sort_by: SortBy::Volume,
                sort_desc: true,
                limit: Some(100),
                offset: Some(0),
                ..Default::default()
            }).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        println!("{:<45} | {:>8.2}ms | {:>10.0}/s", "[Fair] Sort by Volume, no range", avg_ms, iterations as f64 / elapsed.as_secs_f64());

        // 6b: Sort by PriceChangeDelta
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                sort_by: SortBy::PriceChangeDelta,
                sort_desc: true,
                limit: Some(100),
                offset: Some(0),
                ..Default::default()
            }).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        println!("{:<45} | {:>8.2}ms | {:>10.0}/s", "[Fair] Sort by PriceChange, no range", avg_ms, iterations as f64 / elapsed.as_secs_f64());

        // 6c: Sort by OpenInterest
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                sort_by: SortBy::OpenInterest,
                sort_desc: true,
                limit: Some(100),
                offset: Some(0),
                ..Default::default()
            }).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        println!("{:<45} | {:>8.2}ms | {:>10.0}/s", "[Fair] Sort by OpenInterest, no range", avg_ms, iterations as f64 / elapsed.as_secs_f64());

        // Test 7: Full scan (no network/timeframe filter) - worst case
        let start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                sort_by: SortBy::Volume,
                sort_desc: true,
                limit: Some(100),
                offset: Some(0),
                ..Default::default()
            }).await;
        }
        let elapsed = start.elapsed();
        let avg_ms = (elapsed.as_millis() as f64) / iterations as f64;
        let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
        println!("{:<45} | {:>8.2}ms | {:>10.0}/s", "Full scan (no filter), Top 100", avg_ms, ops_per_sec);

        // ========== SINGLE READ PHASE ==========
        println!("\n--- SINGLE READ PERFORMANCE ---\n");

        let read_iterations = 200;

        // Random reads
        let start = Instant::now();
        for i in 0..read_iterations {
            let asset_id = generate_asset_id(i % count);
            let _ = redis.get_perp_asset_statistic("hyperliquid", &asset_id, "1h", true).await;
        }
        let elapsed = start.elapsed();
        let avg_us = (elapsed.as_micros() as f64) / read_iterations as f64;
        let ops_per_sec = read_iterations as f64 / elapsed.as_secs_f64();
        println!("Single read (HGETALL):     {:>8.1}µs avg, {:>10.0} ops/sec", avg_us, ops_per_sec);

        // Windowed reads
        let start = Instant::now();
        for i in 0..read_iterations {
            let asset_id = generate_asset_id(i % count);
            let _ = redis.get_perp_asset_statistic_windowed("hyperliquid", &asset_id, "1h").await;
        }
        let elapsed = start.elapsed();
        let avg_us = (elapsed.as_micros() as f64) / read_iterations as f64;
        let ops_per_sec = read_iterations as f64 / elapsed.as_secs_f64();
        println!("Windowed read (2x HGETALL): {:>8.1}µs avg, {:>10.0} ops/sec", avg_us, ops_per_sec);

        // ========== CLEANUP ==========
        println!("\n--- CLEANUP ---");
        let cleanup_start = Instant::now();

        // Use SCAN + DEL pattern for faster cleanup
        let mut conn = redis.get_connection();

        // Delete both current and previous keys
        let mut total_deleted = 0;
        for prefix in &["perp_asset:cur:*", "perp_asset:prev:*"] {
            let keys: Vec<String> = redis::cmd("KEYS")
                .arg(prefix)
                .query_async(&mut conn)
                .await
                .unwrap_or_default();

            if !keys.is_empty() {
                // Delete in batches
                for chunk in keys.chunks(1000) {
                    let _: () = redis::cmd("DEL")
                        .arg(chunk)
                        .query_async(&mut conn)
                        .await
                        .unwrap_or(());
                }
                total_deleted += keys.len();
            }
        }

        println!("Cleanup complete: {} keys deleted in {:.2}s",
            total_deleted, cleanup_start.elapsed().as_secs_f64());

        println!("\n============================================================\n");
    }

    // ========================================================================
    // PostgreSQL vs Redis Benchmark
    // ========================================================================

    /// Row struct for PostgreSQL wide table - mirrors PerpAssetStatistic
    #[derive(Debug, sqlx::FromRow)]
    #[allow(dead_code)]
    struct PgWideRow {
        network: String,
        asset_id: String,
        timeframe: String,
        updated_at: i64,
        // State fields
        px: f64,
        open_interest: f64,
        funding_rate: f64,
        liquidity: f64,
        day_volume: f64,
        // Trade fields
        latest_px: f64,
        volume: f64,
        buy_volume: f64,
        sell_volume: f64,
        txns: i64,
        // Position fields
        long_ntl: f64,
        short_ntl: f64,
        // Pre-computed deltas
        price_change_delta: f64,
        volume_change_delta: f64,
        oi_change_delta: f64,
    }

    /// PostgreSQL wide table benchmark - compare with Redis Search
    ///
    /// Run with:
    /// DATABASE_URL=postgresql://postgres:postgres@localhost:5432/superstack_perf_wide \
    /// REDIS_URL=redis://127.0.0.1:6379/0 \
    /// cargo test --features datahub bench_pg_vs_redis --release -- --ignored --nocapture
    #[tokio::test]
    #[ignore]
    async fn bench_pg_vs_redis_100k() {
        bench_pg_vs_redis_at_scale(100_000).await;
    }

    #[tokio::test]
    #[ignore]
    async fn bench_pg_vs_redis_10k() {
        bench_pg_vs_redis_at_scale(10_000).await;
    }

    #[tokio::test]
    #[ignore]
    async fn bench_pg_vs_redis_1m() {
        bench_pg_vs_redis_at_scale(1_000_000).await;
    }

    async fn bench_pg_vs_redis_at_scale(count: usize) {
        use std::time::Instant;

        let db_url = std::env::var("BENCH_DATABASE_URL")
            .or_else(|_| std::env::var("DATABASE_URL"))
            .expect("BENCH_DATABASE_URL or DATABASE_URL must be set for PG benchmark");
        let redis_url = std::env::var("REDIS_URL")
            .unwrap_or_else(|_| "redis://127.0.0.1:6379/0".to_string());

        println!("\n============================================================");
        println!("  PostgreSQL vs Redis Search BENCHMARK ({} items)", count);
        println!("============================================================\n");

        // Connect to PostgreSQL
        println!("--- SETUP ---");
        let pg_pool = sqlx::PgPool::connect(&db_url)
            .await
            .expect("Failed to connect to PostgreSQL");

        // Connect to Redis
        let redis = RedisClient::new(&redis_url)
            .await
            .expect("Failed to connect to Redis");

        // Setup PostgreSQL wide table
        println!("Creating PostgreSQL wide table...");
        setup_pg_wide_table(&pg_pool).await;

        // Setup Redis index
        let _ = redis.drop_perp_asset_index().await;
        redis.create_perp_asset_index().await.unwrap();

        // Generate test data
        println!("Generating {} test records...", count);
        let test_data: Vec<_> = (0..count)
            .map(|i| {
                let asset_id = format!("ASSET_{:06}", i);
                let seed = i as f64;

                let base_price = 100.0 + (seed * 0.1234567).sin().abs() * 50000.0;
                let price_change_factor = 0.85 + ((seed * 0.7654321).cos().abs() * 0.30);
                let prev_price = base_price / price_change_factor;
                let volume = 100000.0 + (seed * 0.9876543).sin().abs() * 100_000_000_000.0;
                let day_volume = volume * (0.5 + (seed * 0.7654321).cos().abs() * 0.5);
                let prev_volume = volume * 0.9;
                let funding = 0.00001 + (seed * 0.3333333).sin().abs() * 0.001;
                let open_interest = volume * 0.2;

                let price_change_delta = (base_price - prev_price) / prev_price;
                let volume_change_delta = (volume - prev_volume) / prev_volume;

                (asset_id, base_price, volume, day_volume, funding, open_interest, price_change_delta, volume_change_delta)
            })
            .collect();

        // ========== WRITE PHASE ==========
        println!("\n--- WRITE PHASE ---");

        // Write to PostgreSQL
        let pg_write_start = Instant::now();
        write_pg_wide_table(&pg_pool, &test_data).await;
        let pg_write_time = pg_write_start.elapsed();
        println!("PostgreSQL write: {:.2}s ({:.0} items/sec)",
            pg_write_time.as_secs_f64(),
            count as f64 / pg_write_time.as_secs_f64());

        // Write to Redis
        let redis_write_start = Instant::now();
        write_redis_data(&redis, &test_data).await;
        let redis_write_time = redis_write_start.elapsed();
        println!("Redis write:      {:.2}s ({:.0} items/sec)",
            redis_write_time.as_secs_f64(),
            count as f64 / redis_write_time.as_secs_f64());

        // Wait for indexing
        tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

        // ========== READ BENCHMARKS ==========
        let iterations = 50;
        println!("\n--- QUERY BENCHMARKS (iterations={}) ---\n", iterations);
        println!("{:<45} | {:>12} | {:>12} | {:>10}", "Query Type", "PostgreSQL", "Redis Search", "Winner");
        println!("{:-<45}-+-{:-<12}-+-{:-<12}-+-{:-<10}", "", "", "", "");

        // Full SELECT query for fair comparison (all columns that Redis returns)
        const PG_FULL_SELECT: &str = "SELECT network, asset_id, timeframe, updated_at,
            px, open_interest, funding_rate, liquidity, day_volume,
            latest_px, volume, buy_volume, sell_volume, txns,
            long_ntl, short_ntl,
            price_change_delta, volume_change_delta, oi_change_delta
            FROM perp_asset_wide";

        // Test 1: Top 100 by Volume (no filter)
        let pg_start = Instant::now();
        for _ in 0..iterations {
            let _: Vec<PgWideRow> = sqlx::query_as(&format!(
                "{} WHERE network = 'hyperliquid' AND timeframe = '1h' AND is_current = true
                 ORDER BY volume DESC LIMIT 100", PG_FULL_SELECT
            )).fetch_all(&pg_pool).await.unwrap();
        }
        let pg_time = pg_start.elapsed().as_secs_f64() * 1000.0 / iterations as f64;

        let redis_start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                sort_by: SortBy::Volume,
                sort_desc: true,
                limit: Some(100),
                ..Default::default()
            }).await;
        }
        let redis_time = redis_start.elapsed().as_secs_f64() * 1000.0 / iterations as f64;
        print_bench_row("Top 100 by Volume", pg_time, redis_time);

        // Test 2: Top 100 by Price Change
        let pg_start = Instant::now();
        for _ in 0..iterations {
            let _: Vec<PgWideRow> = sqlx::query_as(&format!(
                "{} WHERE network = 'hyperliquid' AND timeframe = '1h' AND is_current = true
                 ORDER BY price_change_delta DESC LIMIT 100", PG_FULL_SELECT
            )).fetch_all(&pg_pool).await.unwrap();
        }
        let pg_time = pg_start.elapsed().as_secs_f64() * 1000.0 / iterations as f64;

        let redis_start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                sort_by: SortBy::PriceChangeDelta,
                sort_desc: true,
                limit: Some(100),
                ..Default::default()
            }).await;
        }
        let redis_time = redis_start.elapsed().as_secs_f64() * 1000.0 / iterations as f64;
        print_bench_row("Top 100 by PriceChange", pg_time, redis_time);

        // Test 3: Filtered query (volume >= 5M)
        let pg_start = Instant::now();
        for _ in 0..iterations {
            let _: Vec<PgWideRow> = sqlx::query_as(&format!(
                "{} WHERE network = 'hyperliquid' AND timeframe = '1h' AND is_current = true
                   AND volume >= 5000000
                 ORDER BY volume DESC LIMIT 100", PG_FULL_SELECT
            )).fetch_all(&pg_pool).await.unwrap();
        }
        let pg_time = pg_start.elapsed().as_secs_f64() * 1000.0 / iterations as f64;

        let redis_start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                volume_min: Some(5000000.0),
                sort_by: SortBy::Volume,
                sort_desc: true,
                limit: Some(100),
                ..Default::default()
            }).await;
        }
        let redis_time = redis_start.elapsed().as_secs_f64() * 1000.0 / iterations as f64;
        print_bench_row("Filter volume>=5M + Sort", pg_time, redis_time);

        // Test 4: Multi-filter query
        let pg_start = Instant::now();
        for _ in 0..iterations {
            let _: Vec<PgWideRow> = sqlx::query_as(&format!(
                "{} WHERE network = 'hyperliquid' AND timeframe = '1h' AND is_current = true
                   AND volume >= 1000000 AND volume <= 50000000000
                   AND funding_rate >= 0.00005
                 ORDER BY price_change_delta DESC LIMIT 100", PG_FULL_SELECT
            )).fetch_all(&pg_pool).await.unwrap();
        }
        let pg_time = pg_start.elapsed().as_secs_f64() * 1000.0 / iterations as f64;

        let redis_start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                volume_min: Some(1000000.0),
                volume_max: Some(50000000000.0),
                funding_min: Some(0.00005),
                sort_by: SortBy::PriceChangeDelta,
                sort_desc: true,
                limit: Some(100),
                ..Default::default()
            }).await;
        }
        let redis_time = redis_start.elapsed().as_secs_f64() * 1000.0 / iterations as f64;
        print_bench_row("Multi-filter + Sort", pg_time, redis_time);

        // Test 5: Deep pagination
        let deep_offset = (count / 2) as i64;
        let pg_start = Instant::now();
        for _ in 0..iterations {
            let _: Vec<PgWideRow> = sqlx::query_as(&format!(
                "{} WHERE network = 'hyperliquid' AND timeframe = '1h' AND is_current = true
                 ORDER BY volume DESC LIMIT 100 OFFSET $1", PG_FULL_SELECT
            )).bind(deep_offset).fetch_all(&pg_pool).await.unwrap();
        }
        let pg_time = pg_start.elapsed().as_secs_f64() * 1000.0 / iterations as f64;

        let redis_start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.search_perp_asset_statistics(QueryFilters {
                network: Some("hyperliquid".to_string()),
                timeframe: Some("1h".to_string()),
                sort_by: SortBy::Volume,
                sort_desc: true,
                limit: Some(100),
                offset: Some(deep_offset as u32),
                ..Default::default()
            }).await;
        }
        let redis_time = redis_start.elapsed().as_secs_f64() * 1000.0 / iterations as f64;
        print_bench_row(&format!("Deep pagination (offset={})", deep_offset), pg_time, redis_time);

        // Test 6: Single row lookup
        println!("\n--- SINGLE ROW LOOKUP ---");
        let target_asset = "ASSET_000050";

        let pg_start = Instant::now();
        for _ in 0..iterations {
            let _: Option<(String,)> = sqlx::query_as(
                "SELECT asset_id FROM perp_asset_wide
                 WHERE network = 'hyperliquid' AND asset_id = $1 AND timeframe = '1h' AND is_current = true"
            ).bind(target_asset).fetch_optional(&pg_pool).await.unwrap();
        }
        let pg_single = pg_start.elapsed().as_secs_f64() * 1000.0 / iterations as f64;

        let redis_start = Instant::now();
        for _ in 0..iterations {
            let _ = redis.get_perp_asset_statistic("hyperliquid", target_asset, "1h", true).await;
        }
        let redis_single = redis_start.elapsed().as_secs_f64() * 1000.0 / iterations as f64;

        println!("PostgreSQL single lookup: {:.3}ms", pg_single);
        println!("Redis single lookup:      {:.3}ms", redis_single);
        println!("Ratio (PG/Redis):         {:.2}x", pg_single / redis_single);

        // ========== CLEANUP ==========
        println!("\n--- CLEANUP ---");

        // Cleanup PostgreSQL
        sqlx::query("TRUNCATE TABLE perp_asset_wide")
            .execute(&pg_pool)
            .await
            .ok();

        // Cleanup Redis
        cleanup_trend_ranking(&redis).await;
        let mut conn = redis.get_connection();
        for prefix in &["perp_asset:cur:*", "perp_asset:prev:*"] {
            let keys: Vec<String> = redis::cmd("KEYS")
                .arg(prefix)
                .query_async(&mut conn)
                .await
                .unwrap_or_default();
            if !keys.is_empty() {
                for chunk in keys.chunks(1000) {
                    let _: () = redis::cmd("DEL").arg(chunk).query_async(&mut conn).await.unwrap_or(());
                }
            }
        }

        println!("Cleanup complete.");
        println!("\n============================================================\n");
    }

    async fn setup_pg_wide_table(pool: &sqlx::PgPool) {
        // Drop and recreate table
        sqlx::query("DROP TABLE IF EXISTS perp_asset_wide CASCADE")
            .execute(pool)
            .await
            .ok();

        sqlx::query(r#"
            CREATE TABLE perp_asset_wide (
                network VARCHAR(32) NOT NULL,
                asset_id VARCHAR(64) NOT NULL,
                timeframe VARCHAR(8) NOT NULL,
                is_current BOOLEAN NOT NULL,
                updated_at BIGINT NOT NULL DEFAULT 0,
                -- State fields
                px DOUBLE PRECISION NOT NULL DEFAULT 0,
                open_interest DOUBLE PRECISION NOT NULL DEFAULT 0,
                funding_rate DOUBLE PRECISION NOT NULL DEFAULT 0,
                liquidity DOUBLE PRECISION NOT NULL DEFAULT 0,
                day_volume DOUBLE PRECISION NOT NULL DEFAULT 0,
                -- Trade fields
                latest_px DOUBLE PRECISION NOT NULL DEFAULT 0,
                volume DOUBLE PRECISION NOT NULL DEFAULT 0,
                buy_volume DOUBLE PRECISION NOT NULL DEFAULT 0,
                sell_volume DOUBLE PRECISION NOT NULL DEFAULT 0,
                txns BIGINT NOT NULL DEFAULT 0,
                -- Position fields
                long_ntl DOUBLE PRECISION NOT NULL DEFAULT 0,
                short_ntl DOUBLE PRECISION NOT NULL DEFAULT 0,
                -- Pre-computed deltas
                price_change_delta DOUBLE PRECISION NOT NULL DEFAULT 0,
                volume_change_delta DOUBLE PRECISION NOT NULL DEFAULT 0,
                oi_change_delta DOUBLE PRECISION NOT NULL DEFAULT 0,

                PRIMARY KEY (network, asset_id, timeframe, is_current)
            )
        "#).execute(pool).await.expect("Failed to create table");

        // Create indexes for common query patterns
        sqlx::query(r#"
            CREATE INDEX idx_wide_volume ON perp_asset_wide
            (network, timeframe, is_current, volume DESC)
        "#).execute(pool).await.expect("Failed to create volume index");

        sqlx::query(r#"
            CREATE INDEX idx_wide_price_change ON perp_asset_wide
            (network, timeframe, is_current, price_change_delta DESC)
        "#).execute(pool).await.expect("Failed to create price_change index");

        sqlx::query(r#"
            CREATE INDEX idx_wide_funding ON perp_asset_wide
            (network, timeframe, is_current, funding_rate)
        "#).execute(pool).await.expect("Failed to create funding index");

        // Composite index for trend-like queries
        sqlx::query(r#"
            CREATE INDEX idx_wide_trend ON perp_asset_wide
            (network, timeframe, is_current, volume DESC, day_volume DESC)
        "#).execute(pool).await.expect("Failed to create trend index");

        println!("PostgreSQL wide table created with indexes");
    }

    async fn write_pg_wide_table(
        pool: &sqlx::PgPool,
        data: &[(String, f64, f64, f64, f64, f64, f64, f64)], // (asset_id, price, volume, day_volume, funding, oi, price_delta, volume_delta)
    ) {
        // Batch insert using COPY or multi-value INSERT
        for chunk in data.chunks(1000) {
            let mut query = String::from(
                "INSERT INTO perp_asset_wide (network, asset_id, timeframe, is_current, updated_at, px, latest_px, volume, day_volume, funding_rate, open_interest, price_change_delta, volume_change_delta) VALUES "
            );

            let values: Vec<String> = chunk.iter().enumerate().map(|(i, (asset_id, price, volume, day_volume, funding, oi, price_delta, volume_delta))| {
                format!(
                    "('hyperliquid', '{}', '1h', true, {}, {}, {}, {}, {}, {}, {}, {}, {})",
                    asset_id, 1705000000000_i64 + i as i64, price, price, volume, day_volume, funding, oi, price_delta, volume_delta
                )
            }).collect();

            query.push_str(&values.join(", "));
            query.push_str(" ON CONFLICT (network, asset_id, timeframe, is_current) DO UPDATE SET volume = EXCLUDED.volume");

            sqlx::query(&query)
                .execute(pool)
                .await
                .expect("Failed to insert batch");
        }
    }

    async fn write_redis_data(
        redis: &RedisClient,
        data: &[(String, f64, f64, f64, f64, f64, f64, f64)],
    ) {
        for chunk in data.chunks(5000) {
            let windowed: Vec<_> = chunk.iter().map(|(asset_id, price, volume, day_volume, funding, oi, price_delta, volume_delta)| {
                Windowed {
                    key: PerpAssetKey {
                        network: "hyperliquid".to_string(),
                        asset_id: asset_id.clone(),
                        timeframe: "1h".to_string(),
                    },
                    current: PerpAssetStatistic {
                        network: "hyperliquid".to_string(),
                        asset_id: asset_id.clone(),
                        timeframe: "1h".to_string(),
                        updated_at: 1705000000000,
                        state: PerpAssetStateStatistic {
                            px: *price,
                            open_interest: *oi,
                            funding_rate: *funding,
                            day_volume: *day_volume,
                            liquidity: volume * 0.1,
                            ..Default::default()
                        },
                        trade: PerpAssetTradeStatistic {
                            latest_px: *price,
                            volume: *volume,
                            buy_volume: volume * 0.6,
                            sell_volume: volume * 0.4,
                            ..Default::default()
                        },
                        position: PerpAssetPositionStatistic::default(),
                        price_change_delta: *price_delta,
                        volume_change_delta: *volume_delta,
                        oi_change_delta: 0.0,
                    },
                    previous: PerpAssetStatistic {
                        network: "hyperliquid".to_string(),
                        asset_id: asset_id.clone(),
                        timeframe: "1h".to_string(),
                        updated_at: 1704996400000,
                        state: PerpAssetStateStatistic::default(),
                        trade: PerpAssetTradeStatistic::default(),
                        position: PerpAssetPositionStatistic::default(),
                        price_change_delta: 0.0,
                        volume_change_delta: 0.0,
                        oi_change_delta: 0.0,
                    },
                }
            }).collect();

            redis.set_perp_asset_statistics_windowed(&windowed).await.unwrap();
        }
    }

    fn print_bench_row(name: &str, pg_time: f64, redis_time: f64) {
        let ratio = if redis_time > 0.01 { pg_time / redis_time } else { f64::INFINITY };
        let winner = if pg_time < redis_time {
            format!("PG {:.1}x", redis_time / pg_time)
        } else {
            format!("Redis {:.1}x", ratio)
        };
        println!("{:<45} | {:>9.2}ms | {:>9.2}ms | {:>10}",
            name, pg_time, redis_time, winner);
    }
}
