pub mod position;
pub mod state;
pub mod trade;

use crate::schema::{
    perps::perp_asset::RawPerpAsset,
    stats::{
        Windowed,
        perp::PerpStatistic,
        perp_asset::{
            position::PerpAssetPositionStatistic, state::PerpAssetStateStatistic,
            trade::PerpAssetTradeStatistic,
        },
    },
};
use serde::{Deserialize, Serialize};

/// Unique identifier for a perp asset
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct PerpAssetId {
    pub network: String,
    pub asset_id: String,
}

#[cfg(feature = "datahub")]
impl crate::schema::stats::DedupeKey for PerpAssetId {
    type Key<'a> = (&'a str, &'a str, &'a str);
    fn dedup_key(&self, tf: &crate::types::timeframe::Timeframe) -> Self::Key<'_> {
        (self.network.as_str(), self.asset_id.as_str(), tf.as_str())
    }
}

pub type PerpAssetStatWithPrev = Windowed<PerpAssetId, PerpAssetStatistic>;

/// Perp asset statistic from wide table (single row)
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(sqlx::FromRow))]
pub struct PerpAssetStatistic {
    pub info: RawPerpAsset,
    pub state: PerpAssetStateStatistic,
    pub trade: PerpAssetTradeStatistic,
    pub position: PerpAssetPositionStatistic,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "datahub", sqlx(skip))]
    pub top_perps: Option<Vec<PerpStatistic>>,
}

#[cfg(feature = "datahub")]
pub mod pg_impl {
    use super::*;
    use crate::{
        datahub::{error::Result, postgres::PgHandle},
        schema::stats::Windowed,
        types::timeframe::Timeframe,
    };
    use bigdecimal::BigDecimal;
    use sqlx::PgExecutor;

    /// Sort options for perp asset statistics queries
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub enum SortBy {
        /// Sort by volume (descending), then by day_volume (descending)
        #[default]
        Volume,
        /// Sort by open interest
        OpenInterest,
        /// Sort by funding rate
        FundingRate,
        /// Sort by price change (top gainers/losers)
        PriceChange,
    }

    /// Query filters for perp asset statistics
    #[derive(Debug, Clone, Default)]
    pub struct QueryFilters {
        /// Filter by asset class (exact match)
        pub asset_class: Option<String>,
        /// Minimum volume filter
        pub volume_min: Option<f64>,
        /// Maximum volume filter
        pub volume_max: Option<f64>,
        /// Minimum funding rate filter
        pub funding_min: Option<f64>,
        /// Maximum funding rate filter
        pub funding_max: Option<f64>,
        /// Minimum open interest filter
        pub open_interest_min: Option<f64>,
        /// Maximum open interest filter
        pub open_interest_max: Option<f64>,
        /// Sort field
        pub sort_by: SortBy,
        /// Sort descending (default: true)
        pub sort_desc: bool,
        /// Limit results
        pub limit: Option<i64>,
        /// Offset for pagination
        pub offset: Option<i64>,
        /// Include top N perps by volume for each asset (None = don't include)
        pub include_perps: Option<usize>,
    }

    impl QueryFilters {
        pub fn new() -> Self {
            Self { sort_desc: true, ..Default::default() }
        }
    }

    /// Internal row struct for wide table query result (current + previous in one row)
    /// Metadata comes from JOIN with perp_asset table
    #[derive(Debug, Clone, sqlx::FromRow)]
    struct WideStatRow {
        // Primary identifiers
        network: String,
        asset_id: String,
        updated_at: i64,

        // Metadata (from perp_asset table via JOIN)
        name: String,
        symbol: String,
        decimals: i16,
        circulating_supply: BigDecimal,
        total_supply: BigDecimal,
        created_at: Option<i64>,
        creator: Option<String>,
        image_url: Option<String>,
        asset_class: String,
        additional_info: serde_json::Value,

        // Current state
        px: f64,
        market_cap: Option<f64>,
        fdv: Option<f64>,
        open_interest: f64,
        liquidity: f64,
        funding_rate: f64,
        day_volume: f64,

        // Current trade
        best_perp_id: String,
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

        // Current position
        long_ntl: f64,
        long_size: f64,
        long_traders: i64,
        long_entry_avg: f64,
        long_pnl: f64,
        long_liq_px_dist: f64,
        short_ntl: f64,
        short_size: f64,
        short_traders: i64,
        short_entry_avg: f64,
        short_pnl: f64,
        short_liq_px_dist: f64,

        // Previous state
        prev_px: f64,
        prev_market_cap: Option<f64>,
        prev_fdv: Option<f64>,
        prev_open_interest: f64,
        prev_liquidity: f64,
        prev_funding_rate: f64,
        prev_day_volume: f64,

        // Previous trade
        prev_best_perp_id: String,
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

        // Previous position
        prev_long_ntl: f64,
        prev_long_size: f64,
        prev_long_traders: i64,
        prev_long_entry_avg: f64,
        prev_long_pnl: f64,
        prev_long_liq_px_dist: f64,
        prev_short_ntl: f64,
        prev_short_size: f64,
        prev_short_traders: i64,
        prev_short_entry_avg: f64,
        prev_short_pnl: f64,
        prev_short_liq_px_dist: f64,

        // Top perps (optional, aggregated as JSON from LATERAL subquery)
        #[sqlx(default)]
        top_perps_json: Option<serde_json::Value>,
    }

    impl WideStatRow {
        fn into_windowed(self, tf: Timeframe) -> Windowed<PerpAssetId, PerpAssetStatistic> {
            // Parse top_perps from JSON if present (Vec<PerpStatistic>)
            let top_perps = self
                .top_perps_json
                .and_then(|json| serde_json::from_value::<Vec<PerpStatistic>>(json).ok())
                .filter(|v| !v.is_empty());

            Windowed {
                key: PerpAssetId { network: self.network.clone(), asset_id: self.asset_id.clone() },
                tf,
                updated_at: self.updated_at,
                current: PerpAssetStatistic {
                    info: RawPerpAsset {
                        network: self.network.clone(),
                        asset_id: self.asset_id.clone(),
                        name: self.name,
                        symbol: self.symbol,
                        decimals: self.decimals as u8,
                        circulating_supply: self.circulating_supply,
                        total_supply: self.total_supply,
                        created_at: self.created_at,
                        updated_at: Some(self.updated_at),
                        creator: self.creator,
                        image_url: self.image_url,
                        asset_class: self.asset_class,
                        additional_info: self.additional_info,
                    },
                    state: PerpAssetStateStatistic {
                        px: self.px,
                        market_cap: self.market_cap,
                        fdv: self.fdv,
                        open_interest: self.open_interest,
                        liquidity: self.liquidity,
                        funding_rate: self.funding_rate,
                        day_volume: self.day_volume,
                    },
                    trade: PerpAssetTradeStatistic {
                        best_perp_id: self.best_perp_id,
                        latest_px: self.latest_px,
                        volume: self.volume,
                        buy_volume: self.buy_volume,
                        sell_volume: self.sell_volume,
                        txns: self.txns as u64,
                        buy_txns: self.buy_txns as u64,
                        sell_txns: self.sell_txns as u64,
                        makers: self.makers as u64,
                        buyers: self.buyers as u64,
                        sellers: self.sellers as u64,
                    },
                    position: PerpAssetPositionStatistic {
                        long_ntl: self.long_ntl,
                        long_size: self.long_size,
                        long_traders: self.long_traders as u64,
                        long_entry_avg: self.long_entry_avg,
                        long_pnl: self.long_pnl,
                        long_liq_px_dist: self.long_liq_px_dist,
                        short_ntl: self.short_ntl,
                        short_size: self.short_size,
                        short_traders: self.short_traders as u64,
                        short_entry_avg: self.short_entry_avg,
                        short_pnl: self.short_pnl,
                        short_liq_px_dist: self.short_liq_px_dist,
                    },
                    top_perps,
                },
                previous: PerpAssetStatistic {
                    info: RawPerpAsset::default(),
                    state: PerpAssetStateStatistic {
                        px: self.prev_px,
                        market_cap: self.prev_market_cap,
                        fdv: self.prev_fdv,
                        open_interest: self.prev_open_interest,
                        liquidity: self.prev_liquidity,
                        funding_rate: self.prev_funding_rate,
                        day_volume: self.prev_day_volume,
                    },
                    trade: PerpAssetTradeStatistic {
                        best_perp_id: self.prev_best_perp_id,
                        latest_px: self.prev_latest_px,
                        volume: self.prev_volume,
                        buy_volume: self.prev_buy_volume,
                        sell_volume: self.prev_sell_volume,
                        txns: self.prev_txns as u64,
                        buy_txns: self.prev_buy_txns as u64,
                        sell_txns: self.prev_sell_txns as u64,
                        makers: self.prev_makers as u64,
                        buyers: self.prev_buyers as u64,
                        sellers: self.prev_sellers as u64,
                    },
                    position: PerpAssetPositionStatistic {
                        long_ntl: self.prev_long_ntl,
                        long_size: self.prev_long_size,
                        long_traders: self.prev_long_traders as u64,
                        long_entry_avg: self.prev_long_entry_avg,
                        long_pnl: self.prev_long_pnl,
                        long_liq_px_dist: self.prev_long_liq_px_dist,
                        short_ntl: self.prev_short_ntl,
                        short_size: self.prev_short_size,
                        short_traders: self.prev_short_traders as u64,
                        short_entry_avg: self.prev_short_entry_avg,
                        short_pnl: self.prev_short_pnl,
                        short_liq_px_dist: self.prev_short_liq_px_dist,
                    },
                    top_perps: None,
                },
            }
        }
    }

    /// SELECT columns for outer query when inner query already includes metadata
    /// c = inner subquery with metadata, p = previous stat
    const WIDE_SELECT_INNER: &str = r#"
        c.network, c.asset_id, c.updated_at,
        c.name, c.symbol, c.decimals, c.circulating_supply, c.total_supply,
        c.meta_created_at AS created_at, c.creator, c.image_url, c.asset_class, c.additional_info,
        c.px, c.market_cap, c.fdv, c.open_interest, c.liquidity, c.funding_rate, c.day_volume,
        c.best_perp_id, c.latest_px, c.volume, c.buy_volume, c.sell_volume,
        c.txns, c.buy_txns, c.sell_txns, c.makers, c.buyers, c.sellers,
        c.price_change,
        c.long_ntl, c.long_size, c.long_traders, c.long_entry_avg, c.long_pnl, c.long_liq_px_dist,
        c.short_ntl, c.short_size, c.short_traders, c.short_entry_avg, c.short_pnl, c.short_liq_px_dist,
        COALESCE(p.px, 0) AS prev_px, p.market_cap AS prev_market_cap, p.fdv AS prev_fdv,
        COALESCE(p.open_interest, 0) AS prev_open_interest, COALESCE(p.liquidity, 0) AS prev_liquidity,
        COALESCE(p.funding_rate, 0) AS prev_funding_rate, COALESCE(p.day_volume, 0) AS prev_day_volume,
        COALESCE(p.best_perp_id, '') AS prev_best_perp_id, COALESCE(p.latest_px, 0) AS prev_latest_px,
        COALESCE(p.volume, 0) AS prev_volume, COALESCE(p.buy_volume, 0) AS prev_buy_volume,
        COALESCE(p.sell_volume, 0) AS prev_sell_volume, COALESCE(p.txns, 0) AS prev_txns,
        COALESCE(p.buy_txns, 0) AS prev_buy_txns, COALESCE(p.sell_txns, 0) AS prev_sell_txns,
        COALESCE(p.makers, 0) AS prev_makers, COALESCE(p.buyers, 0) AS prev_buyers,
        COALESCE(p.sellers, 0) AS prev_sellers, COALESCE(p.long_ntl, 0) AS prev_long_ntl,
        COALESCE(p.long_size, 0) AS prev_long_size, COALESCE(p.long_traders, 0) AS prev_long_traders,
        COALESCE(p.long_entry_avg, 0) AS prev_long_entry_avg, COALESCE(p.long_pnl, 0) AS prev_long_pnl,
        COALESCE(p.long_liq_px_dist, 0) AS prev_long_liq_px_dist, COALESCE(p.short_ntl, 0) AS prev_short_ntl,
        COALESCE(p.short_size, 0) AS prev_short_size, COALESCE(p.short_traders, 0) AS prev_short_traders,
        COALESCE(p.short_entry_avg, 0) AS prev_short_entry_avg, COALESCE(p.short_pnl, 0) AS prev_short_pnl,
        COALESCE(p.short_liq_px_dist, 0) AS prev_short_liq_px_dist
    "#;

    /// SELECT columns for direct JOIN query (c = current stat, m = metadata, p = previous)
    const WIDE_SELECT_DIRECT: &str = r#"
        c.network, c.asset_id, c.updated_at,
        m.name, m.symbol, m.decimals, m.circulating_supply, m.total_supply,
        m.created_at, m.creator, m.image_url, m.asset_class, m.additional_info,
        c.px, c.market_cap, c.fdv, c.open_interest, c.liquidity, c.funding_rate, c.day_volume,
        c.best_perp_id, c.latest_px, c.volume, c.buy_volume, c.sell_volume,
        c.txns, c.buy_txns, c.sell_txns, c.makers, c.buyers, c.sellers,
        c.price_change,
        c.long_ntl, c.long_size, c.long_traders, c.long_entry_avg, c.long_pnl, c.long_liq_px_dist,
        c.short_ntl, c.short_size, c.short_traders, c.short_entry_avg, c.short_pnl, c.short_liq_px_dist,
        COALESCE(p.px, 0) AS prev_px, p.market_cap AS prev_market_cap, p.fdv AS prev_fdv,
        COALESCE(p.open_interest, 0) AS prev_open_interest, COALESCE(p.liquidity, 0) AS prev_liquidity,
        COALESCE(p.funding_rate, 0) AS prev_funding_rate, COALESCE(p.day_volume, 0) AS prev_day_volume,
        COALESCE(p.best_perp_id, '') AS prev_best_perp_id, COALESCE(p.latest_px, 0) AS prev_latest_px,
        COALESCE(p.volume, 0) AS prev_volume, COALESCE(p.buy_volume, 0) AS prev_buy_volume,
        COALESCE(p.sell_volume, 0) AS prev_sell_volume, COALESCE(p.txns, 0) AS prev_txns,
        COALESCE(p.buy_txns, 0) AS prev_buy_txns, COALESCE(p.sell_txns, 0) AS prev_sell_txns,
        COALESCE(p.makers, 0) AS prev_makers, COALESCE(p.buyers, 0) AS prev_buyers,
        COALESCE(p.sellers, 0) AS prev_sellers, COALESCE(p.long_ntl, 0) AS prev_long_ntl,
        COALESCE(p.long_size, 0) AS prev_long_size, COALESCE(p.long_traders, 0) AS prev_long_traders,
        COALESCE(p.long_entry_avg, 0) AS prev_long_entry_avg, COALESCE(p.long_pnl, 0) AS prev_long_pnl,
        COALESCE(p.long_liq_px_dist, 0) AS prev_long_liq_px_dist, COALESCE(p.short_ntl, 0) AS prev_short_ntl,
        COALESCE(p.short_size, 0) AS prev_short_size, COALESCE(p.short_traders, 0) AS prev_short_traders,
        COALESCE(p.short_entry_avg, 0) AS prev_short_entry_avg, COALESCE(p.short_pnl, 0) AS prev_short_pnl,
        COALESCE(p.short_liq_px_dist, 0) AS prev_short_liq_px_dist
    "#;

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        /// Get perp asset statistics with filtering and sorting from the wide table.
        ///
        /// Uses pushdown optimization: ORDER BY + LIMIT in subquery, then JOIN for previous.
        /// This allows the index to efficiently select top-N before joining.
        ///
        /// Returns `Windowed<PerpAssetId, PerpAssetStatistic>` with current and previous snapshots.
        pub async fn get_perp_asset_statistics(
            self,
            network: &str,
            timeframe: Timeframe,
            filters: QueryFilters,
        ) -> Result<Vec<Windowed<PerpAssetId, PerpAssetStatistic>>> {
            let tf_str = timeframe.as_str();

            // Build inner subquery with filters, sort, and limit PUSHED DOWN
            // Inner query JOINs perp_asset for metadata and asset_class filter
            let mut inner_sql = String::from(
                "SELECT s.*, \
                 m.name, m.symbol, m.decimals, m.circulating_supply, m.total_supply, \
                 m.created_at AS meta_created_at, m.creator, m.image_url, m.asset_class, m.additional_info \
                 FROM perp_asset_statistic s \
                 INNER JOIN perp_asset m ON s.network = m.network AND s.asset_id = m.asset_id \
                 WHERE s.network = $1 AND s.timeframe = $2 AND s.is_current = true",
            );

            let mut param_count = 2;

            // Add filters to inner query
            if filters.asset_class.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND m.asset_class = ${}", param_count));
            }
            if filters.volume_min.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.volume >= ${}", param_count));
            }
            if filters.volume_max.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.volume <= ${}", param_count));
            }
            if filters.funding_min.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.funding_rate >= ${}", param_count));
            }
            if filters.funding_max.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.funding_rate <= ${}", param_count));
            }
            if filters.open_interest_min.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.open_interest >= ${}", param_count));
            }
            if filters.open_interest_max.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.open_interest <= ${}", param_count));
            }

            // ORDER BY pushed down to inner query
            let order_by = match (filters.sort_by, filters.sort_desc) {
                (SortBy::Volume, true) => "s.volume DESC NULLS LAST, s.day_volume DESC NULLS LAST",
                (SortBy::Volume, false) => "s.volume ASC NULLS FIRST, s.day_volume ASC NULLS FIRST",
                (SortBy::OpenInterest, true) => "s.open_interest DESC NULLS LAST",
                (SortBy::OpenInterest, false) => "s.open_interest ASC NULLS FIRST",
                (SortBy::FundingRate, true) => "s.funding_rate DESC NULLS LAST",
                (SortBy::FundingRate, false) => "s.funding_rate ASC NULLS FIRST",
                (SortBy::PriceChange, true) => "s.price_change DESC NULLS LAST",
                (SortBy::PriceChange, false) => "s.price_change ASC NULLS FIRST",
            };
            inner_sql.push_str(" ORDER BY ");
            inner_sql.push_str(order_by);

            // LIMIT/OFFSET pushed down to inner query
            if filters.limit.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" LIMIT ${}", param_count));
            }
            if filters.offset.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" OFFSET ${}", param_count));
            }

            // Build top_perps subquery if requested
            let top_perps_select = if let Some(perp_limit) = filters.include_perps {
                format!(
                    ", (SELECT json_agg(perp_row) FROM (\
                    SELECT \
                        pm.network, pm.exchange, pm.pool_id, pm.base_id, pm.base_symbol, pm.quote_id, pm.quote_symbol, \
                        pm.sz_decimals, pm.max_leverage, pm.only_isolated, pm.funding_interval, \
                        pm.created_at, pc.updated_at, pm.creator, pm.additional_info, \
                        pc.px, pc.open_interest, pc.liquidity, pc.funding_rate, pc.day_volume, \
                        pc.latest_px, pc.quote_px, pc.volume, pc.buy_volume, pc.sell_volume, \
                        pc.txns, pc.buy_txns, pc.sell_txns, pc.makers, pc.buyers, pc.sellers \
                    FROM perp_statistic pc \
                    INNER JOIN perp pm ON pc.network = pm.network AND pc.exchange = pm.exchange AND pc.perp_id = pm.pool_id \
                    WHERE pm.base_id = c.asset_id AND pc.network = c.network \
                        AND pc.timeframe = c.timeframe AND pc.is_current = true \
                    ORDER BY pc.volume DESC NULLS LAST \
                    LIMIT {}\
                ) perp_row) AS top_perps_json",
                    perp_limit
                )
            } else {
                String::new()
            };

            // Build outer ORDER BY (must re-apply after LEFT JOIN to guarantee ordering)
            let outer_order_by = match (filters.sort_by, filters.sort_desc) {
                (SortBy::Volume, true) => "c.volume DESC NULLS LAST, c.day_volume DESC NULLS LAST",
                (SortBy::Volume, false) => "c.volume ASC NULLS FIRST, c.day_volume ASC NULLS FIRST",
                (SortBy::OpenInterest, true) => "c.open_interest DESC NULLS LAST",
                (SortBy::OpenInterest, false) => "c.open_interest ASC NULLS FIRST",
                (SortBy::FundingRate, true) => "c.funding_rate DESC NULLS LAST",
                (SortBy::FundingRate, false) => "c.funding_rate ASC NULLS FIRST",
                (SortBy::PriceChange, true) => "c.price_change DESC NULLS LAST",
                (SortBy::PriceChange, false) => "c.price_change ASC NULLS FIRST",
            };

            // Outer query: join with previous row (metadata already in c from inner)
            // ORDER BY must be re-applied after LEFT JOIN to guarantee final ordering
            let sql = format!(
                "SELECT {}{} \
                 FROM ({}) c \
                 LEFT JOIN perp_asset_statistic p \
                     ON c.network = p.network AND c.asset_id = p.asset_id \
                     AND c.timeframe = p.timeframe AND p.is_current = false \
                 ORDER BY {}",
                WIDE_SELECT_INNER, top_perps_select, inner_sql, outer_order_by
            );

            // Build and execute query
            let mut query = sqlx::query_as::<_, WideStatRow>(&sql).bind(network).bind(tf_str);

            if let Some(ref asset_class) = filters.asset_class {
                query = query.bind(asset_class);
            }
            if let Some(vol_min) = filters.volume_min {
                query = query.bind(vol_min);
            }
            if let Some(vol_max) = filters.volume_max {
                query = query.bind(vol_max);
            }
            if let Some(fund_min) = filters.funding_min {
                query = query.bind(fund_min);
            }
            if let Some(fund_max) = filters.funding_max {
                query = query.bind(fund_max);
            }
            if let Some(oi_min) = filters.open_interest_min {
                query = query.bind(oi_min);
            }
            if let Some(oi_max) = filters.open_interest_max {
                query = query.bind(oi_max);
            }
            if let Some(limit) = filters.limit {
                query = query.bind(limit);
            }
            if let Some(offset) = filters.offset {
                query = query.bind(offset);
            }

            let rows = query.fetch_all(self.executor).await?;
            Ok(rows.into_iter().map(|r| r.into_windowed(timeframe)).collect())
        }

        /// Get a single perp asset statistic by ID from the wide table.
        pub async fn get_perp_asset_statistic_by_id(
            self,
            network: &str,
            asset_id: &str,
            timeframe: Timeframe,
        ) -> Result<Option<Windowed<PerpAssetId, PerpAssetStatistic>>> {
            let tf_str = timeframe.as_str();

            let sql = format!(
                "SELECT {} FROM perp_asset_statistic c \
                 INNER JOIN perp_asset m ON c.network = m.network AND c.asset_id = m.asset_id \
                 LEFT JOIN perp_asset_statistic p \
                     ON c.network = p.network AND c.asset_id = p.asset_id \
                     AND c.timeframe = p.timeframe AND p.is_current = false \
                 WHERE c.network = $1 AND c.asset_id = $2 AND c.timeframe = $3 AND c.is_current = true",
                WIDE_SELECT_DIRECT
            );

            let row = sqlx::query_as::<_, WideStatRow>(&sql)
                .bind(network)
                .bind(asset_id)
                .bind(tf_str)
                .fetch_optional(self.executor)
                .await?;

            Ok(row.map(|r| r.into_windowed(timeframe)))
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "datahub")]
    use crate::{
        datahub::postgres::PostgresClient,
        schema::stats::perp_asset::pg_impl::{QueryFilters, SortBy},
        types::timeframe::Timeframe,
    };

    #[tokio::test]
    #[cfg(feature = "datahub")]
    async fn test_get_perp_asset_statistics() {
        dotenv::dotenv().ok();
        let db_url = match std::env::var("DATABASE_URL") {
            Ok(url) => url,
            Err(_) => return, // Skip test if no DATABASE_URL
        };
        let pg = PostgresClient::new(&db_url, 1, false).await.unwrap();

        // Test default sort (Volume)
        let filters = QueryFilters::new();
        let stats = pg
            .query()
            .get_perp_asset_statistics("hyperliquid", Timeframe::H1, filters)
            .await
            .unwrap();
        println!("Got {} perp asset statistics", stats.len());

        // Test with OpenInterest sort
        let filters =
            QueryFilters { sort_by: SortBy::OpenInterest, limit: Some(10), ..Default::default() };
        let stats = pg
            .query()
            .get_perp_asset_statistics("hyperliquid", Timeframe::H1, filters)
            .await
            .unwrap();
        println!(
            "Top 10 by open interest: {:?}",
            stats.iter().map(|s| &s.key.asset_id).collect::<Vec<_>>()
        );
    }
}
