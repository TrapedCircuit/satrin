use serde::{Deserialize, Serialize};

use crate::schema::{
    stats::{
        pool::PoolStatistic,
        token::{state::TokenStateStatistic, trade::TokenTradeStatistic},
    },
    token::RawToken,
};

pub mod state;
pub mod trade;

/// Unique identifier for a token
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct TokenId {
    pub network: String,
    pub token_id: String,
}

#[cfg(feature = "datahub")]
impl crate::schema::stats::DedupeKey for TokenId {
    type Key<'a> = (&'a str, &'a str, &'a str);
    fn dedup_key(&self, tf: &crate::types::timeframe::Timeframe) -> Self::Key<'_> {
        (self.network.as_str(), self.token_id.as_str(), tf.as_str())
    }
}

/// Token statistic from wide table (single row)
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(sqlx::FromRow))]
pub struct TokenStatistic {
    pub info: RawToken,
    pub state: TokenStateStatistic,
    pub trade: TokenTradeStatistic,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "datahub", sqlx(skip))]
    pub top_pools: Option<Vec<PoolStatistic>>,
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

    /// Sort field for token query
    #[derive(Debug, Clone, Copy, Default, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum SortBy {
        /// Sort by price
        Price,
        /// Sort by market cap
        MarketCap,
        /// Sort by FDV
        FDV,
        /// Sort by liquidity
        Liquidity,
        /// Sort by volume (descending), then by day_volume (descending)
        #[default]
        Volume,
        /// Sort by buy transactions
        Buys,
        /// Sort by sell transactions
        Sells,
        /// Sort by total transactions
        Txns,
        /// Sort by unique makers
        Makers,
        /// Sort by unique buyers
        MostBuyers,
        /// Sort by price change (top gainers/losers)
        PriceChange,
    }

    impl SortBy {
        /// Returns the SQL ORDER BY expression with table prefix for pushdown query
        fn as_order_by(&self, desc: bool, prefix: &str) -> String {
            let dir = if desc { "DESC" } else { "ASC" };
            let nulls = if desc { "NULLS LAST" } else { "NULLS FIRST" };
            match self {
                Self::Price => format!("{prefix}px {dir} {nulls}"),
                Self::MarketCap => format!("COALESCE({prefix}market_cap, 0) {dir} {nulls}"),
                Self::FDV => format!("COALESCE({prefix}fdv, 0) {dir} {nulls}"),
                Self::Liquidity => format!("{prefix}liquidity {dir} {nulls}"),
                Self::Volume => {
                    format!("{prefix}volume {dir} {nulls}, {prefix}day_volume {dir} {nulls}")
                }
                Self::Buys => format!("{prefix}buy_txns {dir} {nulls}"),
                Self::Sells => format!("{prefix}sell_txns {dir} {nulls}"),
                Self::Txns => format!("{prefix}txns {dir} {nulls}"),
                Self::Makers => format!("{prefix}makers {dir} {nulls}"),
                Self::MostBuyers => format!("{prefix}buyers {dir} {nulls}"),
                Self::PriceChange => format!("{prefix}price_change {dir} {nulls}"),
            }
        }
    }

    /// Query filter for token statistics
    #[derive(Debug, Clone, Copy, Default, Deserialize)]
    pub struct QueryFilters {
        /// Minimum market cap filter
        pub market_cap_min: Option<f64>,
        /// Maximum market cap filter
        pub market_cap_max: Option<f64>,
        /// Minimum FDV filter
        pub fdv_min: Option<f64>,
        /// Maximum FDV filter
        pub fdv_max: Option<f64>,
        /// Minimum liquidity filter
        pub liquidity_min: Option<f64>,
        /// Maximum liquidity filter
        pub liquidity_max: Option<f64>,
        /// Minimum volume filter
        pub volume_min: Option<f64>,
        /// Maximum volume filter
        pub volume_max: Option<f64>,
        /// Minimum transactions filter
        pub txns_min: Option<i64>,
        /// Maximum transactions filter
        pub txns_max: Option<i64>,
        /// Minimum buy transactions filter
        pub buys_min: Option<i64>,
        /// Maximum buy transactions filter
        pub buys_max: Option<i64>,
        /// Minimum sell transactions filter
        pub sells_min: Option<i64>,
        /// Maximum sell transactions filter
        pub sells_max: Option<i64>,
        /// Minimum unique makers filter
        pub makers_min: Option<i64>,
        /// Maximum unique makers filter
        pub makers_max: Option<i64>,
        /// Minimum price change filter (percentage, e.g., -10.0 for -10%)
        pub price_change_min: Option<f64>,
        /// Maximum price change filter (percentage, e.g., 50.0 for +50%)
        pub price_change_max: Option<f64>,
        /// Sort field
        pub sort_by: SortBy,
        /// Sort descending (default: true)
        pub sort_desc: bool,
        /// Limit results
        pub limit: Option<i64>,
        /// Offset for pagination
        pub offset: Option<i64>,
        /// Include top N pools by volume for each token (None = don't include)
        pub include_pools: Option<usize>,
    }

    impl QueryFilters {
        pub fn new() -> Self {
            Self { sort_desc: true, ..Default::default() }
        }
    }

    /// Internal row struct for wide table query result (current + previous in one row)
    /// Metadata comes from JOIN with token table
    #[derive(Debug, Clone, sqlx::FromRow)]
    struct WideStatRow {
        // Primary identifiers
        network: String,
        token_id: String,
        updated_at: i64,

        // Metadata (from token table via JOIN)
        name: String,
        symbol: String,
        decimals: i16,
        circulating_supply: BigDecimal,
        total_supply: BigDecimal,
        created_at: Option<i64>,
        creator: Option<String>,
        image_url: Option<String>,
        additional_info: serde_json::Value,

        // Current state
        px: f64,
        market_cap: Option<f64>,
        fdv: Option<f64>,
        liquidity: f64,
        day_volume: f64,

        // Current trade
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

        // Previous state
        prev_px: f64,
        prev_market_cap: Option<f64>,
        prev_fdv: Option<f64>,
        prev_liquidity: f64,
        prev_day_volume: f64,

        // Previous trade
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

        // Top pools (optional, aggregated as JSON from LATERAL subquery)
        #[sqlx(default)]
        top_pools_json: Option<serde_json::Value>,
    }

    impl WideStatRow {
        fn into_windowed(self, tf: Timeframe) -> Windowed<TokenId, TokenStatistic> {
            // Parse top_pools from JSON if present (Vec<PoolStatistic>)
            let top_pools = self
                .top_pools_json
                .and_then(|json| serde_json::from_value::<Vec<PoolStatistic>>(json).ok())
                .filter(|v| !v.is_empty());

            Windowed {
                key: TokenId { network: self.network.clone(), token_id: self.token_id.clone() },
                tf,
                updated_at: self.updated_at,
                current: TokenStatistic {
                    info: RawToken {
                        network: self.network.clone(),
                        token_id: self.token_id.clone(),
                        name: self.name,
                        symbol: self.symbol,
                        decimals: self.decimals,
                        circulating_supply: self.circulating_supply,
                        total_supply: self.total_supply,
                        created_at: self.created_at,
                        updated_at: Some(self.updated_at),
                        creator: self.creator,
                        image_url: self.image_url,
                        additional_info: self.additional_info,
                    },
                    state: TokenStateStatistic {
                        px: self.px,
                        market_cap: self.market_cap,
                        fdv: self.fdv,
                        liquidity: self.liquidity,
                        day_volume: self.day_volume,
                    },
                    trade: TokenTradeStatistic {
                        best_pool_id: self.best_pool_id,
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
                    top_pools,
                },
                previous: TokenStatistic {
                    info: RawToken::default(),
                    state: TokenStateStatistic {
                        px: self.prev_px,
                        market_cap: self.prev_market_cap,
                        fdv: self.prev_fdv,
                        liquidity: self.prev_liquidity,
                        day_volume: self.prev_day_volume,
                    },
                    trade: TokenTradeStatistic {
                        best_pool_id: self.prev_best_pool_id,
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
                    top_pools: None,
                },
            }
        }
    }

    /// SELECT columns for outer query when inner query already includes metadata
    /// c = inner subquery with metadata, p = previous stat
    const WIDE_SELECT_INNER: &str = r#"
        c.network, c.token_id, c.updated_at,
        c.name, c.symbol, c.decimals, c.circulating_supply, c.total_supply,
        c.meta_created_at AS created_at, c.creator, c.image_url, c.additional_info,
        c.px, c.market_cap, c.fdv, c.liquidity, c.day_volume,
        c.best_pool_id, c.latest_px, c.volume, c.buy_volume, c.sell_volume,
        c.txns, c.buy_txns, c.sell_txns, c.makers, c.buyers, c.sellers,
        c.price_change,
        COALESCE(p.px, 0) AS prev_px, p.market_cap AS prev_market_cap, p.fdv AS prev_fdv,
        COALESCE(p.liquidity, 0) AS prev_liquidity, COALESCE(p.day_volume, 0) AS prev_day_volume,
        COALESCE(p.best_pool_id, '') AS prev_best_pool_id, COALESCE(p.latest_px, 0) AS prev_latest_px,
        COALESCE(p.volume, 0) AS prev_volume, COALESCE(p.buy_volume, 0) AS prev_buy_volume,
        COALESCE(p.sell_volume, 0) AS prev_sell_volume, COALESCE(p.txns, 0) AS prev_txns,
        COALESCE(p.buy_txns, 0) AS prev_buy_txns, COALESCE(p.sell_txns, 0) AS prev_sell_txns,
        COALESCE(p.makers, 0) AS prev_makers, COALESCE(p.buyers, 0) AS prev_buyers,
        COALESCE(p.sellers, 0) AS prev_sellers
    "#;

    /// SELECT columns for direct JOIN query (c = current stat, m = metadata, p = previous)
    const WIDE_SELECT_DIRECT: &str = r#"
        c.network, c.token_id, c.updated_at,
        COALESCE(m.name, '') AS name, COALESCE(m.symbol, '') AS symbol,
        COALESCE(m.decimals, 0)::SMALLINT AS decimals,
        COALESCE(m.circulating_supply, 0) AS circulating_supply,
        COALESCE(m.total_supply, 0) AS total_supply,
        m.created_at, m.creator, m.image_url,
        COALESCE(m.additional_info, '{}'::jsonb) AS additional_info,
        c.px, c.market_cap, c.fdv, c.liquidity, c.day_volume,
        c.best_pool_id, c.latest_px, c.volume, c.buy_volume, c.sell_volume,
        c.txns, c.buy_txns, c.sell_txns, c.makers, c.buyers, c.sellers,
        c.price_change,
        COALESCE(p.px, 0) AS prev_px, p.market_cap AS prev_market_cap, p.fdv AS prev_fdv,
        COALESCE(p.liquidity, 0) AS prev_liquidity, COALESCE(p.day_volume, 0) AS prev_day_volume,
        COALESCE(p.best_pool_id, '') AS prev_best_pool_id, COALESCE(p.latest_px, 0) AS prev_latest_px,
        COALESCE(p.volume, 0) AS prev_volume, COALESCE(p.buy_volume, 0) AS prev_buy_volume,
        COALESCE(p.sell_volume, 0) AS prev_sell_volume, COALESCE(p.txns, 0) AS prev_txns,
        COALESCE(p.buy_txns, 0) AS prev_buy_txns, COALESCE(p.sell_txns, 0) AS prev_sell_txns,
        COALESCE(p.makers, 0) AS prev_makers, COALESCE(p.buyers, 0) AS prev_buyers,
        COALESCE(p.sellers, 0) AS prev_sellers
    "#;

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        /// Get token statistics with filtering and sorting from the wide table.
        ///
        /// Uses pushdown optimization: ORDER BY + LIMIT in inner subquery, then JOIN for previous.
        /// This allows the index to efficiently select top-N before joining.
        ///
        /// Returns `Windowed<TokenId, TokenStatistic>` with current and previous snapshots.
        pub async fn get_token_statistics(
            self,
            network: &str,
            timeframe: Timeframe,
            filters: QueryFilters,
        ) -> Result<Vec<Windowed<TokenId, TokenStatistic>>> {
            let tf_str = timeframe.as_str();

            // Build inner subquery with filters, sort, and limit PUSHED DOWN
            // Inner query JOINs token for metadata
            let mut inner_sql = String::from(
                "SELECT s.*, \
                 COALESCE(m.name, '') AS name, \
                 COALESCE(m.symbol, '') AS symbol, \
                 COALESCE(m.decimals, 0)::SMALLINT AS decimals, \
                 COALESCE(m.circulating_supply, 0) AS circulating_supply, \
                 COALESCE(m.total_supply, 0) AS total_supply, \
                 m.created_at AS meta_created_at, \
                 m.creator, \
                 m.image_url, \
                 COALESCE(m.additional_info, '{}'::jsonb) AS additional_info \
                 FROM token_statistic s \
                 INNER JOIN token m ON s.network = m.network AND s.token_id = m.token_id \
                 WHERE s.network = $1 AND s.timeframe = $2 AND s.is_current = true",
            );

            let mut param_count = 2;

            // Add filters to inner query
            if filters.market_cap_min.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND COALESCE(s.market_cap, 0) >= ${}", param_count));
            }
            if filters.market_cap_max.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND COALESCE(s.market_cap, 0) <= ${}", param_count));
            }
            if filters.fdv_min.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND COALESCE(s.fdv, 0) >= ${}", param_count));
            }
            if filters.fdv_max.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND COALESCE(s.fdv, 0) <= ${}", param_count));
            }
            if filters.liquidity_min.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.liquidity >= ${}", param_count));
            }
            if filters.liquidity_max.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.liquidity <= ${}", param_count));
            }
            if filters.volume_min.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.volume >= ${}", param_count));
            }
            if filters.volume_max.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.volume <= ${}", param_count));
            }
            if filters.txns_min.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.txns >= ${}", param_count));
            }
            if filters.txns_max.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.txns <= ${}", param_count));
            }
            if filters.buys_min.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.buy_txns >= ${}", param_count));
            }
            if filters.buys_max.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.buy_txns <= ${}", param_count));
            }
            if filters.sells_min.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.sell_txns >= ${}", param_count));
            }
            if filters.sells_max.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.sell_txns <= ${}", param_count));
            }
            if filters.makers_min.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.makers >= ${}", param_count));
            }
            if filters.makers_max.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.makers <= ${}", param_count));
            }
            if filters.price_change_min.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.price_change >= ${}", param_count));
            }
            if filters.price_change_max.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" AND s.price_change <= ${}", param_count));
            }

            // ORDER BY pushed down to inner query
            inner_sql.push_str(" ORDER BY ");
            inner_sql.push_str(&filters.sort_by.as_order_by(filters.sort_desc, "s."));

            // LIMIT/OFFSET pushed down to inner query
            if filters.limit.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" LIMIT ${}", param_count));
            }
            if filters.offset.is_some() {
                param_count += 1;
                inner_sql.push_str(&format!(" OFFSET ${}", param_count));
            }

            // Build top_pools subquery if requested
            let top_pools_select = if let Some(pool_limit) = filters.include_pools {
                format!(
                    ", (SELECT json_agg(pool_row) FROM (\
                        SELECT \
                            pm.network, pm.exchange, pm.pool_id, pm.base_id, pm.base_symbol, pm.quote_id, pm.quote_symbol, \
                            pm.created_at, pc.updated_at, pm.creator, pm.additional_info, \
                            pc.px, pc.liquidity, pc.day_volume, \
                            pc.latest_px, pc.quote_px, pc.volume, pc.buy_volume, pc.sell_volume, \
                            pc.txns, pc.buy_txns, pc.sell_txns, pc.makers, pc.buyers, pc.sellers \
                        FROM pool_statistic pc \
                        INNER JOIN pool pm ON pc.network = pm.network AND pc.exchange = pm.exchange AND pc.pool_id = pm.pool_id \
                        WHERE (pm.base_id = c.token_id OR pm.quote_id = c.token_id) \
                            AND pc.network = c.network \
                            AND pc.timeframe = c.timeframe AND pc.is_current = true \
                        ORDER BY pc.volume DESC NULLS LAST \
                        LIMIT {}\
                    ) pool_row) AS top_pools_json",
                    pool_limit
                )
            } else {
                String::new()
            };

            // Build outer ORDER BY (must re-apply after LEFT JOIN to guarantee ordering)
            let outer_order_by = filters.sort_by.as_order_by(filters.sort_desc, "c.");

            // Outer query: join with previous row (metadata already in c from inner)
            // ORDER BY must be re-applied after LEFT JOIN to guarantee final ordering
            let sql = format!(
                "SELECT {}{} \
                 FROM ({}) c \
                 LEFT JOIN token_statistic p \
                     ON c.network = p.network AND c.token_id = p.token_id \
                     AND c.timeframe = p.timeframe AND p.is_current = false \
                 ORDER BY {}",
                WIDE_SELECT_INNER, top_pools_select, inner_sql, outer_order_by
            );

            // Build and execute query
            let mut query = sqlx::query_as::<_, WideStatRow>(&sql).bind(network).bind(tf_str);

            if let Some(v) = filters.market_cap_min {
                query = query.bind(v);
            }
            if let Some(v) = filters.market_cap_max {
                query = query.bind(v);
            }
            if let Some(v) = filters.fdv_min {
                query = query.bind(v);
            }
            if let Some(v) = filters.fdv_max {
                query = query.bind(v);
            }
            if let Some(v) = filters.liquidity_min {
                query = query.bind(v);
            }
            if let Some(v) = filters.liquidity_max {
                query = query.bind(v);
            }
            if let Some(v) = filters.volume_min {
                query = query.bind(v);
            }
            if let Some(v) = filters.volume_max {
                query = query.bind(v);
            }
            if let Some(v) = filters.txns_min {
                query = query.bind(v);
            }
            if let Some(v) = filters.txns_max {
                query = query.bind(v);
            }
            if let Some(v) = filters.buys_min {
                query = query.bind(v);
            }
            if let Some(v) = filters.buys_max {
                query = query.bind(v);
            }
            if let Some(v) = filters.sells_min {
                query = query.bind(v);
            }
            if let Some(v) = filters.sells_max {
                query = query.bind(v);
            }
            if let Some(v) = filters.makers_min {
                query = query.bind(v);
            }
            if let Some(v) = filters.makers_max {
                query = query.bind(v);
            }
            if let Some(v) = filters.price_change_min {
                query = query.bind(v);
            }
            if let Some(v) = filters.price_change_max {
                query = query.bind(v);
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

        /// Get a single token statistic by ID from the wide table.
        pub async fn get_token_statistic_by_id(
            self,
            network: &str,
            token_id: &str,
            timeframe: Timeframe,
        ) -> Result<Option<Windowed<TokenId, TokenStatistic>>> {
            let tf_str = timeframe.as_str();

            let sql = format!(
                "SELECT {} FROM token_statistic c \
                 INNER JOIN token m ON c.network = m.network AND c.token_id = m.token_id \
                 LEFT JOIN token_statistic p \
                     ON c.network = p.network AND c.token_id = p.token_id \
                     AND c.timeframe = p.timeframe AND p.is_current = false \
                 WHERE c.network = $1 AND c.token_id = $2 AND c.timeframe = $3 AND c.is_current = true",
                WIDE_SELECT_DIRECT
            );

            let row = sqlx::query_as::<_, WideStatRow>(&sql)
                .bind(network)
                .bind(token_id)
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
        schema::stats::token::pg_impl::{QueryFilters, SortBy},
        types::timeframe::Timeframe,
    };

    #[tokio::test]
    #[cfg(feature = "datahub")]
    async fn test_get_token_statistics() {
        dotenv::dotenv().ok();
        let db_url = match std::env::var("DATABASE_URL") {
            Ok(url) => url,
            Err(_) => return, // Skip test if no DATABASE_URL
        };
        let pg = PostgresClient::new(&db_url, 1, false).await.unwrap();

        // Test default sort (Volume)
        let filters = QueryFilters::new();
        let stats =
            pg.query().get_token_statistics("solana", Timeframe::H1, filters).await.unwrap();
        println!("Got {} token statistics", stats.len());

        // Test with MarketCap sort
        let filters =
            QueryFilters { sort_by: SortBy::MarketCap, limit: Some(10), ..Default::default() };
        let stats =
            pg.query().get_token_statistics("solana", Timeframe::H1, filters).await.unwrap();
        println!(
            "Top 10 by market cap: {:?}",
            stats.iter().map(|s| &s.key.token_id).collect::<Vec<_>>()
        );
    }
}
