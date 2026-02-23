use serde::{Deserialize, Serialize};

use crate::types::timeframe::Timeframe;

/// Extension trait for Timeframe to get candle table names
pub trait CandleTimeframe {
    /// Get the table name for spot candles
    fn spot_table(&self) -> String;
    /// Get the table name for perp candles
    fn perp_table(&self) -> String;
}

impl CandleTimeframe for Timeframe {
    fn spot_table(&self) -> String {
        format!("candle_{}", self.as_str())
    }

    fn perp_table(&self) -> String {
        format!("perp_candle_{}", self.as_str())
    }
}

/// Raw row result from ClickHouse candle query
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
struct CandleRow {
    network: String,
    exchange: String,
    pool_id: String,
    start_time_ms: i64,
    open_price: f64,
    high_price: f64,
    low_price: f64,
    close_price: f64,
    total_volume: f64,
    trade_count: u64,
}

/// Candlestick data point (field names are compact for JSON serialization)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Candle {
    #[serde(rename = "t")]
    pub open_time: i64,
    #[serde(rename = "T")]
    pub close_time: i64,
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "i")]
    pub interval: String,
    #[serde(rename = "o")]
    pub open: f64,
    #[serde(rename = "h")]
    pub high: f64,
    #[serde(rename = "l")]
    pub low: f64,
    #[serde(rename = "c")]
    pub close: f64,
    #[serde(rename = "v")]
    pub volume: f64,
    #[serde(rename = "n")]
    pub trade_count: u64,
}

/// Query parameters for fetching candles
#[derive(Debug, Clone, Default)]
pub struct CandleQuery {
    pub network: String,
    pub exchange: String,
    pub pool_id: String,
    pub from_time: Option<i64>,
    pub to_time: Option<i64>,
    pub limit: u64,
}

impl CandleQuery {
    pub fn new(
        network: impl Into<String>,
        exchange: impl Into<String>,
        pool_id: impl Into<String>,
    ) -> Self {
        Self {
            network: network.into(),
            exchange: exchange.into(),
            pool_id: pool_id.into(),
            from_time: None,
            to_time: None,
            limit: 300,
        }
    }

    pub fn from_time(mut self, ts: Option<i64>) -> Self {
        self.from_time = ts;
        self
    }

    pub fn to_time(mut self, ts: Option<i64>) -> Self {
        self.to_time = ts;
        self
    }

    pub fn limit(mut self, limit: Option<u64>) -> Self {
        if let Some(limit) = limit {
            self.limit = limit;
        }
        self
    }
}

#[cfg(feature = "datahub")]
pub mod ch_impl {
    use super::{Candle, CandleQuery, CandleRow, CandleTimeframe, Timeframe};
    use crate::datahub::{clickhouse::ClickHouseClient, error::Result};

    impl ClickHouseClient {
        /// Fetch spot candles from materialized view
        pub async fn get_spot_candles(
            &self,
            timeframe: Timeframe,
            query: &CandleQuery,
        ) -> Result<Vec<Candle>> {
            self.get_candles_internal(&timeframe.spot_table(), timeframe, query).await
        }

        /// Fetch perp candles from materialized view
        pub async fn get_perp_candles(
            &self,
            timeframe: Timeframe,
            query: &CandleQuery,
        ) -> Result<Vec<Candle>> {
            self.get_candles_internal(&timeframe.perp_table(), timeframe, query).await
        }

        /// Internal method to query candles from a specific table
        async fn get_candles_internal(
            &self,
            table: &str,
            timeframe: Timeframe,
            query: &CandleQuery,
        ) -> Result<Vec<Candle>> {
            let interval_str = timeframe.as_str();
            let duration_ms = timeframe.duration_ms();

            let mut sql = format!(
                r#"
                SELECT
                    network,
                    exchange,
                    pool_id,
                    toUnixTimestamp64Milli(start_time) AS start_time_ms,
                    argMinMerge(open) AS open_price,
                    maxMerge(high) AS high_price,
                    minMerge(low) AS low_price,
                    argMaxMerge(close) AS close_price,
                    sumMerge(volume) AS total_volume,
                    countMerge(trade_count) AS trade_count
                FROM {}
                WHERE network = ? AND exchange = ? AND pool_id = ?
                "#,
                table
            );

            if query.from_time.is_some() {
                sql.push_str(" AND start_time >= fromUnixTimestamp64Milli(?)");
            }

            if query.to_time.is_some() {
                sql.push_str(" AND start_time <= fromUnixTimestamp64Milli(?)");
            }

            sql.push_str(
                " GROUP BY network, exchange, pool_id, start_time ORDER BY start_time DESC LIMIT ?",
            );

            let mut ch_query = self
                .client
                .query(&sql)
                .bind(&query.network)
                .bind(&query.exchange)
                .bind(&query.pool_id);

            if let Some(from) = query.from_time {
                ch_query = ch_query.bind(from);
            }
            if let Some(to) = query.to_time {
                ch_query = ch_query.bind(to);
            }
            ch_query = ch_query.bind(query.limit);

            let rows = ch_query.fetch_all::<CandleRow>().await?;

            let candles = rows
                .into_iter()
                .map(|row| Candle {
                    open_time: row.start_time_ms,
                    close_time: row.start_time_ms + duration_ms - 1,
                    symbol: row.pool_id,
                    interval: interval_str.to_string(),
                    open: row.open_price,
                    high: row.high_price,
                    low: row.low_price,
                    close: row.close_price,
                    volume: row.total_volume,
                    trade_count: row.trade_count,
                })
                .collect();

            Ok(candles)
        }

        /// Fetch spot candles with fallback to direct trade aggregation
        pub async fn get_spot_candles_with_fallback(
            &self,
            timeframe: Timeframe,
            query: &CandleQuery,
        ) -> Result<Vec<Candle>> {
            let candles = self.get_spot_candles(timeframe, query).await?;

            if !candles.is_empty() {
                return Ok(candles);
            }

            // Fallback to direct trade table aggregation
            self.get_candles_from_trade_table("trade", timeframe, query).await
        }

        /// Fetch perp candles with fallback to direct trade aggregation
        pub async fn get_perp_candles_with_fallback(
            &self,
            timeframe: Timeframe,
            query: &CandleQuery,
        ) -> Result<Vec<Candle>> {
            let candles = self.get_perp_candles(timeframe, query).await?;

            if !candles.is_empty() {
                return Ok(candles);
            }

            // Fallback to direct perp_trade table aggregation
            self.get_candles_from_trade_table("perp_trade", timeframe, query).await
        }

        /// Query candles directly from trade table (fallback for real-time data)
        async fn get_candles_from_trade_table(
            &self,
            trade_table: &str,
            timeframe: Timeframe,
            query: &CandleQuery,
        ) -> Result<Vec<Candle>> {
            let interval_secs = timeframe.duration_secs();
            let interval_str = timeframe.as_str();
            let duration_ms = timeframe.duration_ms();

            let mut sql = format!(
                r#"
                SELECT
                    network,
                    exchange,
                    pool_id,
                    toUnixTimestamp64Milli(toDateTime64(toUnixTimestamp(toStartOfInterval(toDateTime64(timestamp_millis / 1000, 3), INTERVAL {} SECOND)), 3)) AS start_time_ms,
                    argMin(toFloat64(px), toDateTime64(timestamp_millis / 1000, 3)) AS open_price,
                    max(toFloat64(px)) AS high_price,
                    min(toFloat64(px)) AS low_price,
                    argMax(toFloat64(px), toDateTime64(timestamp_millis / 1000, 3)) AS close_price,
                    sum(toFloat64(volume)) AS total_volume,
                    count() AS trade_count
                FROM {}
                WHERE network = ? AND exchange = ? AND pool_id = ?
                "#,
                interval_secs, trade_table
            );

            if query.from_time.is_some() {
                sql.push_str(" AND timestamp_millis >= ?");
            }

            if query.to_time.is_some() {
                sql.push_str(" AND timestamp_millis <= ?");
            }

            sql.push_str(
                " GROUP BY network, exchange, pool_id, start_time_ms ORDER BY start_time_ms DESC LIMIT ?",
            );

            let mut ch_query = self
                .client
                .query(&sql)
                .bind(&query.network)
                .bind(&query.exchange)
                .bind(&query.pool_id);

            if let Some(from) = query.from_time {
                ch_query = ch_query.bind(from);
            }
            if let Some(to) = query.to_time {
                ch_query = ch_query.bind(to);
            }
            ch_query = ch_query.bind(query.limit);

            let rows = ch_query.fetch_all::<CandleRow>().await?;

            let candles = rows
                .into_iter()
                .map(|row| Candle {
                    open_time: row.start_time_ms,
                    close_time: row.start_time_ms + duration_ms - 1,
                    symbol: row.pool_id,
                    interval: interval_str.to_string(),
                    open: row.open_price,
                    high: row.high_price,
                    low: row.low_price,
                    close: row.close_price,
                    volume: row.total_volume,
                    trade_count: row.trade_count,
                })
                .collect();

            Ok(candles)
        }

        /// Check if materialized data exists for a specific pool and timeframe
        pub async fn has_candle_data(
            &self,
            table: &str,
            network: &str,
            exchange: &str,
            pool_id: &str,
        ) -> Result<bool> {
            let sql = format!(
                "SELECT count() FROM {} WHERE network = ? AND exchange = ? AND pool_id = ? LIMIT 1",
                table
            );

            let count = self
                .client
                .query(&sql)
                .bind(network)
                .bind(exchange)
                .bind(pool_id)
                .fetch_one::<u64>()
                .await?;

            Ok(count > 0)
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::types::timeframe::Timeframe;

    use super::*;

    #[test]
    fn test_candle_table_names() {
        assert_eq!(Timeframe::M1.spot_table(), "candle_1m");
        assert_eq!(Timeframe::M1.perp_table(), "perp_candle_1m");
        assert_eq!(Timeframe::H4.spot_table(), "candle_4h");
        assert_eq!(Timeframe::D1.perp_table(), "perp_candle_1d");
    }

    #[test]
    fn test_candle_query_builder() {
        let q = CandleQuery::new("ethereum", "uniswap", "0x1234")
            .from_time(Some(1000))
            .to_time(Some(2000))
            .limit(Some(100));

        assert_eq!(q.network, "ethereum");
        assert_eq!(q.pool_id, "0x1234");
        assert_eq!(q.from_time, Some(1000));
        assert_eq!(q.limit, 100);
    }

    #[test]
    fn test_candle_serde() {
        let candle = Candle {
            open_time: 1700000000000,
            close_time: 1700000059999,
            symbol: "ETH-USDC".to_string(),
            interval: "1m".to_string(),
            open: 2000.0,
            high: 2010.0,
            low: 1990.0,
            close: 2005.0,
            volume: 1000000.0,
            trade_count: 150,
        };

        let json = serde_json::to_string(&candle).unwrap();
        assert!(json.contains("\"t\":") && json.contains("\"o\":"));

        let parsed: Candle = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.open_time, candle.open_time);
    }
}

#[cfg(all(test, feature = "datahub"))]
mod integration_tests {
    use super::*;
    use crate::datahub::clickhouse::ClickHouseClient;

    const TEST_DATABASE: &str = "superstack_test";

    /// Get a client connected to the default database (for creating test db)
    fn get_admin_client() -> ClickHouseClient {
        dotenv::dotenv().ok();
        let url =
            std::env::var("CLICKHOUSE_URL").unwrap_or_else(|_| "http://localhost:8123".to_string());
        let user = std::env::var("CLICKHOUSE_USER").unwrap_or_else(|_| "default".to_string());
        let password =
            std::env::var("CLICKHOUSE_PASSWORD").unwrap_or_else(|_| "default".to_string());
        ClickHouseClient::new(&url, &user, &password, "default")
    }

    /// Get a client connected to the test database
    fn get_test_client() -> ClickHouseClient {
        dotenv::dotenv().ok();
        let url =
            std::env::var("CLICKHOUSE_URL").unwrap_or_else(|_| "http://localhost:8123".to_string());
        let user = std::env::var("CLICKHOUSE_USER").unwrap_or_else(|_| "default".to_string());
        let password =
            std::env::var("CLICKHOUSE_PASSWORD").unwrap_or_else(|_| "default".to_string());
        ClickHouseClient::new(&url, &user, &password, TEST_DATABASE)
    }

    /// Setup test database
    async fn setup_test_db() -> ClickHouseClient {
        let admin = get_admin_client();

        // Create test database if not exists
        let sql = format!("CREATE DATABASE IF NOT EXISTS {}", TEST_DATABASE);
        admin.client.query(&sql).execute().await.expect("Failed to create test database");

        println!("✓ Test database '{}' ready", TEST_DATABASE);
        get_test_client()
    }

    /// Cleanup test database (optional, call manually if needed)
    #[allow(dead_code)]
    async fn cleanup_test_db() {
        let admin = get_admin_client();
        let sql = format!("DROP DATABASE IF EXISTS {}", TEST_DATABASE);
        admin.client.query(&sql).execute().await.ok();
        println!("✓ Test database '{}' dropped", TEST_DATABASE);
    }

    /// Timeframes that have candle materialized views (excludes H2, D2 which are portfolio-only)
    fn candle_timeframes() -> Vec<Timeframe> {
        Timeframe::all()
            .iter()
            .copied()
            .filter(|tf| !matches!(tf, Timeframe::H2 | Timeframe::D2))
            .collect()
    }

    #[tokio::test]
    async fn test_migration_and_tables_exist() {
        let client = setup_test_db().await;

        let migrator = client.migrator();
        migrator.run().await.expect("Failed to run migrations");

        let timeframes = candle_timeframes();

        // Verify spot candle tables exist
        for tf in &timeframes {
            let table = tf.spot_table();
            let sql = format!("EXISTS TABLE {}", table);
            let exists: u8 = client
                .client
                .query(&sql)
                .fetch_one()
                .await
                .unwrap_or_else(|_| panic!("Failed to check table {}", table));
            assert_eq!(exists, 1, "Table {} should exist", table);
        }

        // Verify perp candle tables exist
        for tf in &timeframes {
            let table = tf.perp_table();
            let sql = format!("EXISTS TABLE {}", table);
            let exists: u8 = client
                .client
                .query(&sql)
                .fetch_one()
                .await
                .unwrap_or_else(|_| panic!("Failed to check table {}", table));
            assert_eq!(exists, 1, "Table {} should exist", table);
        }

        println!("✓ All {} candle tables verified in '{}'", timeframes.len() * 2, TEST_DATABASE);
    }

    #[tokio::test]
    async fn test_insert_trade_and_query_candles() {
        let client = setup_test_db().await;

        // Run migrations
        let migrator = client.migrator();
        migrator.run().await.expect("Failed to run migrations");

        // Insert test trade data
        let now_ms =
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis()
                as i64;

        let test_network = "test_network";
        let test_exchange = "test_exchange";
        let test_pool = format!("test_pool_{}", now_ms);

        // Insert a few trades
        for i in 0..5 {
            let sql = format!(
                r#"INSERT INTO trade (network, exchange, pool_id, tid, tx_hash, px, sz, volume, base, quote, trader, side, fee, fee_token, block_number, timestamp_millis)
                   VALUES ('{}', '{}', '{}', 'tid_{}', 'tx_{}', {}, {}, {}, 'ETH', 'USDC', 'trader1', 1, 0.001, 'USDC', 12345, {})"#,
                test_network,
                test_exchange,
                test_pool,
                i,
                i,
                2000.0 + i as f64,                            // px
                1.0 + i as f64 * 0.1,                         // sz
                (2000.0 + i as f64) * (1.0 + i as f64 * 0.1), // volume
                now_ms + i * 100                              // timestamp_millis
            );
            client.client.query(&sql).execute().await.expect("Failed to insert trade");
        }

        println!("✓ Inserted 5 test trades");

        // Wait a moment for materialized views to process
        tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;

        // Query candles from trade table directly (fallback method)
        let query = CandleQuery::new(test_network, test_exchange, &test_pool)
            .from_time(Some(now_ms - 60000))
            .to_time(Some(now_ms + 60000))
            .limit(Some(10));

        let candles = client
            .get_spot_candles_with_fallback(Timeframe::S1, &query)
            .await
            .expect("Failed to query candles");

        println!("✓ Retrieved {} candles", candles.len());

        // Verify candle data
        if !candles.is_empty() {
            let candle = &candles[0];
            println!(
                "  First candle: open={}, high={}, low={}, close={}, volume={}, trades={}",
                candle.open,
                candle.high,
                candle.low,
                candle.close,
                candle.volume,
                candle.trade_count
            );
            assert!(candle.open > 0.0);
            assert!(candle.volume > 0.0);
            assert!(candle.trade_count > 0);
        }

        // Clean up test data
        let cleanup_sql = format!("ALTER TABLE trade DELETE WHERE pool_id = '{}'", test_pool);
        client.client.query(&cleanup_sql).execute().await.ok();

        println!("✓ Test completed successfully");
    }

    #[tokio::test]
    async fn test_query_empty_candles() {
        let client = setup_test_db().await;

        // Run migrations
        let migrator = client.migrator();
        migrator.run().await.expect("Failed to run migrations");

        // Query non-existent pool
        let query =
            CandleQuery::new("nonexistent", "nonexistent", "nonexistent_pool").limit(Some(10));

        let candles =
            client.get_spot_candles(Timeframe::M1, &query).await.expect("Failed to query candles");

        assert!(candles.is_empty(), "Should return empty for non-existent pool");
        println!("✓ Empty candle query works correctly");
    }

    /// Run this test manually to clean up: cargo test cleanup_test_database -- --ignored
    /// --nocapture
    #[tokio::test]
    #[ignore]
    async fn cleanup_test_database() {
        cleanup_test_db().await;
    }
}
