use serde::{Deserialize, Serialize};
use std::fmt;

use crate::types::timeframe::Timeframe;

const HOUR: i64 = 3600;
const DAY: i64 = 24 * HOUR;

/// Time range for downsampling portfolio queries
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum TimeRange {
    OneHour,
    FourHours,
    OneDay,
    OneWeek,
    OneMonth,
    OneYear,
    All,
}

impl TimeRange {
    /// Get the sampling timeframe for this time range
    pub fn sampling_timeframe(&self) -> Timeframe {
        match self {
            Self::OneHour => Timeframe::S15,
            Self::FourHours => Timeframe::M1,
            Self::OneDay => Timeframe::M5,
            Self::OneWeek => Timeframe::M30,
            Self::OneMonth => Timeframe::H2,
            Self::OneYear => Timeframe::D1,
            Self::All => Timeframe::D2,
        }
    }

    /// Get the materialized view table name for this time range
    pub fn view_name(&self) -> String {
        format!("user_portfolio_{}", self.sampling_timeframe().as_str())
    }

    /// Get the time window in seconds
    pub fn window_seconds(&self) -> i64 {
        match self {
            Self::OneHour => HOUR,
            Self::FourHours => 4 * HOUR,
            Self::OneDay => DAY,
            Self::OneWeek => 7 * DAY,
            Self::OneMonth => 30 * DAY,
            Self::OneYear => 365 * DAY,
            Self::All => i64::MAX,
        }
    }
}

impl fmt::Display for TimeRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::OneHour => "1h",
            Self::FourHours => "4h",
            Self::OneDay => "1d",
            Self::OneWeek => "1w",
            Self::OneMonth => "1mo",
            Self::OneYear => "1yr",
            Self::All => "all",
        })
    }
}

/// User portfolio snapshot
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct Portfolio {
    pub user_address: String,
    pub chain: String,

    // Account Values
    pub perps: f64,
    pub spots: f64,
    pub vaults: f64,

    // Net Deposits
    pub net_spots_deposit: f64,
    pub net_perps_deposit: f64,
    pub net_vaults_deposit: f64,

    // Timestamp in milliseconds
    pub timestamp_millis: u64,
}

fn now_millis() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64
}

impl Portfolio {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        user_address: impl Into<String>,
        chain: impl Into<String>,
        perps: f64,
        spots: f64,
        vaults: f64,
        net_spots_deposit: f64,
        net_perps_deposit: f64,
        net_vaults_deposit: f64,
    ) -> Self {
        Self {
            user_address: user_address.into().to_lowercase(),
            chain: chain.into(),
            perps,
            spots,
            vaults,
            net_spots_deposit,
            net_perps_deposit,
            net_vaults_deposit,
            timestamp_millis: now_millis(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn with_timestamp(
        user_address: impl Into<String>,
        chain: impl Into<String>,
        perps: f64,
        spots: f64,
        vaults: f64,
        net_spots_deposit: f64,
        net_perps_deposit: f64,
        net_vaults_deposit: f64,
        timestamp_millis: u64,
    ) -> Self {
        Self {
            user_address: user_address.into().to_lowercase(),
            chain: chain.into(),
            perps,
            spots,
            vaults,
            net_spots_deposit,
            net_perps_deposit,
            net_vaults_deposit,
            timestamp_millis,
        }
    }

    pub fn total_value(&self) -> f64 {
        self.perps + self.spots + self.vaults
    }

    pub fn total_deposit(&self) -> f64 {
        self.net_spots_deposit + self.net_perps_deposit + self.net_vaults_deposit
    }

    pub fn total_pnl(&self) -> f64 {
        self.total_value() - self.total_deposit()
    }

    pub fn perps_pnl(&self) -> f64 {
        self.perps - self.net_perps_deposit
    }

    pub fn spots_pnl(&self) -> f64 {
        self.spots - self.net_spots_deposit
    }

    pub fn vaults_pnl(&self) -> f64 {
        self.vaults - self.net_vaults_deposit
    }
}

/// Downsampled portfolio data point for time series
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct PortfolioDataPoint {
    pub user_address: String,
    pub chain: String,
    pub perps: f64,
    pub spots: f64,
    pub vaults: f64,
    pub net_spots_deposit: f64,
    pub net_perps_deposit: f64,
    pub net_vaults_deposit: f64,
    pub timestamp_millis: u64,
    pub interval_start_formatted: String,
}

impl PortfolioDataPoint {
    pub fn total_value(&self) -> f64 {
        self.perps + self.spots + self.vaults
    }

    pub fn total_deposit(&self) -> f64 {
        self.net_spots_deposit + self.net_perps_deposit + self.net_vaults_deposit
    }

    pub fn total_pnl(&self) -> f64 {
        self.total_value() - self.total_deposit()
    }
}

#[cfg(feature = "datahub")]
pub mod ch_impl {
    use super::{Portfolio, PortfolioDataPoint, TimeRange};
    use crate::datahub::{clickhouse::ClickHouseClient, error::Result};

    impl ClickHouseClient {
        /// Insert portfolio snapshots
        pub async fn insert_portfolios(
            &self,
            portfolios: &[Portfolio],
            chunk_size: Option<usize>,
        ) -> Result<()> {
            if portfolios.is_empty() {
                return Ok(());
            }

            const CHUNK_SIZE: usize = 100_000;
            let chunk_size = chunk_size.unwrap_or(CHUNK_SIZE);
            for chunk in portfolios.chunks(chunk_size) {
                let mut insert = self.insert::<Portfolio>("user_portfolio").await?;
                for p in chunk {
                    insert.write(p).await?;
                }
                insert.end().await?;
            }
            Ok(())
        }

        /// Get portfolio time series for a user
        pub async fn get_portfolio_time_series(
            &self,
            user_address: &str,
            chain: Option<&str>,
            time_range: TimeRange,
            start_ts: Option<u64>,
            end_ts: Option<u64>,
            limit: Option<u32>,
        ) -> Result<Vec<PortfolioDataPoint>> {
            let view_name = time_range.view_name();
            let limit = limit.unwrap_or(1000);
            let now = super::now_millis();

            let (start_ts, end_ts) = match (start_ts, end_ts) {
                (Some(s), Some(e)) => (s, e),
                (Some(s), None) => (s, now),
                (None, Some(e)) => {
                    let w = time_range.window_seconds();
                    let s = if w == i64::MAX { 0 } else { e.saturating_sub((w * 1000) as u64) };
                    (s, e)
                }
                (None, None) => {
                    let w = time_range.window_seconds();
                    let s = if w == i64::MAX { 0 } else { now.saturating_sub((w * 1000) as u64) };
                    (s, now)
                }
            };

            // For chain='all', aggregate across all chains with forward-fill
            if chain.is_none() || chain == Some("all") {
                return self
                    .get_portfolio_time_series_all_chains(
                        user_address,
                        &view_name,
                        start_ts,
                        end_ts,
                        limit,
                    )
                    .await;
            }

            let query = format!(
                r#"
                SELECT
                    user_address,
                    chain,
                    argMaxMerge(perps_state) as perps,
                    argMaxMerge(spots_state) as spots,
                    argMaxMerge(vaults_state) as vaults,
                    argMaxMerge(net_spots_deposit_state) as net_spots_deposit,
                    argMaxMerge(net_perps_deposit_state) as net_perps_deposit,
                    argMaxMerge(net_vaults_deposit_state) as net_vaults_deposit,
                    maxMerge(timestamp_millis_state) as timestamp_millis,
                    formatDateTime(interval_start, '%Y-%m-%dT%H:%M:%SZ') as interval_start_formatted
                FROM {view_name}
                WHERE user_address = ? AND chain = ?
                    AND toUnixTimestamp(interval_start) * 1000 >= ?
                    AND toUnixTimestamp(interval_start) * 1000 <= ?
                GROUP BY user_address, chain, interval_start
                ORDER BY interval_start ASC
                LIMIT ?
                "#
            );

            let points = self
                .client
                .query(&query)
                .bind(user_address.to_lowercase())
                .bind(chain.unwrap())
                .bind(start_ts)
                .bind(end_ts)
                .bind(limit)
                .fetch_all::<PortfolioDataPoint>()
                .await?;

            Ok(points)
        }

        /// Aggregate across all chains with forward-fill
        async fn get_portfolio_time_series_all_chains(
            &self,
            user_address: &str,
            view_name: &str,
            start_ts: u64,
            end_ts: u64,
            limit: u32,
        ) -> Result<Vec<PortfolioDataPoint>> {
            let query = format!(
                r#"
                WITH
                    base_data AS (
                        SELECT
                            interval_start, chain,
                            argMaxMerge(perps_state) as perps,
                            argMaxMerge(spots_state) as spots,
                            argMaxMerge(vaults_state) as vaults,
                            argMaxMerge(net_spots_deposit_state) as net_spots_deposit,
                            argMaxMerge(net_perps_deposit_state) as net_perps_deposit,
                            argMaxMerge(net_vaults_deposit_state) as net_vaults_deposit,
                            maxMerge(timestamp_millis_state) as timestamp_millis
                        FROM {view_name}
                        WHERE user_address = ? AND chain != 'all'
                            AND toUnixTimestamp(interval_start) * 1000 >= ?
                            AND toUnixTimestamp(interval_start) * 1000 <= ?
                        GROUP BY interval_start, chain
                    ),
                    chain_series AS (
                        SELECT
                            chain,
                            groupArray(interval_start) as intervals,
                            groupArray(perps) as perps_arr,
                            groupArray(spots) as spots_arr,
                            groupArray(vaults) as vaults_arr,
                            groupArray(net_spots_deposit) as net_spots_arr,
                            groupArray(net_perps_deposit) as net_perps_arr,
                            groupArray(net_vaults_deposit) as net_vaults_arr,
                            groupArray(timestamp_millis) as ts_arr
                        FROM (SELECT * FROM base_data ORDER BY chain, interval_start)
                        GROUP BY chain
                    ),
                    all_intervals AS (
                        SELECT DISTINCT interval_start FROM base_data ORDER BY interval_start
                    ),
                    forward_filled AS (
                        SELECT
                            ai.interval_start, cs.chain,
                            arrayElement(arrayFilter((v, t) -> t <= ai.interval_start, cs.perps_arr, cs.intervals), -1) as perps,
                            arrayElement(arrayFilter((v, t) -> t <= ai.interval_start, cs.spots_arr, cs.intervals), -1) as spots,
                            arrayElement(arrayFilter((v, t) -> t <= ai.interval_start, cs.vaults_arr, cs.intervals), -1) as vaults,
                            arrayElement(arrayFilter((v, t) -> t <= ai.interval_start, cs.net_spots_arr, cs.intervals), -1) as net_spots_deposit,
                            arrayElement(arrayFilter((v, t) -> t <= ai.interval_start, cs.net_perps_arr, cs.intervals), -1) as net_perps_deposit,
                            arrayElement(arrayFilter((v, t) -> t <= ai.interval_start, cs.net_vaults_arr, cs.intervals), -1) as net_vaults_deposit,
                            arrayElement(arrayFilter((v, t) -> t <= ai.interval_start, cs.ts_arr, cs.intervals), -1) as timestamp_millis
                        FROM all_intervals ai CROSS JOIN chain_series cs
                    )
                SELECT
                    ? as user_address,
                    'all' as chain,
                    coalesce(sum(perps), 0) as perps,
                    coalesce(sum(spots), 0) as spots,
                    coalesce(sum(vaults), 0) as vaults,
                    coalesce(sum(net_spots_deposit), 0) as net_spots_deposit,
                    coalesce(sum(net_perps_deposit), 0) as net_perps_deposit,
                    coalesce(sum(net_vaults_deposit), 0) as net_vaults_deposit,
                    max(timestamp_millis) as timestamp_millis,
                    formatDateTime(interval_start, '%Y-%m-%dT%H:%M:%SZ') as interval_start_formatted
                FROM forward_filled
                GROUP BY interval_start
                ORDER BY interval_start ASC
                LIMIT ?
                "#
            );

            let points = self
                .client
                .query(&query)
                .bind(user_address.to_lowercase())
                .bind(start_ts)
                .bind(end_ts)
                .bind(user_address.to_lowercase())
                .bind(limit)
                .fetch_all::<PortfolioDataPoint>()
                .await?;

            Ok(points)
        }

        /// Get the latest portfolio state for a user
        pub async fn get_latest_portfolio(
            &self,
            user_address: &str,
            chain: Option<&str>,
        ) -> Result<Option<Portfolio>> {
            // Aggregate across all chains
            if chain.is_none() || chain == Some("all") {
                let query = r#"
                    SELECT
                        user_address,
                        'all' as chain,
                        sum(perps) as perps,
                        sum(spots) as spots,
                        sum(vaults) as vaults,
                        sum(net_spots_deposit) as net_spots_deposit,
                        sum(net_perps_deposit) as net_perps_deposit,
                        sum(net_vaults_deposit) as net_vaults_deposit,
                        max(timestamp_millis) as timestamp_millis
                    FROM (
                        SELECT
                            user_address,
                            argMaxMerge(perps_state) as perps,
                            argMaxMerge(spots_state) as spots,
                            argMaxMerge(vaults_state) as vaults,
                            argMaxMerge(net_spots_deposit_state) as net_spots_deposit,
                            argMaxMerge(net_perps_deposit_state) as net_perps_deposit,
                            argMaxMerge(net_vaults_deposit_state) as net_vaults_deposit,
                            maxMerge(timestamp_millis_state) as timestamp_millis
                        FROM user_portfolio_latest
                        WHERE user_address = ?
                        GROUP BY user_address, chain
                    )
                    GROUP BY user_address
                "#;

                return self
                    .client
                    .query(query)
                    .bind(user_address.to_lowercase())
                    .fetch_optional::<Portfolio>()
                    .await
                    .map_err(Into::into);
            }

            let query = r#"
                SELECT
                    user_address,
                    chain,
                    argMaxMerge(perps_state) as perps,
                    argMaxMerge(spots_state) as spots,
                    argMaxMerge(vaults_state) as vaults,
                    argMaxMerge(net_spots_deposit_state) as net_spots_deposit,
                    argMaxMerge(net_perps_deposit_state) as net_perps_deposit,
                    argMaxMerge(net_vaults_deposit_state) as net_vaults_deposit,
                    maxMerge(timestamp_millis_state) as timestamp_millis
                FROM user_portfolio_latest
                WHERE user_address = ? AND chain = ?
                GROUP BY user_address, chain
            "#;

            self.client
                .query(query)
                .bind(user_address.to_lowercase())
                .bind(chain.unwrap())
                .fetch_optional::<Portfolio>()
                .await
                .map_err(Into::into)
        }

        /// Calculate max drawdown over a time range
        pub async fn get_max_drawdown(
            &self,
            user_address: &str,
            chain: Option<&str>,
            time_range: TimeRange,
            start_ts: Option<u64>,
            end_ts: Option<u64>,
        ) -> Result<Option<f64>> {
            let points = self
                .get_portfolio_time_series(user_address, chain, time_range, start_ts, end_ts, None)
                .await?;

            if points.len() < 2 {
                return Ok(points.first().map(|_| 0.0));
            }

            let mut max_drawdown = 0.0;
            let mut peak = points[0].total_value();

            for p in &points {
                let value = p.total_value();
                if value > peak {
                    peak = value;
                }
                if peak > 0.0 {
                    let drawdown = ((value - peak) / peak) * 100.0;
                    if drawdown < max_drawdown {
                        max_drawdown = drawdown;
                    }
                }
            }

            Ok(Some(max_drawdown))
        }
    }
}
