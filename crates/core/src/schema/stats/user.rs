use serde::{Deserialize, Serialize};

/// User activity statistics for a specific time bucket
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row))]
pub struct UserActivityStats {
    pub user_address: String,
    pub deposit_count: u64,
    pub deposit_volume: f64,
    pub withdraw_count: u64,
    pub withdraw_volume: f64,
    pub spot_trade_count: u64,
    pub spot_trade_volume: f64,
    pub perp_trade_count: u64,
    pub perp_trade_volume: f64,
}

/// Platform-wide activity statistics (aggregated across all users)
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row))]
pub struct PlatformActivityStats {
    pub deposit_count: u64,
    pub deposit_volume: f64,
    pub withdraw_count: u64,
    pub withdraw_volume: f64,
    pub spot_trade_count: u64,
    pub spot_trade_volume: f64,
    pub perp_trade_count: u64,
    pub perp_trade_volume: f64,
}

/// Time bucket for activity stats queries
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StatsBucket {
    Day1,  // 24h
    Day7,  // 7d
    Day30, // 30d
    Total, // all-time
}

impl StatsBucket {
    pub fn view_name(&self) -> &'static str {
        match self {
            Self::Day1 => "user_activity_stats_24h",
            Self::Day7 => "user_activity_stats_7d",
            Self::Day30 => "user_activity_stats_30d",
            Self::Total => "user_activity_stats_total",
        }
    }

    pub fn days(&self) -> Option<u32> {
        match self {
            Self::Day1 => Some(1),
            Self::Day7 => Some(7),
            Self::Day30 => Some(30),
            Self::Total => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Day1 => "24h",
            Self::Day7 => "7d",
            Self::Day30 => "30d",
            Self::Total => "total",
        }
    }
}

impl std::fmt::Display for StatsBucket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(feature = "datahub")]
pub mod ch_impl {
    use super::{PlatformActivityStats, StatsBucket, UserActivityStats};
    use crate::datahub::{clickhouse::ClickHouseClient, error::Result};

    impl ClickHouseClient {
        /// Get activity stats for a specific user and time bucket
        pub async fn get_user_activity_stats(
            &self,
            user_address: &str,
            bucket: StatsBucket,
        ) -> Result<UserActivityStats> {
            let query = format!(
                "SELECT
                    user_address,
                    sum(deposit_count) as deposit_count,
                    sum(deposit_volume) as deposit_volume,
                    sum(withdraw_count) as withdraw_count,
                    sum(withdraw_volume) as withdraw_volume,
                    sum(spot_trade_count) as spot_trade_count,
                    sum(spot_trade_volume) as spot_trade_volume,
                    sum(perp_trade_count) as perp_trade_count,
                    sum(perp_trade_volume) as perp_trade_volume
                FROM {}
                WHERE user_address = ?
                GROUP BY user_address",
                bucket.view_name()
            );

            let result: Option<UserActivityStats> =
                self.client.query(&query).bind(user_address).fetch_optional().await?;

            Ok(result.unwrap_or_else(|| UserActivityStats {
                user_address: user_address.to_string(),
                ..Default::default()
            }))
        }

        /// Get platform-wide activity stats for a specific time bucket
        pub async fn get_platform_activity_stats(
            &self,
            bucket: StatsBucket,
        ) -> Result<PlatformActivityStats> {
            let query = format!(
                "SELECT
                    sum(deposit_count) as deposit_count,
                    sum(deposit_volume) as deposit_volume,
                    sum(withdraw_count) as withdraw_count,
                    sum(withdraw_volume) as withdraw_volume,
                    sum(spot_trade_count) as spot_trade_count,
                    sum(spot_trade_volume) as spot_trade_volume,
                    sum(perp_trade_count) as perp_trade_count,
                    sum(perp_trade_volume) as perp_trade_volume
                FROM {}",
                bucket.view_name()
            );

            let result: Option<PlatformActivityStats> =
                self.client.query(&query).fetch_optional().await?;

            Ok(result.unwrap_or_default())
        }

        /// Get all stats for a user across all time buckets
        pub async fn get_user_activity_stats_all_buckets(
            &self,
            user_address: &str,
        ) -> Result<(UserActivityStats, UserActivityStats, UserActivityStats, UserActivityStats)>
        {
            let (day1, day7, day30, total) = tokio::try_join!(
                self.get_user_activity_stats(user_address, StatsBucket::Day1),
                self.get_user_activity_stats(user_address, StatsBucket::Day7),
                self.get_user_activity_stats(user_address, StatsBucket::Day30),
                self.get_user_activity_stats(user_address, StatsBucket::Total),
            )?;
            Ok((day1, day7, day30, total))
        }

        /// Get all platform stats across all time buckets
        pub async fn get_platform_activity_stats_all_buckets(
            &self,
        ) -> Result<(
            PlatformActivityStats,
            PlatformActivityStats,
            PlatformActivityStats,
            PlatformActivityStats,
        )> {
            let (day1, day7, day30, total) = tokio::try_join!(
                self.get_platform_activity_stats(StatsBucket::Day1),
                self.get_platform_activity_stats(StatsBucket::Day7),
                self.get_platform_activity_stats(StatsBucket::Day30),
                self.get_platform_activity_stats(StatsBucket::Total),
            )?;
            Ok((day1, day7, day30, total))
        }
    }
}

#[cfg(feature = "datahub")]
pub mod redis_impl {
    use crate::datahub::{error::Result, redis::RedisClient};
    use redis::AsyncCommands;

    pub const DASHBOARD_KEY_PREFIX: &str = "dashboard";

    pub fn construct_dashboard_key(key: &str) -> String {
        format!("{}:{}", DASHBOARD_KEY_PREFIX, key)
    }

    impl RedisClient {
        pub async fn set_dashboard(&self, key: &str, value: &str, ttl: Option<u64>) -> Result<()> {
            let key = construct_dashboard_key(key);
            if let Some(ttl) = ttl {
                let _: () = self.get_connection().set_ex(&key, value, ttl).await?;
            } else {
                let _: () = self.get_connection().set(&key, value).await?;
            }

            Ok(())
        }

        pub async fn get_dashboard(&self, key: &str) -> Result<Option<String>> {
            let key = construct_dashboard_key(key);
            let value: Option<String> = self.get_connection().get(&key).await?;
            Ok(value)
        }
    }
}
