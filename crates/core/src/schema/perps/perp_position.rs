use bigdecimal::BigDecimal;
use serde::{Deserialize, Serialize};

use crate::types::{
    Exchange, Network,
    perp::{MarginMode, PerpPosition},
};

#[cfg(feature = "datahub")]
use bigdecimal::ToPrimitive;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct RawPerpPosition {
    pub network: String,
    pub exchange: String,
    pub perp_id: String,
    pub user_address: String,

    pub base: String,
    pub quote: String,

    // ntl = size * mark_px
    // is_long = size > 0
    pub size: BigDecimal,
    pub leverage: Option<i16>,
    pub margin_mode: String,
    pub entry_px: BigDecimal,
    pub liq_px: Option<BigDecimal>,
    pub funding: Option<BigDecimal>,

    pub updated_at: i64,
}

impl RawPerpPosition {
    #[allow(clippy::too_many_arguments)]
    pub fn new<N: Network, E: Exchange<Network = N>>(
        perp_id: &str,
        user_address: &str,
        base: &str,
        quote: &str,
        size: BigDecimal,
        entry_px: BigDecimal,
        leverage: Option<i16>,
        margin_mode: MarginMode,
        liq_px: Option<BigDecimal>,
        funding: Option<BigDecimal>,
        updated_at: i64,
    ) -> Self {
        Self {
            network: N::CHAIN_NAME.to_string(),
            exchange: E::EXCHANGE_NAME.to_string(),
            perp_id: perp_id.to_string(),
            user_address: user_address.to_string(),
            base: base.to_string(),
            quote: quote.to_string(),
            size,
            entry_px,
            leverage,
            margin_mode: margin_mode.to_string(),
            liq_px,
            funding,
            updated_at,
        }
    }
}

impl<P: PerpPosition> From<&P> for RawPerpPosition {
    fn from(position: &P) -> Self {
        Self {
            network: position.network().as_str().to_string(),
            exchange: position.exchange().as_str().to_string(),
            perp_id: position.perp_id().to_string(),
            user_address: position.user().to_string(),
            base: position.base().to_string(),
            quote: position.quote().to_string(),
            size: position.size(),
            leverage: position.leverage().map(|l| l as i16),
            margin_mode: position.margin_mode().to_string(),
            entry_px: position.entry_px(),
            liq_px: position.liq_px(),
            funding: position.funding(),
            updated_at: position.updated_at(),
        }
    }
}

#[cfg(feature = "datahub")]
pub mod pg_impl {
    use super::RawPerpPosition;
    use crate::datahub::{error::Result, postgres::PgHandle};
    use sqlx::{PgExecutor, Postgres, QueryBuilder};

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        pub async fn upsert_perp_position(self, position: &RawPerpPosition) -> Result<()> {
            sqlx::query!(
                r#"
                INSERT INTO perp_position (network, exchange, perp_id, user_address, base, quote, size, entry_px, leverage, margin_mode, liq_px, funding, updated_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                ON CONFLICT (network, exchange, perp_id, user_address) DO UPDATE SET
                    base = EXCLUDED.base,
                    quote = EXCLUDED.quote,
                    size = EXCLUDED.size,
                    entry_px = EXCLUDED.entry_px,
                    leverage = EXCLUDED.leverage,
                    margin_mode = EXCLUDED.margin_mode,
                    liq_px = EXCLUDED.liq_px,
                    funding = EXCLUDED.funding,
                    updated_at = EXCLUDED.updated_at
                "#,
                position.network,
                position.exchange,
                position.perp_id,
                position.user_address,
                position.base,
                position.quote,
                position.size,
                position.entry_px,
                position.leverage,
                position.margin_mode,
                position.liq_px,
                position.funding,
                position.updated_at
            )
            .execute(self.executor)
            .await?;
            Ok(())
        }

        pub async fn get_perp_position_leverage(
            self,
            network: &str,
            exchange: &str,
            perp_id: &str,
            user_address: &str,
        ) -> Result<Option<u8>> {
            let leverage = sqlx::query_scalar!(
                r#"
                SELECT leverage FROM perp_position
                WHERE network = $1 AND exchange = $2 AND perp_id = $3 AND user_address = $4
                "#,
                network,
                exchange,
                perp_id,
                user_address
            )
            .fetch_optional(self.executor)
            .await?
            .flatten();
            Ok(leverage.map(|l| l as u8))
        }

        pub async fn upsert_perp_positions(
            self,
            positions: &[RawPerpPosition],
            chunk_size: Option<usize>,
        ) -> Result<()>
        where
            E: Copy,
        {
            if positions.is_empty() {
                return Ok(());
            }

            // PG has a limit of ~65535 parameters per query
            // 13 columns → 65535/13 ≈ 5041, use 4000 for safety
            let chunk_size = chunk_size.unwrap_or(4000);

            for chunk in positions.chunks(chunk_size) {
                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                    "INSERT INTO perp_position (network, exchange, perp_id, user_address, base, quote, size, entry_px, leverage, margin_mode, liq_px, funding, updated_at) ",
                );

                qb.push_values(chunk, |mut b, p| {
                    b.push_bind(&p.network)
                        .push_bind(&p.exchange)
                        .push_bind(&p.perp_id)
                        .push_bind(&p.user_address)
                        .push_bind(&p.base)
                        .push_bind(&p.quote)
                        .push_bind(&p.size)
                        .push_bind(&p.entry_px)
                        .push_bind(p.leverage)
                        .push_bind(&p.margin_mode)
                        .push_bind(&p.liq_px)
                        .push_bind(&p.funding)
                        .push_bind(p.updated_at);
                });

                qb.push(
                    " ON CONFLICT (network, exchange, perp_id, user_address) DO UPDATE SET \
                    base = EXCLUDED.base, \
                    quote = EXCLUDED.quote, \
                    size = EXCLUDED.size, \
                    entry_px = EXCLUDED.entry_px, \
                    leverage = EXCLUDED.leverage, \
                    margin_mode = EXCLUDED.margin_mode, \
                    liq_px = EXCLUDED.liq_px, \
                    funding = EXCLUDED.funding, \
                    updated_at = EXCLUDED.updated_at",
                );

                qb.build().execute(self.executor).await?;
            }
            Ok(())
        }

        pub async fn get_perp_position(
            self,
            network: &str,
            exchange: &str,
            perp_id: &str,
            user_address: &str,
        ) -> Result<Option<RawPerpPosition>> {
            let position = sqlx::query_as!(
                RawPerpPosition,
                r#"
                SELECT network, exchange, perp_id, user_address, base, quote, size, entry_px, leverage, margin_mode, liq_px, funding, updated_at
                FROM perp_position
                WHERE network = $1 AND exchange = $2 AND perp_id = $3 AND user_address = $4
                "#,
                network,
                exchange,
                perp_id,
                user_address
            )
            .fetch_optional(self.executor)
            .await?;
            Ok(position)
        }

        pub async fn get_perp_positions_by_user(
            self,
            network: &str,
            exchange: &str,
            user_address: &str,
        ) -> Result<Vec<RawPerpPosition>> {
            let positions = sqlx::query_as!(
                RawPerpPosition,
                r#"
                SELECT network, exchange, perp_id, user_address, base, quote, size, entry_px, leverage, margin_mode, liq_px, funding, updated_at
                FROM perp_position
                WHERE network = $1 AND exchange = $2 AND user_address = $3
                ORDER BY updated_at DESC
                "#,
                network,
                exchange,
                user_address
            )
            .fetch_all(self.executor)
            .await?;
            Ok(positions)
        }

        pub async fn get_perp_positions_by_perp(
            self,
            network: &str,
            exchange: &str,
            perp_id: &str,
        ) -> Result<Vec<RawPerpPosition>> {
            let positions = sqlx::query_as!(
                RawPerpPosition,
                r#"
                SELECT network, exchange, perp_id, user_address, base, quote, size, entry_px, leverage, margin_mode, liq_px, funding, updated_at
                FROM perp_position
                WHERE network = $1 AND exchange = $2 AND perp_id = $3
                ORDER BY updated_at DESC
                "#,
                network,
                exchange,
                perp_id
            )
            .fetch_all(self.executor)
            .await?;
            Ok(positions)
        }

        pub async fn delete_perp_position(
            self,
            network: &str,
            exchange: &str,
            perp_id: &str,
            user_address: &str,
        ) -> Result<bool> {
            let result = sqlx::query!(
                r#"
                DELETE FROM perp_position
                WHERE network = $1 AND exchange = $2 AND perp_id = $3 AND user_address = $4
                "#,
                network,
                exchange,
                perp_id,
                user_address
            )
            .execute(self.executor)
            .await?;
            Ok(result.rows_affected() > 0)
        }
    }
}

/// redis storage for perp top users' positions
#[cfg(feature = "datahub")]
pub mod redis_impl {
    use std::collections::HashMap;

    use redis::AsyncCommands;

    use crate::datahub::{
        error::Result,
        redis::{RedisClient, RedisValue, parse::*},
    };

    pub struct PerpTopUserState {
        pub network: String,
        pub exchange: String,
        pub perp_id: String,
        pub user_address: String,
        pub ntl: f64,
        pub entry_px: f64,
        pub liq_px: Option<f64>,
        pub size: f64,
        pub funding: Option<f64>,
        pub updated_at: i64,
    }

    const PERP_TOP_USER_KEY_PREFIX: &str = "perp_top_user_v2:";
    const PERP_TOP_USER_IDS_KEY_PREFIX: &str = "perp_top_user_v2_ids:";

    // Human-readable constants for short field names
    const FIELD_NETWORK: &str = "n";
    const FIELD_EXCHANGE: &str = "e";
    const FIELD_PERP_ID: &str = "p";
    const FIELD_USER_ADDR: &str = "ua";
    const FIELD_NTL: &str = "ntl";
    const FIELD_ENTRY_PX: &str = "epx";
    const FIELD_LIQ_PX: &str = "lpx";
    const FIELD_SIGNED_SIZE: &str = "sz";
    const FIELD_FUNDING: &str = "fnd";
    const FIELD_UPDATE_TIMESTAMP: &str = "ut";

    // perp_top_user:$perp:$user
    fn user_key(perp_id: &str, user_addr: &str) -> String {
        format!("{}{}:{}", PERP_TOP_USER_KEY_PREFIX, perp_id, user_addr)
    }

    fn user_ids_key(perp_id: &str) -> String {
        format!("{}{}", PERP_TOP_USER_IDS_KEY_PREFIX, perp_id)
    }

    fn perp_top_user_to_hash(perp_top_user: &PerpTopUserState) -> Vec<(&'static str, RedisValue)> {
        let mut hash_data = vec![
            (FIELD_NETWORK, RedisValue::String(perp_top_user.network.clone())),
            (FIELD_EXCHANGE, RedisValue::String(perp_top_user.exchange.clone())),
            (FIELD_PERP_ID, RedisValue::String(perp_top_user.perp_id.clone())),
            (FIELD_USER_ADDR, RedisValue::String(perp_top_user.user_address.clone())),
            (FIELD_NTL, RedisValue::Float64(perp_top_user.ntl)),
            (FIELD_ENTRY_PX, RedisValue::Float64(perp_top_user.entry_px)),
            (FIELD_SIGNED_SIZE, RedisValue::Float64(perp_top_user.size)),
            (FIELD_UPDATE_TIMESTAMP, RedisValue::Int64(perp_top_user.updated_at)),
        ];

        if let Some(funding) = perp_top_user.funding {
            hash_data.push((FIELD_FUNDING, RedisValue::Float64(funding)));
        }

        if let Some(liq_px) = perp_top_user.liq_px {
            hash_data.push((FIELD_LIQ_PX, RedisValue::Float64(liq_px)));
        }

        hash_data
    }

    fn hash_to_perp_top_user(hash_data: &HashMap<String, String>) -> Result<PerpTopUserState> {
        let network = parse_string_from_map(hash_data, FIELD_NETWORK)?;
        let exchange = parse_string_from_map(hash_data, FIELD_EXCHANGE)?;
        let perp_id = parse_string_from_map(hash_data, FIELD_PERP_ID)?;
        let user_address = parse_string_from_map(hash_data, FIELD_USER_ADDR)?;
        let ntl = parse_f64_from_map(hash_data, FIELD_NTL)?;
        let size = parse_f64_from_map(hash_data, FIELD_SIGNED_SIZE)?;
        let entry_px = parse_f64_from_map(hash_data, FIELD_ENTRY_PX)?;
        let liq_px = parse_f64_from_map(hash_data, FIELD_LIQ_PX).ok();
        let funding = parse_f64_from_map(hash_data, FIELD_FUNDING).ok();
        let updated_at = parse_i64_from_map(hash_data, FIELD_UPDATE_TIMESTAMP)?;

        Ok(PerpTopUserState {
            network,
            exchange,
            perp_id,
            user_address,
            ntl,
            size,
            entry_px,
            liq_px,
            funding,
            updated_at,
        })
    }

    impl RedisClient {
        pub async fn set_perp_top_user_ids(
            &self,
            perp_id: &str,
            ids: &[impl AsRef<str>],
        ) -> Result<()> {
            let key = user_ids_key(perp_id);
            let mut conn = self.get_connection();

            let ids = ids.iter().map(|v| v.as_ref()).collect::<Vec<_>>();
            let json = serde_json::to_string(&ids).map_err(|e| anyhow::anyhow!(e))?;
            let _: () = conn.set(&key, json).await?;

            Ok(())
        }

        pub async fn get_perp_top_user_ids(&self, perp_id: &str) -> Result<Vec<String>> {
            let key = user_ids_key(perp_id);
            let mut conn = self.get_connection();

            let json: String = conn.get(&key).await?;
            let ids: Vec<String> = serde_json::from_str(&json).map_err(|e| anyhow::anyhow!(e))?;

            Ok(ids)
        }

        pub async fn set_perp_top_user(&self, user_state: &PerpTopUserState) -> Result<()> {
            let key = user_key(&user_state.perp_id, &user_state.user_address);
            let hash_data = perp_top_user_to_hash(user_state);
            let _: () = self.get_connection().hset_multiple(&key, &hash_data).await?;
            Ok(())
        }

        pub async fn get_perp_top_users(&self, perp_id: &str) -> Result<Vec<PerpTopUserState>> {
            let key = user_ids_key(perp_id);
            let mut conn = self.get_connection();

            let json: String = conn.get(&key).await?;
            let ids: Vec<String> = serde_json::from_str(&json).map_err(|e| anyhow::anyhow!(e))?;

            let mut pipe = redis::pipe();
            for id in ids {
                let key = user_key(perp_id, &id);
                pipe.hgetall(&key);
            }

            let results: Vec<HashMap<String, String>> = pipe.query_async(&mut conn).await?;
            let mut vs = Vec::with_capacity(results.len());
            for hash_data in results {
                if !hash_data.is_empty() {
                    let v = hash_to_perp_top_user(&hash_data)?;
                    vs.push(v);
                }
            }

            Ok(vs)
        }
    }
}

/// ClickHouse snapshot for perp_user_position_snapshot table
#[cfg(feature = "datahub")]
#[derive(Debug, Clone, Serialize, Deserialize, clickhouse::Row)]
pub struct PerpUserPositionSnapshot {
    pub updated_at: u32, // Unix timestamp (ClickHouse DateTime)
    pub network: String,
    pub exchange: String,
    pub user_address: String,
    pub perp_id: String,
    pub base: String,
    pub quote: String,
    pub ntl: f64,
    pub size: f64, // negative = short, positive = long
    pub entry_px: f64,
    pub mark_px: f64,
    pub funding: f64,
    pub upnl: f64,
    pub liq_px: Option<f64>,
}

#[cfg(feature = "datahub")]
impl PerpUserPositionSnapshot {
    /// Convert from RawPerpPosition to ClickHouse snapshot format
    /// mark_px and upnl need to be provided externally
    pub fn from_raw(position: &RawPerpPosition, mark_px: f64, upnl: f64) -> Option<Self> {
        let ntl = position.size.to_f64()? * mark_px;

        Some(Self {
            updated_at: position.updated_at as u32,
            network: position.network.clone(),
            exchange: position.exchange.clone(),
            user_address: position.user_address.clone(),
            perp_id: position.perp_id.clone(),
            base: position.base.clone(),
            quote: position.quote.clone(),
            ntl,
            size: position.size.to_f64()?,
            entry_px: position.entry_px.to_f64()?,
            mark_px,
            funding: position.funding.as_ref().and_then(|f| f.to_f64()).unwrap_or(0.0),
            upnl,
            liq_px: position.liq_px.as_ref().and_then(|p| p.to_f64()),
        })
    }
}

#[cfg(feature = "datahub")]
pub mod ch_impl {
    use super::PerpUserPositionSnapshot;
    use crate::datahub::{clickhouse::ClickHouseClient, error::Result};

    impl ClickHouseClient {
        /// Insert perp user position snapshots into ClickHouse
        /// Uses ReplacingMergeTree - newer records will replace older ones automatically
        pub async fn insert_perp_position_snapshots(
            &self,
            snapshots: &[PerpUserPositionSnapshot],
            chunk_size: Option<usize>,
        ) -> Result<()> {
            if snapshots.is_empty() {
                return Ok(());
            }

            let chunk_size = chunk_size.unwrap_or(4000);

            for chunk in snapshots.chunks(chunk_size) {
                let mut insert = self
                    .client
                    .insert::<PerpUserPositionSnapshot>("perp_user_position_snapshot")
                    .await?;

                for snapshot in chunk {
                    insert.write(snapshot).await?;
                }

                insert.end().await?;
            }

            Ok(())
        }

        /// Convenience method to insert a single position snapshot
        pub async fn insert_perp_position_snapshot(
            &self,
            snapshot: &PerpUserPositionSnapshot,
        ) -> Result<()> {
            self.insert_perp_position_snapshots(std::slice::from_ref(snapshot), None).await
        }
    }
}

#[cfg(test)]
#[cfg(feature = "datahub")]
mod tests {
    use super::*;
    use crate::datahub::clickhouse::ClickHouseClient;

    async fn setup_test_db() -> ClickHouseClient {
        let client = ClickHouseClient::new(
            &std::env::var("CLICKHOUSE_URL").unwrap_or_else(|_| "http://localhost:8123".into()),
            &std::env::var("CLICKHOUSE_USER").unwrap_or_else(|_| "default".into()),
            &std::env::var("CLICKHOUSE_PASSWORD").unwrap_or_else(|_| "default".into()),
            "test_perp_position",
        );
        client.migrator().run().await.unwrap();
        client
    }

    #[tokio::test]
    async fn test_insert_perp_position_snapshot() {
        dotenv::dotenv().ok();
        crate::tracing::setup_tracing();
        let client = setup_test_db().await;
        let now = chrono::Utc::now().timestamp() as u32;
        let s1 = PerpUserPositionSnapshot {
            updated_at: now,
            network: "hypercore".to_string(),
            exchange: "hyperliquid".to_string(),
            user_address: "0x1234".to_string(),
            perp_id: "BTC".to_string(),
            base: "BTC".to_string(),
            quote: "".to_string(),
            ntl: 87.3,
            size: 42.6,
            entry_px: 63500.25,
            mark_px: 64200.80,
            funding: 3.7,
            upnl: 29.8,
            liq_px: Some(58900.50),
        };
        let s2 = PerpUserPositionSnapshot {
            updated_at: now,
            network: "hypercore".to_string(),
            exchange: "hyperliquid".to_string(),
            user_address: "0x1234".to_string(),
            perp_id: "xyz:BTC".to_string(),
            base: "BTC".to_string(),
            quote: "".to_string(),
            ntl: 73.2,
            size: -38.5,
            entry_px: 64800.75,
            mark_px: 63950.20,
            funding: 2.1,
            upnl: -32.7,
            liq_px: None,
        };
        client.insert_perp_position_snapshots(&[s1, s2], None).await.unwrap();
    }
}
