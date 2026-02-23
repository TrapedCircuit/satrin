use serde::{Deserialize, Serialize};

use crate::types::{Exchange, Network, perp::Perp};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct RawPerp {
    pub network: String,
    pub exchange: String,

    pub pool_id: String,
    pub base_id: String,
    pub base_symbol: String,
    pub quote_id: String,
    pub quote_symbol: String,
    pub sz_decimals: i16,

    pub max_leverage: i64,
    pub only_isolated: Option<bool>,
    pub funding_interval: Option<String>,

    pub created_at: Option<i64>,
    pub updated_at: Option<i64>,
    pub creator: Option<String>,

    pub additional_info: serde_json::Value,
}

impl<T: Perp> From<&T> for RawPerp {
    fn from(pair: &T) -> Self {
        Self {
            network: pair.network().as_str().to_string(),
            exchange: pair.exchange().as_str().to_string(),
            pool_id: pair.pool_id().to_string(),
            base_id: pair.base_id().to_string(),
            base_symbol: pair.base_symbol(),
            quote_id: pair.quote_id().to_string(),
            quote_symbol: pair.quote_symbol(),
            max_leverage: pair.max_leverage(),
            only_isolated: pair.only_isolated(),
            funding_interval: pair.funding_interval().map(|tf| tf.as_str().to_string()),
            sz_decimals: pair.sz_decimals(),
            created_at: pair.created_at(),
            updated_at: None,
            creator: pair.creator().map(|s| s.to_string()),
            additional_info: pair.additional_info().clone(),
        }
    }
}

#[cfg(feature = "datahub")]
pub mod pg_impl {
    use super::RawPerp;
    use crate::datahub::{error::Result, postgres::PgHandle};
    use sqlx::{PgExecutor, Postgres, QueryBuilder};

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        pub async fn upsert_perp_pair(self, pair: &RawPerp) -> Result<()> {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64;

            sqlx::query!(
                r#"
                INSERT INTO perp (network, exchange, pool_id, base_id, base_symbol, quote_id, quote_symbol, max_leverage, only_isolated, funding_interval, sz_decimals, created_at, updated_at, creator, additional_info)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
                ON CONFLICT (network, exchange, pool_id) DO UPDATE SET
                    base_id = EXCLUDED.base_id, base_symbol = EXCLUDED.base_symbol,
                    quote_id = EXCLUDED.quote_id, quote_symbol = EXCLUDED.quote_symbol,
                    max_leverage = EXCLUDED.max_leverage, only_isolated = EXCLUDED.only_isolated,
                    funding_interval = EXCLUDED.funding_interval, sz_decimals = EXCLUDED.sz_decimals,
                    updated_at = $13, creator = EXCLUDED.creator,
                    additional_info = EXCLUDED.additional_info
                "#,
                pair.network,
                pair.exchange,
                pair.pool_id,
                pair.base_id,
                pair.base_symbol,
                pair.quote_id,
                pair.quote_symbol,
                pair.max_leverage,
                pair.only_isolated,
                pair.funding_interval,
                pair.sz_decimals,
                pair.created_at,
                now,
                pair.creator,
                pair.additional_info
            )
            .execute(self.executor)
            .await?;
            Ok(())
        }

        pub async fn upsert_perp_pairs(
            self,
            pairs: &[RawPerp],
            chunk_size: Option<usize>,
        ) -> Result<()>
        where
            E: Copy,
        {
            if pairs.is_empty() {
                return Ok(());
            }

            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64;

            // PG has a limit of ~65535 parameters per query
            // 15 columns → 65535/15 ≈ 4369, use 4000 for safety
            let chunk_size = chunk_size.unwrap_or(4000);

            for chunk in pairs.chunks(chunk_size) {
                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                    "INSERT INTO perp (network, exchange, pool_id, base_id, base_symbol, quote_id, quote_symbol, max_leverage, only_isolated, funding_interval, sz_decimals, created_at, updated_at, creator, additional_info) ",
                );

                qb.push_values(chunk, |mut b, p| {
                    b.push_bind(&p.network)
                        .push_bind(&p.exchange)
                        .push_bind(&p.pool_id)
                        .push_bind(&p.base_id)
                        .push_bind(&p.base_symbol)
                        .push_bind(&p.quote_id)
                        .push_bind(&p.quote_symbol)
                        .push_bind(p.max_leverage)
                        .push_bind(p.only_isolated)
                        .push_bind(&p.funding_interval)
                        .push_bind(p.sz_decimals)
                        .push_bind(p.created_at)
                        .push_bind(now)
                        .push_bind(&p.creator)
                        .push_bind(&p.additional_info);
                });

                qb.push(
                    " ON CONFLICT (network, exchange, pool_id) DO UPDATE SET \
                    base_id = EXCLUDED.base_id, base_symbol = EXCLUDED.base_symbol, \
                    quote_id = EXCLUDED.quote_id, quote_symbol = EXCLUDED.quote_symbol, \
                    max_leverage = EXCLUDED.max_leverage, only_isolated = EXCLUDED.only_isolated, \
                    funding_interval = EXCLUDED.funding_interval, sz_decimals = EXCLUDED.sz_decimals, \
                    updated_at = EXCLUDED.updated_at, creator = EXCLUDED.creator, \
                    additional_info = EXCLUDED.additional_info",
                );

                qb.build().execute(self.executor).await?;
            }
            Ok(())
        }

        pub async fn get_perp_pair(self, network: &str, pool_id: &str) -> Result<Option<RawPerp>> {
            let pair = sqlx::query_as!(
                RawPerp,
                r#"SELECT
                    network, exchange, pool_id,
                    base_id, base_symbol, quote_id, quote_symbol,
                    max_leverage, only_isolated, funding_interval, sz_decimals,
                    created_at, updated_at, creator, additional_info
                FROM perp WHERE network = $1 AND pool_id = $2"#,
                network,
                pool_id
            )
            .fetch_optional(self.executor)
            .await?;

            Ok(pair)
        }

        /// Update image_url for a perp asset in the perp_asset table
        pub async fn update_perp_asset_image_url(
            self,
            network: &str,
            asset_id: &str,
            image_url: &str,
        ) -> Result<()> {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64;

            sqlx::query!(
                r#"
                UPDATE perp_asset
                SET image_url = $3, updated_at = $4
                WHERE network = $1 AND asset_id = $2
                "#,
                network,
                asset_id,
                image_url,
                now
            )
            .execute(self.executor)
            .await?;
            Ok(())
        }
    }
}

#[cfg(feature = "datahub")]
pub mod ch_impl {
    use super::RawPerp;
    use crate::datahub::{clickhouse::ClickHouseClient, error::Result};
    use serde::Serialize;

    /// ClickHouse-specific row structure (uses String for JSON fields)
    #[derive(Debug, Clone, Serialize, clickhouse::Row)]
    struct PerpChRow {
        network: String,
        exchange: String,
        pool_id: String,
        base_id: String,
        base_symbol: String,
        quote_id: String,
        quote_symbol: String,
        sz_decimals: u8,
        max_leverage: u64,
        only_isolated: Option<bool>,
        funding_interval: Option<String>,
        created_at: Option<i64>,
        updated_at: Option<i64>,
        creator: Option<String>,
        additional_info: String,
    }

    impl From<&RawPerp> for PerpChRow {
        fn from(p: &RawPerp) -> Self {
            Self {
                network: p.network.clone(),
                exchange: p.exchange.clone(),
                pool_id: p.pool_id.clone(),
                base_id: p.base_id.clone(),
                base_symbol: p.base_symbol.clone(),
                quote_id: p.quote_id.clone(),
                quote_symbol: p.quote_symbol.clone(),
                sz_decimals: p.sz_decimals as u8,
                max_leverage: p.max_leverage as u64,
                only_isolated: p.only_isolated,
                funding_interval: p.funding_interval.clone(),
                created_at: p.created_at,
                updated_at: p.updated_at,
                creator: p.creator.clone(),
                additional_info: p.additional_info.to_string(),
            }
        }
    }

    impl ClickHouseClient {
        pub async fn upsert_perp_pairs(
            &self,
            pairs: &[RawPerp],
            chunk_size: Option<usize>,
        ) -> Result<()> {
            if pairs.is_empty() {
                return Ok(());
            }

            const CHUNK_SIZE: usize = 100_000;
            let chunk_size = chunk_size.unwrap_or(CHUNK_SIZE);
            for chunk in pairs.chunks(chunk_size) {
                let mut insert = self.client.insert::<PerpChRow>("perp").await?;
                for pair in chunk {
                    let ch_row = PerpChRow::from(pair);
                    insert.write(&ch_row).await?;
                }
                insert.end().await?;
            }
            Ok(())
        }
    }
}
