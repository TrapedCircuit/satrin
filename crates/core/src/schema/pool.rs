use serde::{Deserialize, Serialize};

use crate::types::{Exchange, Network, pool::Pool};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct RawPool {
    pub network: String,
    pub exchange: String,

    pub pool_id: String,
    pub base_id: String,
    pub base_symbol: String,
    pub quote_id: String,
    pub quote_symbol: String,

    pub created_at: Option<i64>,
    pub updated_at: Option<i64>,
    pub creator: Option<String>,

    pub additional_info: serde_json::Value,
}

impl<T: Pool> From<&T> for RawPool {
    fn from(pool: &T) -> Self {
        Self {
            network: pool.network().as_str().to_string(),
            exchange: pool.exchange().as_str().to_string(),
            pool_id: pool.pool_id().to_string(),
            base_id: pool.base_id().to_string(),
            base_symbol: pool.base_symbol(),
            quote_id: pool.quote_id().to_string(),
            quote_symbol: pool.quote_symbol(),
            created_at: pool.created_at(),
            updated_at: None,
            creator: pool.creator().map(|s| s.to_string()),
            additional_info: pool.additional_info().clone(),
        }
    }
}

#[cfg(feature = "datahub")]
pub mod pg_impl {
    use super::RawPool;
    use crate::datahub::{error::Result, postgres::PgHandle};
    use sqlx::{PgExecutor, Postgres, QueryBuilder};

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        pub async fn upsert_pool(self, pool: &RawPool) -> Result<()> {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64;

            sqlx::query!(
                r#"
                INSERT INTO pool (network, exchange, pool_id, base_id, base_symbol, quote_id, quote_symbol, created_at, updated_at, creator, additional_info)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
                ON CONFLICT (network, exchange, pool_id) DO UPDATE SET
                    base_id = EXCLUDED.base_id, base_symbol = EXCLUDED.base_symbol,
                    quote_id = EXCLUDED.quote_id, quote_symbol = EXCLUDED.quote_symbol,
                    updated_at = $9, creator = EXCLUDED.creator,
                    additional_info = EXCLUDED.additional_info
                "#,
                pool.network,
                pool.exchange,
                pool.pool_id,
                pool.base_id,
                pool.base_symbol,
                pool.quote_id,
                pool.quote_symbol,
                pool.created_at,
                now,
                pool.creator,
                pool.additional_info
            )
            .execute(self.executor)
            .await?;
            Ok(())
        }

        pub async fn upsert_pools(self, pools: &[RawPool], chunk_size: Option<usize>) -> Result<()>
        where
            E: Copy,
        {
            if pools.is_empty() {
                return Ok(());
            }

            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64;

            // PG has a limit of ~65535 parameters per query
            // 11 columns → 65535/11 ≈ 5957, use 5500 for safety
            let chunk_size = chunk_size.unwrap_or(5500);

            for chunk in pools.chunks(chunk_size) {
                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                    "INSERT INTO pool (network, exchange, pool_id, base_id, base_symbol, quote_id, quote_symbol, created_at, updated_at, creator, additional_info) ",
                );

                qb.push_values(chunk, |mut b, p| {
                    b.push_bind(&p.network)
                        .push_bind(&p.exchange)
                        .push_bind(&p.pool_id)
                        .push_bind(&p.base_id)
                        .push_bind(&p.base_symbol)
                        .push_bind(&p.quote_id)
                        .push_bind(&p.quote_symbol)
                        .push_bind(p.created_at)
                        .push_bind(now)
                        .push_bind(&p.creator)
                        .push_bind(&p.additional_info);
                });

                qb.push(
                    " ON CONFLICT (network, exchange, pool_id) DO UPDATE SET \
                    base_id = EXCLUDED.base_id, base_symbol = EXCLUDED.base_symbol, \
                    quote_id = EXCLUDED.quote_id, quote_symbol = EXCLUDED.quote_symbol, \
                    updated_at = EXCLUDED.updated_at, creator = EXCLUDED.creator, \
                    additional_info = EXCLUDED.additional_info",
                );

                qb.build().execute(self.executor).await?;
            }
            Ok(())
        }

        pub async fn get_pool(
            self,
            network: &str,
            exchange: &str,
            pool_id: &str,
        ) -> Result<Option<RawPool>> {
            let row = sqlx::query_as!(
                RawPool,
                r#"SELECT
                    network, exchange, pool_id,
                    base_id, base_symbol, quote_id, quote_symbol,
                    created_at, updated_at, creator, additional_info
                FROM pool WHERE network = $1 AND exchange = $2 AND pool_id = $3"#,
                network,
                exchange,
                pool_id
            )
            .fetch_optional(self.executor)
            .await?;

            Ok(row)
        }
    }
}

#[cfg(feature = "datahub")]
pub mod ch_impl {
    use super::RawPool;
    use crate::datahub::{clickhouse::ClickHouseClient, error::Result};
    use serde::Serialize;

    /// ClickHouse-specific row structure (uses String for JSON fields)
    #[derive(Debug, Clone, Serialize, clickhouse::Row)]
    struct PoolChRow {
        network: String,
        exchange: String,
        pool_id: String,
        base_id: String,
        base_symbol: String,
        quote_id: String,
        quote_symbol: String,
        created_at: Option<i64>,
        updated_at: Option<i64>,
        creator: Option<String>,
        additional_info: String,
    }

    impl From<&RawPool> for PoolChRow {
        fn from(p: &RawPool) -> Self {
            Self {
                network: p.network.clone(),
                exchange: p.exchange.clone(),
                pool_id: p.pool_id.clone(),
                base_id: p.base_id.clone(),
                base_symbol: p.base_symbol.clone(),
                quote_id: p.quote_id.clone(),
                quote_symbol: p.quote_symbol.clone(),
                created_at: p.created_at,
                updated_at: p.updated_at,
                creator: p.creator.clone(),
                additional_info: p.additional_info.to_string(),
            }
        }
    }

    impl ClickHouseClient {
        pub async fn upsert_pools(
            &self,
            pools: &[RawPool],
            chunk_size: Option<usize>,
        ) -> Result<()> {
            if pools.is_empty() {
                return Ok(());
            }

            const CHUNK_SIZE: usize = 100_000;
            let chunk_size = chunk_size.unwrap_or(CHUNK_SIZE);
            for chunk in pools.chunks(chunk_size) {
                let mut insert = self.client.insert::<PoolChRow>("pool").await?;
                for pool in chunk {
                    let ch_row = PoolChRow::from(pool);
                    insert.write(&ch_row).await?;
                }
                insert.end().await?;
            }
            Ok(())
        }
    }
}
