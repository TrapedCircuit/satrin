use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum PerpHolderSortBy {
    Ntl,
    Size,
    EntryPx,
    LiqPx,
    Funding,
}

impl PerpHolderSortBy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Ntl => "ntl",
            Self::Size => "size",
            Self::EntryPx => "entry_px",
            Self::LiqPx => "liq_px",
            Self::Funding => "funding",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerpHolderQuery {
    pub network: String,
    pub exchange: String,
    pub perp_id: String,
    pub sort_by: PerpHolderSortBy,
    pub sort_desc: bool,
    pub limit: i64,
    pub offset: i64,
}

impl PerpHolderQuery {
    pub fn new(network: String, exchange: String, perp_id: String) -> Self {
        Self {
            network,
            exchange,
            perp_id,
            sort_by: PerpHolderSortBy::Ntl,
            sort_desc: true,
            limit: 100,
            offset: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct RawPerpHolder {
    pub network: String,
    pub exchange: String,
    pub perp_id: String,
    pub user_addr: String,

    // ntl = size * mark_px
    // is_long = size > 0
    pub ntl: f64,
    pub size: f64,
    pub entry_px: f64,
    pub liq_px: Option<f64>,
    pub funding: f64,

    pub updated_at: i64,
}

impl RawPerpHolder {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        network: String,
        exchange: String,
        perp_id: String,
        user_addr: String,
        ntl: f64,
        size: f64,
        entry_px: f64,
        liq_px: Option<f64>,
        funding: f64,
        updated_at: i64,
    ) -> Self {
        Self {
            network,
            exchange,
            perp_id,
            user_addr,
            ntl,
            size,
            entry_px,
            liq_px,
            funding,
            updated_at,
        }
    }
}

#[cfg(feature = "datahub")]
pub mod pg_impl {
    use super::{PerpHolderQuery, PerpHolderSortBy, RawPerpHolder};
    use crate::datahub::{error::Result, postgres::PgHandle};
    use sqlx::{PgExecutor, Postgres, QueryBuilder};

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        pub async fn upsert_perp_holder(self, holder: &RawPerpHolder) -> Result<()> {
            sqlx::query!(
                r#"
                INSERT INTO perp_holder (network, exchange, perp_id, user_addr, ntl, size, entry_px, liq_px, funding, updated_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                ON CONFLICT (network, exchange, perp_id, user_addr) DO UPDATE SET
                    ntl = EXCLUDED.ntl,
                    size = EXCLUDED.size,
                    entry_px = EXCLUDED.entry_px,
                    liq_px = EXCLUDED.liq_px,
                    funding = EXCLUDED.funding,
                    updated_at = EXCLUDED.updated_at
                "#,
                holder.network,
                holder.exchange,
                holder.perp_id,
                holder.user_addr,
                holder.ntl,
                holder.size,
                holder.entry_px,
                holder.liq_px,
                holder.funding,
                holder.updated_at
            )
            .execute(self.executor)
            .await?;
            Ok(())
        }

        pub async fn upsert_perp_holders(
            self,
            holders: &[RawPerpHolder],
            chunk_size: Option<usize>,
        ) -> Result<()>
        where
            E: Copy,
        {
            if holders.is_empty() {
                return Ok(());
            }

            let chunk_size = chunk_size.unwrap_or(1000);

            for chunk in holders.chunks(chunk_size) {
                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                    "INSERT INTO perp_holder (network, exchange, perp_id, user_addr, ntl, size, entry_px, liq_px, funding, updated_at) ",
                );

                qb.push_values(chunk, |mut b, h| {
                    b.push_bind(&h.network)
                        .push_bind(&h.exchange)
                        .push_bind(&h.perp_id)
                        .push_bind(&h.user_addr)
                        .push_bind(h.ntl)
                        .push_bind(h.size)
                        .push_bind(h.entry_px)
                        .push_bind(h.liq_px)
                        .push_bind(h.funding)
                        .push_bind(h.updated_at);
                });

                qb.push(
                    " ON CONFLICT (network, exchange, perp_id, user_addr) DO UPDATE SET \
                    ntl = EXCLUDED.ntl, \
                    size = EXCLUDED.size, \
                    entry_px = EXCLUDED.entry_px, \
                    liq_px = EXCLUDED.liq_px, \
                    funding = EXCLUDED.funding, \
                    updated_at = EXCLUDED.updated_at",
                );

                qb.build().execute(self.executor).await?;
            }
            Ok(())
        }

        pub async fn get_perp_holders(self, query: &PerpHolderQuery) -> Result<Vec<RawPerpHolder>> {
            let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                "SELECT network, exchange, perp_id, user_addr, ntl, size, entry_px, liq_px, funding, updated_at \
                 FROM perp_holder WHERE network = ",
            );
            qb.push_bind(&query.network);
            qb.push(" AND exchange = ");
            qb.push_bind(&query.exchange);
            qb.push(" AND perp_id = ");
            qb.push_bind(&query.perp_id);

            // Add ORDER BY clause
            let sort_field = query.sort_by;
            let is_desc = query.sort_desc;
            qb.push(" ORDER BY ");
            qb.push(sort_field.as_str());
            qb.push(if is_desc { " DESC" } else { " ASC" });

            // Handle NULL values for liq_px sorting
            if matches!(sort_field, PerpHolderSortBy::LiqPx) {
                qb.push(" NULLS LAST");
            }

            // Add LIMIT clause
            qb.push(" LIMIT ");
            qb.push_bind(query.limit);

            // Add OFFSET clause
            qb.push(" OFFSET ");
            qb.push_bind(query.offset);

            let holders = qb.build_query_as::<RawPerpHolder>().fetch_all(self.executor).await?;
            Ok(holders)
        }

        pub async fn get_perp_holders_total_count(
            self,
            network: &str,
            exchange: &str,
            perp_id: &str,
        ) -> Result<i64> {
            let result = sqlx::query!(
                r#"
                SELECT COUNT(*) as count
                FROM perp_holder
                WHERE network = $1 AND exchange = $2 AND perp_id = $3
                "#,
                network,
                exchange,
                perp_id
            )
            .fetch_one(self.executor)
            .await?;
            Ok(result.count.unwrap_or(0))
        }
    }
}
