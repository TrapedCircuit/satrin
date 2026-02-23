use bigdecimal::BigDecimal;
use serde::{Deserialize, Serialize};

use crate::types::{Network, position::Position};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct RawPosition {
    pub network: String,
    pub token_id: String,
    pub user_address: String,

    pub size: BigDecimal,
    pub entry_px: BigDecimal,

    pub updated_at: i64,
}

impl<P: Position> From<&P> for RawPosition {
    fn from(position: &P) -> Self {
        Self {
            network: position.network().as_str().to_string(),
            token_id: position.token_id().to_string(),
            user_address: position.user().to_string(),
            size: position.size(),
            entry_px: position.entry_px(),
            updated_at: position.updated_at(),
        }
    }
}

#[cfg(feature = "datahub")]
pub mod pg_impl {
    use super::RawPosition;
    use crate::datahub::{error::Result, postgres::PgHandle};
    use sqlx::{PgExecutor, Postgres, QueryBuilder};

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        pub async fn upsert_position(self, position: &RawPosition) -> Result<()> {
            sqlx::query!(
                r#"
                INSERT INTO position (network, token_id, user_address, size, entry_px, updated_at)
                VALUES ($1, $2, $3, $4, $5, $6)
                ON CONFLICT (network, token_id, user_address) DO UPDATE SET
                    size = EXCLUDED.size,
                    entry_px = EXCLUDED.entry_px,
                    updated_at = EXCLUDED.updated_at
                "#,
                position.network,
                position.token_id,
                position.user_address,
                position.size,
                position.entry_px,
                position.updated_at
            )
            .execute(self.executor)
            .await?;
            Ok(())
        }

        pub async fn upsert_positions(
            self,
            positions: &[RawPosition],
            chunk_size: Option<usize>,
        ) -> Result<()>
        where
            E: Copy,
        {
            if positions.is_empty() {
                return Ok(());
            }

            // PG has a limit of ~65535 parameters per query
            // 6 columns → 65535/6 ≈ 10922, use 10000 for safety
            let chunk_size = chunk_size.unwrap_or(10000);

            for chunk in positions.chunks(chunk_size) {
                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                    "INSERT INTO position (network, token_id, user_address, size, entry_px, updated_at) ",
                );

                qb.push_values(chunk, |mut b, p| {
                    b.push_bind(&p.network)
                        .push_bind(&p.token_id)
                        .push_bind(&p.user_address)
                        .push_bind(&p.size)
                        .push_bind(&p.entry_px)
                        .push_bind(p.updated_at);
                });

                qb.push(
                    " ON CONFLICT (network, token_id, user_address) DO UPDATE SET \
                    size = EXCLUDED.size, \
                    entry_px = EXCLUDED.entry_px, \
                    updated_at = EXCLUDED.updated_at",
                );

                qb.build().execute(self.executor).await?;
            }
            Ok(())
        }

        pub async fn get_position(
            self,
            network: &str,
            token_id: &str,
            user_address: &str,
        ) -> Result<Option<RawPosition>> {
            let position = sqlx::query_as!(
                RawPosition,
                r#"
                SELECT network, token_id, user_address, size, entry_px, updated_at
                FROM position
                WHERE network = $1 AND token_id = $2 AND user_address = $3
                "#,
                network,
                token_id,
                user_address
            )
            .fetch_optional(self.executor)
            .await?;
            Ok(position)
        }

        pub async fn get_positions_by_user(
            self,
            network: &str,
            user_address: &str,
        ) -> Result<Vec<RawPosition>> {
            let positions = sqlx::query_as!(
                RawPosition,
                r#"
                SELECT network, token_id, user_address, size, entry_px, updated_at
                FROM position
                WHERE network = $1 AND user_address = $2
                ORDER BY updated_at DESC
                "#,
                network,
                user_address
            )
            .fetch_all(self.executor)
            .await?;
            Ok(positions)
        }

        pub async fn get_positions_by_token(
            self,
            network: &str,
            token_id: &str,
        ) -> Result<Vec<RawPosition>> {
            let positions = sqlx::query_as!(
                RawPosition,
                r#"
                SELECT network, token_id, user_address, size, entry_px, updated_at
                FROM position
                WHERE network = $1 AND token_id = $2
                ORDER BY updated_at DESC
                "#,
                network,
                token_id
            )
            .fetch_all(self.executor)
            .await?;
            Ok(positions)
        }

        pub async fn delete_position(
            self,
            network: &str,
            token_id: &str,
            user_address: &str,
        ) -> Result<bool> {
            let result = sqlx::query!(
                r#"
                DELETE FROM position
                WHERE network = $1 AND token_id = $2 AND user_address = $3
                "#,
                network,
                token_id,
                user_address
            )
            .execute(self.executor)
            .await?;
            Ok(result.rows_affected() > 0)
        }
    }
}
