use bigdecimal::BigDecimal;
use serde::{Deserialize, Serialize};

use crate::types::{Network, token::Token};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct RawToken {
    pub network: String,
    pub token_id: String,
    pub name: String,
    pub symbol: String,
    pub decimals: i16,
    pub circulating_supply: BigDecimal,
    pub total_supply: BigDecimal,
    pub created_at: Option<i64>,
    pub updated_at: Option<i64>,
    pub creator: Option<String>,
    pub image_url: Option<String>,
    pub additional_info: serde_json::Value,
}

impl<T: Token> From<&T> for RawToken {
    fn from(token: &T) -> Self {
        Self {
            network: token.network().as_str().to_string(),
            token_id: token.token_id().to_string(),
            name: token.name().to_string(),
            symbol: token.symbol().to_string(),
            image_url: token.image_url().map(|s| s.to_string()),
            decimals: token.decimals() as i16,
            circulating_supply: token.circulating_supply(),
            total_supply: token.total_supply(),
            created_at: token.created_at(),
            updated_at: None,
            creator: token.creator().map(|s| s.to_string()),
            additional_info: token.additional_info().clone(),
        }
    }
}

#[cfg(feature = "datahub")]
pub mod pg_impl {
    use super::RawToken;
    use crate::datahub::{error::Result, postgres::PgHandle};
    use sqlx::{PgExecutor, Postgres, QueryBuilder};

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        pub async fn upsert_token(self, token: &RawToken) -> Result<()> {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64;

            sqlx::query!(
                r#"
                INSERT INTO token (network, token_id, name, symbol, decimals, circulating_supply, total_supply, created_at, updated_at, creator, image_url, additional_info)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
                ON CONFLICT (network, token_id) DO UPDATE SET
                    name = EXCLUDED.name, symbol = EXCLUDED.symbol, decimals = EXCLUDED.decimals,
                    circulating_supply = EXCLUDED.circulating_supply, total_supply = EXCLUDED.total_supply,
                    updated_at = $9, creator = EXCLUDED.creator, image_url = EXCLUDED.image_url, additional_info = EXCLUDED.additional_info
                "#,
                token.network,
                token.token_id,
                token.name,
                token.symbol,
                token.decimals,
                token.circulating_supply,
                token.total_supply,
                token.created_at,
                now,
                token.creator,
                token.image_url,
                token.additional_info
            )
            .execute(self.executor)
            .await?;
            Ok(())
        }

        pub async fn upsert_tokens(
            self,
            tokens: &[RawToken],
            chunk_size: Option<usize>,
        ) -> Result<()>
        where
            E: Copy,
        {
            if tokens.is_empty() {
                return Ok(());
            }

            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64;

            // PG has a limit of ~65535 parameters per query
            // 12 columns → 65535/12 ≈ 5461, use 5000 for safety
            let chunk_size = chunk_size.unwrap_or(5000);

            for chunk in tokens.chunks(chunk_size) {
                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                    "INSERT INTO token (network, token_id, name, symbol, decimals, circulating_supply, total_supply, created_at, updated_at, creator, image_url, additional_info) ",
                );

                qb.push_values(chunk, |mut b, t| {
                    b.push_bind(&t.network)
                        .push_bind(&t.token_id)
                        .push_bind(&t.name)
                        .push_bind(&t.symbol)
                        .push_bind(t.decimals)
                        .push_bind(&t.circulating_supply)
                        .push_bind(&t.total_supply)
                        .push_bind(t.created_at)
                        .push_bind(now)
                        .push_bind(&t.creator)
                        .push_bind(&t.image_url)
                        .push_bind(&t.additional_info);
                });

                qb.push(
                    " ON CONFLICT (network, token_id) DO UPDATE SET \
                    name = EXCLUDED.name, symbol = EXCLUDED.symbol, decimals = EXCLUDED.decimals, \
                    circulating_supply = EXCLUDED.circulating_supply, total_supply = EXCLUDED.total_supply, \
                    updated_at = EXCLUDED.updated_at, creator = EXCLUDED.creator, image_url = EXCLUDED.image_url, additional_info = EXCLUDED.additional_info",
                );

                qb.build().execute(self.executor).await?;
            }
            Ok(())
        }

        pub async fn get_token(self, network: &str, token_id: &str) -> Result<Option<RawToken>> {
            let row = sqlx::query_as!(
                RawToken,
                r#"SELECT
                    network, token_id, name, symbol, decimals,
                    circulating_supply, total_supply, created_at, updated_at, creator,
                    image_url, additional_info
                FROM token WHERE network = $1 AND token_id = $2"#,
                network,
                token_id
            )
            .fetch_optional(self.executor)
            .await?;

            Ok(row)
        }
    }
}

#[cfg(feature = "datahub")]
pub mod ch_impl {
    use super::RawToken;
    use crate::datahub::{
        clickhouse::{ClickHouseClient, bigdecimal_to_ch_decimal128},
        error::Result,
    };
    use serde::Serialize;

    /// ClickHouse-specific row structure (uses i128 for Decimal128 fields)
    #[derive(Debug, Clone, Serialize, clickhouse::Row)]
    struct TokenChRow {
        network: String,
        token_id: String,
        name: String,
        symbol: String,
        decimals: u8,
        circulating_supply: i128,
        total_supply: i128,
        created_at: Option<i64>,
        updated_at: Option<i64>,
        creator: Option<String>,
        image_url: Option<String>,
        additional_info: String,
    }

    impl From<&RawToken> for TokenChRow {
        fn from(t: &RawToken) -> Self {
            Self {
                network: t.network.clone(),
                token_id: t.token_id.clone(),
                name: t.name.clone(),
                symbol: t.symbol.clone(),
                decimals: t.decimals as u8,
                circulating_supply: bigdecimal_to_ch_decimal128(&t.circulating_supply),
                total_supply: bigdecimal_to_ch_decimal128(&t.total_supply),
                created_at: t.created_at,
                updated_at: t.updated_at,
                creator: t.creator.clone(),
                image_url: t.image_url.clone(),
                additional_info: t.additional_info.to_string(),
            }
        }
    }

    impl ClickHouseClient {
        pub async fn upsert_tokens(
            &self,
            tokens: &[RawToken],
            chunk_size: Option<usize>,
        ) -> Result<()> {
            if tokens.is_empty() {
                return Ok(());
            }

            const CHUNK_SIZE: usize = 100_000;
            let chunk_size = chunk_size.unwrap_or(CHUNK_SIZE);
            for chunk in tokens.chunks(chunk_size) {
                let mut insert = self.client.insert::<TokenChRow>("token").await?;
                for token in chunk {
                    let ch_row = TokenChRow::from(token);
                    insert.write(&ch_row).await?;
                }
                insert.end().await?;
            }
            Ok(())
        }
    }
}
