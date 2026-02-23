use crate::types::{Network, perp::PerpAsset};
use bigdecimal::BigDecimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct RawPerpAsset {
    pub network: String,
    /// Asset ID
    pub asset_id: String,
    /// Asset Name
    pub name: String,
    /// Asset Symbol
    pub symbol: String,

    /// Asset Decimals
    pub decimals: u8,
    /// Circulating supply only for crypto assets
    pub circulating_supply: BigDecimal,
    /// Total supply only for crypto assets
    pub total_supply: BigDecimal,

    pub created_at: Option<i64>,
    pub updated_at: Option<i64>,
    pub creator: Option<String>,
    pub image_url: Option<String>,
    pub asset_class: String,
    pub additional_info: serde_json::Value,
}

impl<T: PerpAsset> From<&T> for RawPerpAsset {
    fn from(token: &T) -> Self {
        Self {
            network: token.network().as_str().to_string(),
            asset_id: token.token_id().to_string(),
            name: token.name().to_string(),
            symbol: token.symbol().to_string(),
            decimals: token.decimals(),
            circulating_supply: token.circulating_supply(),
            total_supply: token.total_supply(),
            created_at: token.created_at(),
            updated_at: None,
            creator: token.creator().map(|s| s.to_string()),
            image_url: token.image_url().map(|s| s.to_string()),
            asset_class: token.asset_class().to_string(),
            additional_info: token.additional_info().clone(),
        }
    }
}

#[cfg(feature = "datahub")]
pub mod pg_impl {
    use super::RawPerpAsset;
    use crate::datahub::{error::Result, postgres::PgHandle};
    use sqlx::{PgExecutor, Postgres, QueryBuilder};

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        pub async fn get_perp_asset(
            self,
            network: &str,
            asset_id: &str,
        ) -> Result<Option<RawPerpAsset>> {
            let row = sqlx::query!(
                r#"
                SELECT network, asset_id, name, symbol, decimals,
                       circulating_supply, total_supply, created_at, updated_at,
                       creator, image_url, asset_class, additional_info
                FROM perp_asset
                WHERE network = $1 AND asset_id = $2
                "#,
                network,
                asset_id
            )
            .fetch_optional(self.executor)
            .await?;
            Ok(row.map(|r| RawPerpAsset {
                network: r.network,
                asset_id: r.asset_id,
                name: r.name,
                symbol: r.symbol,
                decimals: r.decimals as u8,
                circulating_supply: r.circulating_supply,
                total_supply: r.total_supply,
                created_at: r.created_at,
                updated_at: r.updated_at,
                creator: r.creator,
                image_url: r.image_url,
                asset_class: r.asset_class,
                additional_info: r.additional_info,
            }))
        }

        pub async fn get_perp_assets_by_network_and_class(
            self,
            network: &str,
            asset_class: Option<&str>,
        ) -> Result<Vec<RawPerpAsset>> {
            match asset_class {
                Some(class) => {
                    let rows = sqlx::query!(
                        r#"
                        SELECT network, asset_id, name, symbol, decimals,
                               circulating_supply, total_supply, created_at, updated_at,
                               creator, image_url, asset_class, additional_info
                        FROM perp_asset
                        WHERE network = $1 AND asset_class = $2
                        ORDER BY asset_id
                        "#,
                        network,
                        class
                    )
                    .fetch_all(self.executor)
                    .await?;

                    Ok(rows
                        .into_iter()
                        .map(|r| RawPerpAsset {
                            network: r.network,
                            asset_id: r.asset_id,
                            name: r.name,
                            symbol: r.symbol,
                            decimals: r.decimals as u8,
                            circulating_supply: r.circulating_supply,
                            total_supply: r.total_supply,
                            created_at: r.created_at,
                            updated_at: r.updated_at,
                            creator: r.creator,
                            image_url: r.image_url,
                            asset_class: r.asset_class,
                            additional_info: r.additional_info,
                        })
                        .collect())
                }
                None => {
                    let rows = sqlx::query!(
                        r#"
                        SELECT network, asset_id, name, symbol, decimals,
                               circulating_supply, total_supply, created_at, updated_at,
                               creator, image_url, asset_class, additional_info
                        FROM perp_asset
                        WHERE network = $1
                        ORDER BY asset_id
                        "#,
                        network
                    )
                    .fetch_all(self.executor)
                    .await?;

                    Ok(rows
                        .into_iter()
                        .map(|r| RawPerpAsset {
                            network: r.network,
                            asset_id: r.asset_id,
                            name: r.name,
                            symbol: r.symbol,
                            decimals: r.decimals as u8,
                            circulating_supply: r.circulating_supply,
                            total_supply: r.total_supply,
                            created_at: r.created_at,
                            updated_at: r.updated_at,
                            creator: r.creator,
                            image_url: r.image_url,
                            asset_class: r.asset_class,
                            additional_info: r.additional_info,
                        })
                        .collect())
                }
            }
        }

        pub async fn upsert_perp_token(self, token: &RawPerpAsset) -> Result<()> {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64;

            sqlx::query!(
                r#"
                INSERT INTO perp_asset (network, asset_id, name, symbol, decimals, circulating_supply, total_supply, created_at, updated_at, creator, image_url, asset_class, additional_info)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                ON CONFLICT (network, asset_id) DO UPDATE SET
                    name = EXCLUDED.name, symbol = EXCLUDED.symbol, decimals = EXCLUDED.decimals,
                    circulating_supply = EXCLUDED.circulating_supply, total_supply = EXCLUDED.total_supply,
                    updated_at = $9, creator = EXCLUDED.creator, image_url = EXCLUDED.image_url,
                    asset_class = EXCLUDED.asset_class, additional_info = EXCLUDED.additional_info
                "#,
                token.network,
                token.asset_id,
                token.name,
                token.symbol,
                token.decimals as i16,
                token.circulating_supply,
                token.total_supply,
                token.created_at,
                now,
                token.creator,
                token.image_url,
                token.asset_class,
                token.additional_info
            )
            .execute(self.executor)
            .await?;
            Ok(())
        }

        pub async fn upsert_perp_tokens(
            self,
            tokens: &[RawPerpAsset],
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
            // 13 columns → 65535/13 ≈ 5041, use 5000 for safety
            let chunk_size = chunk_size.unwrap_or(5000);

            for chunk in tokens.chunks(chunk_size) {
                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                    "INSERT INTO perp_asset (network, asset_id, name, symbol, decimals, circulating_supply, total_supply, created_at, updated_at, creator, image_url, asset_class, additional_info) ",
                );

                qb.push_values(chunk, |mut b, t| {
                    b.push_bind(&t.network)
                        .push_bind(&t.asset_id)
                        .push_bind(&t.name)
                        .push_bind(&t.symbol)
                        .push_bind(t.decimals as i16)
                        .push_bind(&t.circulating_supply)
                        .push_bind(&t.total_supply)
                        .push_bind(t.created_at)
                        .push_bind(now)
                        .push_bind(&t.creator)
                        .push_bind(&t.image_url)
                        .push_bind(&t.asset_class)
                        .push_bind(&t.additional_info);
                });

                qb.push(
                    " ON CONFLICT (network, asset_id) DO UPDATE SET \
                    name = EXCLUDED.name, symbol = EXCLUDED.symbol, decimals = EXCLUDED.decimals, \
                    circulating_supply = EXCLUDED.circulating_supply, total_supply = EXCLUDED.total_supply, \
                    updated_at = EXCLUDED.updated_at, creator = EXCLUDED.creator, image_url = EXCLUDED.image_url, \
                    asset_class = EXCLUDED.asset_class, additional_info = EXCLUDED.additional_info",
                );

                qb.build().execute(self.executor).await?;
            }
            Ok(())
        }
    }
}

#[cfg(feature = "datahub")]
pub mod ch_impl {
    use super::RawPerpAsset;
    use crate::datahub::{
        clickhouse::{ClickHouseClient, bigdecimal_to_ch_decimal128},
        error::Result,
    };
    use serde::Serialize;

    /// ClickHouse-specific row structure (uses i128 for Decimal128 fields)
    #[derive(Debug, Clone, Serialize, clickhouse::Row)]
    struct PerpAssetChRow {
        network: String,
        asset_id: String,
        name: String,
        symbol: String,
        decimals: u8,
        circulating_supply: i128,
        total_supply: i128,
        created_at: Option<i64>,
        updated_at: Option<i64>,
        creator: Option<String>,
        image_url: Option<String>,
        asset_class: String,
        additional_info: String,
    }

    impl From<&RawPerpAsset> for PerpAssetChRow {
        fn from(t: &RawPerpAsset) -> Self {
            Self {
                network: t.network.clone(),
                asset_id: t.asset_id.clone(),
                name: t.name.clone(),
                symbol: t.symbol.clone(),
                decimals: t.decimals,
                circulating_supply: bigdecimal_to_ch_decimal128(&t.circulating_supply),
                total_supply: bigdecimal_to_ch_decimal128(&t.total_supply),
                created_at: t.created_at,
                updated_at: t.updated_at,
                creator: t.creator.clone(),
                image_url: t.image_url.clone(),
                asset_class: t.asset_class.clone(),
                additional_info: t.additional_info.to_string(),
            }
        }
    }

    impl ClickHouseClient {
        pub async fn upsert_perp_tokens(
            &self,
            tokens: &[RawPerpAsset],
            chunk_size: Option<usize>,
        ) -> Result<()> {
            if tokens.is_empty() {
                return Ok(());
            }

            const CHUNK_SIZE: usize = 100_000;
            let chunk_size = chunk_size.unwrap_or(CHUNK_SIZE);
            for chunk in tokens.chunks(chunk_size) {
                let mut insert = self.client.insert::<PerpAssetChRow>("perp_asset").await?;
                for token in chunk {
                    let ch_row = PerpAssetChRow::from(token);
                    insert.write(&ch_row).await?;
                }
                insert.end().await?;
            }
            Ok(())
        }
    }
}
