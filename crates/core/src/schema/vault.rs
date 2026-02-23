use serde::{Deserialize, Serialize};

use crate::types::{Network, vault::Vault};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct RawVault {
    pub chain: String,
    pub name: String,
    pub description: String,
    pub leader: String,
    pub vault_address: String,

    pub additional_info: serde_json::Value,
    pub create_time: i64,
}

impl<V: Vault> From<&V> for RawVault {
    fn from(vault: &V) -> Self {
        Self {
            chain: vault.network().as_str().to_string(),
            name: vault.name().to_string(),
            description: vault.description().to_string(),
            leader: vault.leader().to_string(),
            vault_address: vault.vault_address().to_string(),
            additional_info: vault.additional_info().clone(),
            create_time: vault.create_time() as i64,
        }
    }
}

#[cfg(feature = "datahub")]
pub mod pg_impl {
    use super::RawVault;
    use crate::datahub::{error::Result, postgres::PgHandle};
    use sqlx::{PgExecutor, Postgres, QueryBuilder};

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        pub async fn upsert_vault(self, vault: &RawVault) -> Result<()> {
            sqlx::query!(
                r#"
                INSERT INTO vault (chain, name, description, leader, vault_address, additional_info, create_time)
                VALUES ($1, $2, $3, $4, $5, $6, $7)
                ON CONFLICT (chain, vault_address) DO UPDATE SET
                    name = EXCLUDED.name, description = EXCLUDED.description,
                    leader = EXCLUDED.leader, additional_info = EXCLUDED.additional_info,
                    create_time = EXCLUDED.create_time
                "#,
                vault.chain,
                vault.name,
                vault.description,
                vault.leader,
                vault.vault_address,
                vault.additional_info,
                vault.create_time
            )
            .execute(self.executor)
            .await?;
            Ok(())
        }

        pub async fn upsert_vaults(
            self,
            vaults: &[RawVault],
            chunk_size: Option<usize>,
        ) -> Result<()>
        where
            E: Copy,
        {
            if vaults.is_empty() {
                return Ok(());
            }

            // PG has a limit of ~65535 parameters per query
            // 7 columns → 65535/7 ≈ 9362, use 9000 for safety
            let chunk_size = chunk_size.unwrap_or(9000);

            for chunk in vaults.chunks(chunk_size) {
                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                    "INSERT INTO vault (chain, name, description, leader, vault_address, additional_info, create_time) ",
                );

                qb.push_values(chunk, |mut b, v| {
                    b.push_bind(&v.chain)
                        .push_bind(&v.name)
                        .push_bind(&v.description)
                        .push_bind(&v.leader)
                        .push_bind(&v.vault_address)
                        .push_bind(&v.additional_info)
                        .push_bind(v.create_time);
                });

                qb.push(
                    " ON CONFLICT (chain, vault_address) DO UPDATE SET \
                    name = EXCLUDED.name, description = EXCLUDED.description, \
                    leader = EXCLUDED.leader, additional_info = EXCLUDED.additional_info, \
                    create_time = EXCLUDED.create_time",
                );

                qb.build().execute(self.executor).await?;
            }
            Ok(())
        }

        pub async fn get_vault(self, chain: &str, vault_address: &str) -> Result<Option<RawVault>> {
            let vault = sqlx::query_as!(
                RawVault,
                r#"
                SELECT chain, name, description, leader, vault_address, additional_info, create_time
                FROM vault
                WHERE chain = $1 AND vault_address = $2
                "#,
                chain,
                vault_address
            )
            .fetch_optional(self.executor)
            .await?;
            Ok(vault)
        }

        pub async fn get_vaults_by_chain(self, chain: &str) -> Result<Vec<RawVault>> {
            let vaults = sqlx::query_as!(
                RawVault,
                r#"
                SELECT chain, name, description, leader, vault_address, additional_info, create_time
                FROM vault
                WHERE chain = $1
                ORDER BY create_time DESC
                "#,
                chain
            )
            .fetch_all(self.executor)
            .await?;
            Ok(vaults)
        }

        pub async fn get_vaults_by_leader(
            self,
            chain: &str,
            leader: &str,
        ) -> Result<Vec<RawVault>> {
            let vaults = sqlx::query_as!(
                RawVault,
                r#"
                SELECT chain, name, description, leader, vault_address, additional_info, create_time
                FROM vault
                WHERE chain = $1 AND leader = $2
                ORDER BY create_time DESC
                "#,
                chain,
                leader
            )
            .fetch_all(self.executor)
            .await?;
            Ok(vaults)
        }

        pub async fn delete_vault(self, chain: &str, vault_address: &str) -> Result<bool> {
            let result = sqlx::query!(
                r#"
                DELETE FROM vault
                WHERE chain = $1 AND vault_address = $2
                "#,
                chain,
                vault_address
            )
            .execute(self.executor)
            .await?;
            Ok(result.rows_affected() > 0)
        }
    }
}
