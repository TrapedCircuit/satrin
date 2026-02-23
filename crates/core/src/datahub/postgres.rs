use std::marker::PhantomData;

use crate::datahub::error::Result;
use sqlx::{PgConnection, PgExecutor, PgPool, PgTransaction, postgres::PgPoolOptions};

#[derive(Clone)]
pub struct PostgresClient {
    pub pool: PgPool,
}

impl PostgresClient {
    pub async fn new(
        database_url: &str,
        max_db_connections: u32,
        need_migrate: bool,
    ) -> Result<Self> {
        let min_connections = (max_db_connections / 4).max(10);

        let pool = PgPoolOptions::new()
            .max_connections(max_db_connections)
            .min_connections(min_connections)
            .connect(database_url)
            .await?;

        if need_migrate {
            Self::migrator().run(&pool).await?;
        }

        Ok(Self { pool })
    }

    pub fn migrator() -> sqlx::migrate::Migrator {
        sqlx::migrate!("./migrations/postgres")
    }

    pub async fn health_check(&self) -> Result<bool> {
        self.pool.acquire().await?;
        Ok(true)
    }

    pub fn query(&self) -> PgHandle<'_, &PgPool> {
        PgHandle { executor: &self.pool, phantom: PhantomData }
    }

    pub async fn begin_tx(&self) -> Result<PostgresTx<'_>> {
        Ok(PostgresTx { tx: self.pool.begin().await? })
    }
}

pub struct PostgresTx<'a> {
    tx: PgTransaction<'a>,
}

impl<'a> PostgresTx<'a> {
    pub fn query(&mut self) -> PgHandle<'_, &mut PgConnection> {
        PgHandle { executor: &mut *self.tx, phantom: PhantomData }
    }

    pub async fn commit(self) -> Result<()> {
        self.tx.commit().await?;
        Ok(())
    }

    pub async fn rollback(self) -> Result<()> {
        self.tx.rollback().await?;
        Ok(())
    }
}

pub struct PgHandle<'a, E: PgExecutor<'a>> {
    pub(crate) executor: E,
    pub(crate) phantom: PhantomData<&'a ()>,
}
