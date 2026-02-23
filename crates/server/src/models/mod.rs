pub mod health;

use std::sync::Arc;

use satrin_core::datahub::{
    clickhouse::ClickHouseClient, postgres::PostgresClient, redis::RedisClient,
};

#[derive(Clone)]
pub struct Resourcer {
    inner: Arc<ResourcerInner>,
}

impl Resourcer {
    pub fn new(db: PostgresClient, redis: RedisClient, clickhouse: ClickHouseClient) -> Self {
        Self { inner: Arc::new(ResourcerInner { db, redis, clickhouse }) }
    }
}

impl std::ops::Deref for Resourcer {
    type Target = ResourcerInner;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl From<ResourcerInner> for Resourcer {
    fn from(inner: ResourcerInner) -> Self {
        Self { inner: Arc::new(inner) }
    }
}

pub struct ResourcerInner {
    pub db: PostgresClient,
    pub redis: RedisClient,
    pub clickhouse: ClickHouseClient,
}
