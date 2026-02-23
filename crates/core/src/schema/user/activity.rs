use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::types::activity::UserActivity;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct RawUserActivityEvent {
    pub id: String,
    pub tx_hash: Option<String>,
    pub network: String,
    pub exchange: Option<String>,
    pub user_address: String,

    pub created_at: i64,
    pub event_type: String,
    pub event: serde_json::Value,
}

impl From<UserActivity> for RawUserActivityEvent {
    fn from(activity: UserActivity) -> Self {
        RawUserActivityEvent {
            id: activity.id,
            tx_hash: activity.tx_hash,
            user_address: activity.user_address,
            network: activity.network.as_str().to_string(),
            exchange: activity.exchange.map(|e| e.as_str().to_string()),
            created_at: activity.created_at,
            event_type: activity.event.event_type().as_str().to_string(),
            event: json!({
                "data": activity.event,
                "original_data": activity.original_event,
            }),
        }
    }
}

#[cfg(feature = "datahub")]
pub mod pg_impl {
    use super::RawUserActivityEvent;
    use crate::datahub::{error::Result, postgres::PgHandle};
    use sqlx::{PgExecutor, Postgres, QueryBuilder};

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        pub async fn insert_user_activity(self, activity: &RawUserActivityEvent) -> Result<()> {
            sqlx::query!(
                r#"INSERT INTO user_activity (id, user_address, tx_hash, network, exchange, created_at, event_type, event)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                   ON CONFLICT (id) DO NOTHING"#,
                activity.id,
                activity.user_address,
                activity.tx_hash,
                activity.network,
                activity.exchange,
                activity.created_at,
                activity.event_type,
                activity.event
            )
            .execute(self.executor)
            .await?;
            Ok(())
        }

        pub async fn insert_user_activities(
            self,
            activities: &[RawUserActivityEvent],
            chunk_size: Option<usize>,
        ) -> Result<usize>
        where
            E: Copy,
        {
            if activities.is_empty() {
                return Ok(0);
            }

            let mut inserted = 0;

            // PG has a limit of ~65535 parameters per query
            // 8 columns → 65535/8 ≈ 8191, use 8000 for safety
            let chunk_size = chunk_size.unwrap_or(8000);

            for chunk in activities.chunks(chunk_size) {
                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                    r#"INSERT INTO user_activity (id, user_address, tx_hash, network, exchange, created_at, event_type, event) "#,
                );

                qb.push_values(chunk, |mut b, a| {
                    b.push_bind(&a.id)
                        .push_bind(&a.user_address)
                        .push_bind(&a.tx_hash)
                        .push_bind(&a.network)
                        .push_bind(&a.exchange)
                        .push_bind(a.created_at)
                        .push_bind(&a.event_type)
                        .push_bind(&a.event);
                });

                qb.push(" ON CONFLICT (id) DO NOTHING");
                let rows = qb.build().execute(self.executor).await?;
                inserted += rows.rows_affected();
            }

            Ok(inserted as usize)
        }

        pub async fn get_user_activities(
            self,
            user_address: &str,
            limit: i64,
            offset: i64,
        ) -> Result<Vec<RawUserActivityEvent>> {
            let rows = sqlx::query_as!(
                RawUserActivityEvent,
                r#"SELECT id, user_address, tx_hash, network, exchange, created_at, event_type, event
                   FROM user_activity WHERE user_address = $1
                   ORDER BY created_at DESC LIMIT $2 OFFSET $3"#,
                user_address,
                limit,
                offset
            )
            .fetch_all(self.executor)
            .await?;
            Ok(rows)
        }

        pub async fn get_user_activities_by_network(
            self,
            user_address: &str,
            network: &str,
            limit: i64,
            offset: i64,
        ) -> Result<Vec<RawUserActivityEvent>> {
            let rows = sqlx::query_as!(
                RawUserActivityEvent,
                r#"SELECT id, user_address, tx_hash, network, exchange, created_at, event_type, event
                   FROM user_activity WHERE user_address = $1 AND network = $2
                   ORDER BY created_at DESC LIMIT $3 OFFSET $4"#,
                user_address,
                network,
                limit,
                offset
            )
            .fetch_all(self.executor)
            .await?;
            Ok(rows)
        }

        pub async fn get_user_activities_by_type(
            self,
            user_address: &str,
            event_type: &str,
            limit: i64,
            offset: i64,
        ) -> Result<Vec<RawUserActivityEvent>> {
            let rows = sqlx::query_as!(
                RawUserActivityEvent,
                r#"SELECT id, user_address, tx_hash, network, exchange, created_at, event_type, event
                   FROM user_activity WHERE user_address = $1 AND event_type = $2
                   ORDER BY created_at DESC LIMIT $3 OFFSET $4"#,
                user_address,
                event_type,
                limit,
                offset
            )
            .fetch_all(self.executor)
            .await?;
            Ok(rows)
        }

        pub async fn get_user_activities_by_type_and_network(
            self,
            user_address: &str,
            event_type: &str,
            network: &str,
            limit: i64,
            offset: i64,
        ) -> Result<Vec<RawUserActivityEvent>> {
            let rows = sqlx::query_as!(
                RawUserActivityEvent,
                r#"SELECT id, user_address, tx_hash, network, exchange, created_at, event_type, event
                   FROM user_activity WHERE user_address = $1 AND event_type = $2 AND network = $3
                   ORDER BY created_at DESC LIMIT $4 OFFSET $5"#,
                user_address,
                event_type,
                network,
                limit,
                offset
            )
            .fetch_all(self.executor)
            .await?;
            Ok(rows)
        }

        /// Get the latest user activity timestamp for a specific network
        pub async fn get_latest_user_activity_timestamp(
            self,
            network: &str,
        ) -> Result<Option<i64>> {
            let row = sqlx::query!(
                r#"SELECT MAX(created_at) AS max_timestamp FROM user_activity WHERE network = $1"#,
                network
            )
            .fetch_one(self.executor)
            .await?;
            Ok(row.max_timestamp)
        }

        // ========== Multi-address query methods ==========

        /// Get activities for multiple user addresses
        pub async fn get_activities_by_addresses(
            self,
            user_addresses: &[String],
            limit: i64,
            offset: i64,
        ) -> Result<Vec<RawUserActivityEvent>> {
            if user_addresses.is_empty() {
                return Ok(vec![]);
            }
            let rows = sqlx::query_as!(
                RawUserActivityEvent,
                r#"SELECT id, user_address, tx_hash, network, exchange, created_at, event_type, event
                   FROM user_activity WHERE user_address = ANY($1)
                   ORDER BY created_at DESC LIMIT $2 OFFSET $3"#,
                user_addresses,
                limit,
                offset
            )
            .fetch_all(self.executor)
            .await?;
            Ok(rows)
        }

        /// Get activities for multiple user addresses filtered by network
        pub async fn get_activities_by_addresses_and_network(
            self,
            user_addresses: &[String],
            network: &str,
            limit: i64,
            offset: i64,
        ) -> Result<Vec<RawUserActivityEvent>> {
            if user_addresses.is_empty() {
                return Ok(vec![]);
            }
            let rows = sqlx::query_as!(
                RawUserActivityEvent,
                r#"SELECT id, user_address, tx_hash, network, exchange, created_at, event_type, event
                   FROM user_activity WHERE user_address = ANY($1) AND network = $2
                   ORDER BY created_at DESC LIMIT $3 OFFSET $4"#,
                user_addresses,
                network,
                limit,
                offset
            )
            .fetch_all(self.executor)
            .await?;
            Ok(rows)
        }

        /// Get activities for multiple user addresses filtered by event type
        pub async fn get_activities_by_addresses_and_type(
            self,
            user_addresses: &[String],
            event_type: &str,
            limit: i64,
            offset: i64,
        ) -> Result<Vec<RawUserActivityEvent>> {
            if user_addresses.is_empty() {
                return Ok(vec![]);
            }
            let rows = sqlx::query_as!(
                RawUserActivityEvent,
                r#"SELECT id, user_address, tx_hash, network, exchange, created_at, event_type, event
                   FROM user_activity WHERE user_address = ANY($1) AND event_type = $2
                   ORDER BY created_at DESC LIMIT $3 OFFSET $4"#,
                user_addresses,
                event_type,
                limit,
                offset
            )
            .fetch_all(self.executor)
            .await?;
            Ok(rows)
        }

        /// Get activities for multiple user addresses filtered by event type and network
        pub async fn get_activities_by_addresses_type_and_network(
            self,
            user_addresses: &[String],
            event_type: &str,
            network: &str,
            limit: i64,
            offset: i64,
        ) -> Result<Vec<RawUserActivityEvent>> {
            if user_addresses.is_empty() {
                return Ok(vec![]);
            }
            let rows = sqlx::query_as!(
                RawUserActivityEvent,
                r#"SELECT id, user_address, tx_hash, network, exchange, created_at, event_type, event
                   FROM user_activity WHERE user_address = ANY($1) AND event_type = $2 AND network = $3
                   ORDER BY created_at DESC LIMIT $4 OFFSET $5"#,
                user_addresses,
                event_type,
                network,
                limit,
                offset
            )
            .fetch_all(self.executor)
            .await?;
            Ok(rows)
        }
    }
}

#[cfg(feature = "datahub")]
pub mod clickhouse_impl {
    use super::RawUserActivityEvent;
    use crate::datahub::{clickhouse::ClickHouseClient, error::Result};
    use serde::{Deserialize, Serialize};

    /// ClickHouse-specific row structure (uses String for JSON fields)
    #[derive(Debug, Clone, Serialize, Deserialize, clickhouse::Row)]
    pub struct UserActivityChRow {
        id: String,
        user_address: String,
        tx_hash: Option<String>,
        network: String,
        exchange: Option<String>,
        created_at: i64,
        event_type: String,
        event: String,
    }

    impl From<&RawUserActivityEvent> for UserActivityChRow {
        fn from(a: &RawUserActivityEvent) -> Self {
            Self {
                id: a.id.clone(),
                user_address: a.user_address.clone(),
                tx_hash: a.tx_hash.clone(),
                network: a.network.clone(),
                exchange: a.exchange.clone(),
                created_at: a.created_at,
                event_type: a.event_type.clone(),
                event: a.event.to_string(),
            }
        }
    }

    impl ClickHouseClient {
        /// Insert user activity events into ClickHouse
        pub async fn insert_user_activities(
            &self,
            activities: &[RawUserActivityEvent],
            chunk_size: Option<usize>,
        ) -> Result<usize> {
            if activities.is_empty() {
                return Ok(0);
            }

            const CHUNK_SIZE: usize = 100_000;
            let mut inserted = 0;
            let chunk_size = chunk_size.unwrap_or(CHUNK_SIZE);
            for chunk in activities.chunks(chunk_size) {
                let mut insert = self.client.insert::<UserActivityChRow>("user_activity").await?;
                for activity in chunk {
                    let ch_row = UserActivityChRow::from(activity);
                    insert.write(&ch_row).await?;
                }
                insert.end().await?;
                inserted += chunk.len();
            }
            Ok(inserted)
        }
    }
}

#[cfg(feature = "datahub")]
pub mod kafka_impl {
    use crate::{
        datahub::kafka::{KafkaMessage, KafkaTopic},
        schema::user::activity::RawUserActivityEvent,
    };

    impl KafkaMessage for RawUserActivityEvent {
        const TOPIC: KafkaTopic = KafkaTopic::UserActivity;
    }
}
