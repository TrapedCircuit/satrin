use std::marker::PhantomData;

pub struct PgMap<K, V> {
    pub(crate) prefix: String,
    pub(crate) phantom: PhantomData<(K, V)>,
}

impl<K, V> PgMap<K, V> {
    pub fn open(prefix: impl AsRef<str>) -> Self {
        Self { prefix: prefix.as_ref().to_string(), phantom: PhantomData }
    }
}

#[cfg(feature = "datahub")]
pub mod pg_impl {
    use std::borrow::Borrow;

    use serde::{Deserialize, Serialize};
    use sqlx::PgExecutor;

    use crate::{
        datahub::{error::Result, postgres::PgHandle},
        schema::kv::PgMap,
    };

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        pub async fn insert<K, V>(self, map: &PgMap<K, V>, key: K, value: V) -> Result<()>
        where
            K: Serialize + for<'de> Deserialize<'de> + Clone + Sync + Send + 'static,
            V: Serialize + for<'de> Deserialize<'de> + Clone + Sync + Send + 'static,
        {
            let key_json = serde_json::to_string(&key)?;
            let value_json = serde_json::to_string(&value)?;

            sqlx::query!(
                r#"
                INSERT INTO pg_kv (prefix, key, value)
                VALUES ($1, $2, $3)
                ON CONFLICT (prefix, key)
                DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
                "#,
                map.prefix,
                key_json,
                value_json
            )
            .execute(self.executor)
            .await?;

            Ok(())
        }

        pub async fn get<Q, K, V>(self, map: &PgMap<K, V>, key: &Q) -> Result<Option<V>>
        where
            K: Borrow<Q> + Serialize + for<'de> Deserialize<'de> + Clone + Sync + Send + 'static,
            V: Serialize + for<'de> Deserialize<'de> + Clone + Sync + Send + 'static,
            Q: Serialize + ?Sized + ToOwned<Owned = K>,
        {
            let key_json = serde_json::to_string(&key)?;

            let row = sqlx::query!(
                r#"
                SELECT value
                FROM pg_kv
                WHERE prefix = $1 AND key = $2
                "#,
                map.prefix,
                key_json
            )
            .fetch_optional(self.executor)
            .await?;

            match row {
                Some(row) => {
                    let value = serde_json::from_str(&row.value)?;
                    Ok(Some(value))
                }
                None => Ok(None),
            }
        }

        pub async fn remove<Q, K, V>(self, map: &PgMap<K, V>, key: &Q) -> Result<()>
        where
            K: Borrow<Q> + Serialize + for<'de> Deserialize<'de> + Clone + Sync + Send + 'static,
            V: Serialize + for<'de> Deserialize<'de> + Clone + Sync + Send + 'static,
            Q: Serialize + ?Sized + ToOwned<Owned = K>,
        {
            let key_json = serde_json::to_string(&key)?;

            sqlx::query!(
                r#"
                DELETE FROM pg_kv
                WHERE prefix = $1 AND key = $2
                "#,
                map.prefix,
                key_json
            )
            .execute(self.executor)
            .await?;

            Ok(())
        }

        pub async fn len<K, V>(self, map: &PgMap<K, V>) -> Result<usize>
        where
            K: Serialize + for<'de> Deserialize<'de> + Clone + Sync + Send + 'static,
            V: Serialize + for<'de> Deserialize<'de> + Clone + Sync + Send + 'static,
        {
            let row = sqlx::query!(
                r#"
                SELECT COUNT(*) as count
                FROM pg_kv
                WHERE prefix = $1
                "#,
                map.prefix
            )
            .fetch_one(self.executor)
            .await?;

            Ok(row.count.unwrap_or(0) as usize)
        }

        pub async fn clear<K, V>(self, map: &PgMap<K, V>) -> Result<()>
        where
            K: Serialize + for<'de> Deserialize<'de> + Clone + Sync + Send + 'static,
            V: Serialize + for<'de> Deserialize<'de> + Clone + Sync + Send + 'static,
        {
            sqlx::query!(
                r#"
                DELETE FROM pg_kv
                WHERE prefix = $1
                "#,
                map.prefix
            )
            .execute(self.executor)
            .await?;

            Ok(())
        }
    }

    #[cfg(test)]
    mod tests {
        use crate::{datahub::postgres::PostgresClient, schema::kv::PgMap};

        #[tokio::test]
        async fn test_insert() {
            dotenv::dotenv().ok();

            let db = PostgresClient::new(&std::env::var("DATABASE_URL").unwrap(), 10, false)
                .await
                .unwrap();
            let map = PgMap::open("test");
            let mut handle = db.begin_tx().await.unwrap();
            handle.query().insert(&map, "key".to_string(), "value".to_string()).await.unwrap();

            let len = handle.query().len(&map).await.unwrap();
            assert_eq!(len, 1);

            handle.commit().await.unwrap();
        }

        #[tokio::test]
        async fn test_map() {
            dotenv::dotenv().ok();

            let db = PostgresClient::new(&std::env::var("DATABASE_URL").unwrap(), 10, false)
                .await
                .unwrap();
            let map = PgMap::<String, String>::open("test");
            let mut handle = db.begin_tx().await.unwrap();

            handle.query().insert(&map, "key".to_string(), "value".to_string()).await.unwrap();
            handle.query().insert(&map, "key2".to_string(), "value2".to_string()).await.unwrap();
            let value = handle.query().get(&map, &"key".to_string()).await.unwrap();
            assert_eq!(value, Some("value".to_string()));

            let value = handle.query().get(&map, &"key2".to_string()).await.unwrap();
            assert_eq!(value, Some("value2".to_string()));

            handle.query().remove(&map, &"key".to_string()).await.unwrap();
            let value = handle.query().get(&map, &"key".to_string()).await.unwrap();
            assert_eq!(value, None);

            let len = handle.query().len(&map).await.unwrap();
            assert_eq!(len, 1);

            handle.commit().await.unwrap();
        }
    }
}
