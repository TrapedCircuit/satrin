use std::collections::HashMap;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerpLiquidations {
    pub exchange: String,
    pub perp_id: String,
    pub liquidations: Vec<(String, HashMap<String, f64>)>,
    pub updated_at_mills: i64,
}

#[cfg(feature = "datahub")]
pub mod redis_impl {
    use redis::AsyncCommands;

    use super::PerpLiquidations;
    use crate::datahub::{error::Result, redis::RedisClient};

    const KEY_PREFIX: &str = "perp_liquidations:";

    fn key(exchange: &str, perp_id: &str) -> String {
        format!("{KEY_PREFIX}{}:{}", exchange.to_lowercase(), perp_id)
    }

    impl RedisClient {
        pub async fn set_liquidation(&self, liq: &PerpLiquidations) -> Result<()> {
            let k = key(&liq.exchange, &liq.perp_id);
            let v = serde_json::to_string(liq)?;
            let _: () = self.get_connection().set(&k, v).await?;
            Ok(())
        }

        pub async fn get_liquidation(
            &self,
            exchange: &str,
            perp_id: &str,
        ) -> Result<Option<PerpLiquidations>> {
            let k = key(exchange, perp_id);
            let v: Option<String> = self.get_connection().get(&k).await?;
            Ok(v.map(|s| serde_json::from_str(&s)).transpose()?)
        }

        pub async fn del_liquidation(&self, exchange: &str, perp_id: &str) -> Result<bool> {
            let k = key(exchange, perp_id);
            Ok(self.get_connection().del::<_, u32>(&k).await? > 0)
        }

        pub async fn exists_liquidation(&self, exchange: &str, perp_id: &str) -> Result<bool> {
            let k = key(exchange, perp_id);
            Ok(self.get_connection().exists(&k).await?)
        }

        pub async fn get_liquidation_timestamp(
            &self,
            exchange: &str,
            perp_id: &str,
        ) -> Result<Option<i64>> {
            Ok(self.get_liquidation(exchange, perp_id).await?.map(|l| l.updated_at_mills))
        }
    }

    #[cfg(test)]
    mod tests {
        use std::collections::HashMap;

        use super::*;

        async fn client() -> RedisClient {
            dotenv::dotenv().ok();
            RedisClient::new(&std::env::var("REDIS_URL").unwrap()).await.unwrap()
        }

        fn make_test_data() -> PerpLiquidations {
            PerpLiquidations {
                exchange: "hyperliquid".to_string(),
                perp_id: "test_perp".to_string(),
                updated_at_mills: chrono::Utc::now().timestamp_millis(),
                liquidations: vec![
                    (
                        "1200.50".to_string(),
                        HashMap::from([("user1".into(), 100.5), ("user2".into(), 50.25)]),
                    ),
                    ("1300.75".to_string(), HashMap::from([("user3".into(), 200.75)])),
                ],
            }
        }

        #[tokio::test]
        async fn test_crud() {
            let c = client().await;
            let liq = make_test_data();

            // set & get
            c.set_liquidation(&liq).await.unwrap();
            assert!(c.exists_liquidation(&liq.exchange, &liq.perp_id).await.unwrap());

            let got = c.get_liquidation(&liq.exchange, &liq.perp_id).await.unwrap().unwrap();
            assert_eq!(got.exchange, liq.exchange);
            assert_eq!(got.perp_id, liq.perp_id);
            assert_eq!(got.updated_at_mills, liq.updated_at_mills);
            assert_eq!(got.liquidations.len(), liq.liquidations.len());

            // timestamp
            assert_eq!(
                c.get_liquidation_timestamp(&liq.exchange, &liq.perp_id).await.unwrap(),
                Some(liq.updated_at_mills)
            );

            // delete
            assert!(c.del_liquidation(&liq.exchange, &liq.perp_id).await.unwrap());
            assert!(!c.exists_liquidation(&liq.exchange, &liq.perp_id).await.unwrap());
            assert!(c.get_liquidation(&liq.exchange, &liq.perp_id).await.unwrap().is_none());
        }

        #[tokio::test]
        async fn test_nonexistent() {
            let c = client().await;
            assert!(c.get_liquidation("hyperliquid", "nonexistent").await.unwrap().is_none());
            assert!(!c.exists_liquidation("hyperliquid", "nonexistent").await.unwrap());
            assert!(!c.del_liquidation("hyperliquid", "nonexistent").await.unwrap());
            assert!(
                c.get_liquidation_timestamp("hyperliquid", "nonexistent").await.unwrap().is_none()
            );
        }
    }
}
