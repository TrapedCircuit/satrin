use itertools::Itertools;
use serde::{Deserialize, Serialize};

use crate::{
    schema::{
        network::Exchanges,
        orderbook::{l2_levels_to_l2_levels, order::Level2},
    },
    types::trade::Side,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot<O> {
    pub exchange: String,
    pub pair_id: String,
    /// Total size of all orders (bids + asks)
    pub total_sz: f64,
    /// Timestamp in milliseconds when the snapshot was taken
    pub updated_at: i64,

    pub orders: [Vec<O>; 2],
}

impl<O: Clone> Snapshot<O> {
    pub const fn orders(&self) -> &[Vec<O>; 2] {
        &self.orders
    }

    pub fn into_orders(self) -> [Vec<O>; 2] {
        self.orders
    }

    pub fn network(&self) -> Option<&'static str> {
        Exchanges::from_exchange_name(&self.exchange).map(|e| e.get_chain_name())
    }

    pub fn exchange(&self) -> &str {
        &self.exchange
    }

    pub fn pair_id(&self) -> &str {
        &self.pair_id
    }

    pub fn total_sz(&self) -> f64 {
        self.total_sz
    }

    pub fn updated_at(&self) -> i64 {
        self.updated_at
    }

    pub fn truncate(&self, n: usize) -> Self {
        Self {
            exchange: self.exchange.clone(),
            pair_id: self.pair_id.clone(),
            total_sz: self.total_sz,
            updated_at: self.updated_at,
            orders: self.orders.clone().map(|orders| orders.into_iter().take(n).collect_vec()),
        }
    }
}

impl Snapshot<Level2> {
    pub fn map_to_l2(
        &self,
        n_levels: Option<usize>,
        n_sig_figs: Option<u32>,
        mantissa: Option<u64>,
    ) -> Snapshot<Level2> {
        let [bids, asks] = self.orders();
        let bids = l2_levels_to_l2_levels(bids, Side::Bid, n_levels, n_sig_figs, mantissa);
        let asks = l2_levels_to_l2_levels(asks, Side::Ask, n_levels, n_sig_figs, mantissa);

        Snapshot {
            exchange: self.exchange.clone(),
            pair_id: self.pair_id.clone(),
            total_sz: self.total_sz,
            updated_at: self.updated_at,
            orders: [bids, asks],
        }
    }

    pub fn bid_size(&self) -> f64 {
        self.orders()[0].iter().map(|level| level.sz).sum()
    }

    pub fn ask_size(&self) -> f64 {
        self.orders()[1].iter().map(|level| level.sz).sum()
    }
}

#[cfg(feature = "datahub")]
pub mod redis_impl {
    use redis::AsyncCommands;
    use serde::{Deserialize, Serialize};

    use crate::{
        datahub::{error::Result, redis::RedisClient},
        schema::network::Exchanges,
    };

    use super::Snapshot;

    const KEY_PREFIX: &str = "ob_snapshot:";
    const FIELD_ORDERS: &str = "orders";
    const FIELD_TOTAL_SZ: &str = "total_sz";
    const FIELD_UPDATED_AT: &str = "updated_at";

    /// Get Redis key for a snapshot
    fn get_key(exchange: &str, pair_id: &str) -> Result<String> {
        let network = Exchanges::from_exchange_name(exchange)
            .ok_or_else(|| anyhow::anyhow!("Invalid exchange: {}", exchange))?
            .get_chain_name();
        Ok(format!("{KEY_PREFIX}{network}:{exchange}:{pair_id}"))
    }

    fn parse_total_sz(s: &str) -> Result<f64> {
        Ok(s.parse().map_err(|e| anyhow::anyhow!("Failed to parse total_sz: {e}"))?)
    }

    fn parse_updated_at(s: &str) -> Result<i64> {
        Ok(s.parse().map_err(|e| anyhow::anyhow!("Failed to parse updated_at: {e}"))?)
    }

    impl RedisClient {
        /// Set a snapshot to Redis using hash
        pub async fn set_snapshot<O: Clone + Serialize>(
            &self,
            snapshot: &Snapshot<O>,
        ) -> Result<()> {
            let key = snapshot
                .network()
                .map(|n| format!("{KEY_PREFIX}{n}:{}:{}", snapshot.exchange, snapshot.pair_id))
                .ok_or_else(|| anyhow::anyhow!("Invalid exchange: {}", snapshot.exchange))?;

            let fields = [
                (FIELD_ORDERS, serde_json::to_string(&snapshot.orders)?),
                (FIELD_TOTAL_SZ, snapshot.total_sz.to_string()),
                (FIELD_UPDATED_AT, snapshot.updated_at.to_string()),
            ];
            self.get_connection().hset_multiple::<_, _, _, ()>(&key, &fields).await?;
            Ok(())
        }

        /// Set multiple snapshots in a single pipeline
        pub async fn set_snapshots<O: Clone + Serialize>(
            &self,
            snapshots: &[Snapshot<O>],
        ) -> Result<()> {
            if snapshots.is_empty() {
                return Ok(());
            }

            let mut pipe = redis::pipe();
            for snapshot in snapshots {
                let key = snapshot
                    .network()
                    .map(|n| format!("{KEY_PREFIX}{n}:{}:{}", snapshot.exchange, snapshot.pair_id))
                    .ok_or_else(|| anyhow::anyhow!("Invalid exchange: {}", snapshot.exchange))?;

                let fields = [
                    (FIELD_ORDERS, serde_json::to_string(&snapshot.orders)?),
                    (FIELD_TOTAL_SZ, snapshot.total_sz.to_string()),
                    (FIELD_UPDATED_AT, snapshot.updated_at.to_string()),
                ];
                pipe.hset_multiple(&key, &fields);
            }
            pipe.query_async::<()>(&mut self.get_connection()).await?;
            Ok(())
        }

        /// Get a full snapshot from Redis (parses all orders)
        pub async fn get_snapshot<O: Clone + for<'de> Deserialize<'de>>(
            &self,
            exchange: &str,
            pair_id: &str,
        ) -> Result<Option<Snapshot<O>>> {
            let key = get_key(exchange, pair_id)?;
            let values: Vec<Option<String>> = self
                .get_connection()
                .hmget(&key, &[FIELD_ORDERS, FIELD_TOTAL_SZ, FIELD_UPDATED_AT])
                .await?;

            if values.iter().all(Option::is_none) {
                return Ok(None);
            }

            let [orders_json, total_sz_str, updated_at_str] = [
                values[0].as_ref().ok_or_else(|| anyhow::anyhow!("Missing orders"))?,
                values[1].as_ref().ok_or_else(|| anyhow::anyhow!("Missing total_sz"))?,
                values[2].as_ref().ok_or_else(|| anyhow::anyhow!("Missing updated_at"))?,
            ];

            Ok(Some(Snapshot {
                exchange: exchange.to_string(),
                pair_id: pair_id.to_string(),
                total_sz: parse_total_sz(total_sz_str)?,
                updated_at: parse_updated_at(updated_at_str)?,
                orders: serde_json::from_str(orders_json)?,
            }))
        }

        /// Get only total_sz from Redis (without parsing orders)
        pub async fn get_snapshot_total_sz(
            &self,
            exchange: &str,
            pair_id: &str,
        ) -> Result<Option<f64>> {
            let key = get_key(exchange, pair_id)?;
            let value: Option<String> = self.get_connection().hget(&key, FIELD_TOTAL_SZ).await?;
            value.map(|v| parse_total_sz(&v)).transpose()
        }

        /// Get only updated_at from Redis (without parsing orders)
        pub async fn get_snapshot_updated_at(
            &self,
            exchange: &str,
            pair_id: &str,
        ) -> Result<Option<i64>> {
            let key = get_key(exchange, pair_id)?;
            let value: Option<String> = self.get_connection().hget(&key, FIELD_UPDATED_AT).await?;
            value.map(|v| parse_updated_at(&v)).transpose()
        }

        /// Get total_sz and updated_at from Redis (without parsing orders)
        pub async fn get_snapshot_metadata(
            &self,
            exchange: &str,
            pair_id: &str,
        ) -> Result<Option<(f64, i64)>> {
            let key = get_key(exchange, pair_id)?;
            let values: Vec<Option<String>> =
                self.get_connection().hmget(&key, &[FIELD_TOTAL_SZ, FIELD_UPDATED_AT]).await?;

            if values.iter().all(Option::is_none) {
                return Ok(None);
            }

            let total_sz = parse_total_sz(
                values[0].as_ref().ok_or_else(|| anyhow::anyhow!("Missing total_sz"))?,
            )?;
            let updated_at = parse_updated_at(
                values[1].as_ref().ok_or_else(|| anyhow::anyhow!("Missing updated_at"))?,
            )?;
            Ok(Some((total_sz, updated_at)))
        }

        /// Delete a snapshot from Redis
        pub async fn del_snapshot(&self, exchange: &str, pair_id: &str) -> Result<bool> {
            let key = get_key(exchange, pair_id)?;
            Ok(self.get_connection().del::<_, i32>(&key).await? > 0)
        }
    }

    #[cfg(test)]
    mod tests {
        use bigdecimal::BigDecimal;

        use super::*;
        use crate::{
            schema::{
                network::test::TestExchange,
                orderbook::order::{Level2, RawOrder},
            },
            types::{Exchange, trade::Side},
        };

        async fn get_client() -> RedisClient {
            dotenv::dotenv().ok();
            let url = std::env::var("REDIS_URL").expect("REDIS_URL");
            RedisClient::new(&url).await.unwrap()
        }

        #[tokio::test]
        async fn test_snapshot_level2() {
            let client = get_client().await;
            let snapshot: Snapshot<Level2> = Snapshot {
                exchange: TestExchange::EXCHANGE_NAME.to_string(),
                pair_id: "BTC/USDT".into(),
                total_sz: 3.0,
                updated_at: 1234567890000,
                orders: [
                    vec![Level2 { px: 100.0, sz: 1.0, n: 1 }],
                    vec![Level2 { px: 101.0, sz: 2.0, n: 2 }],
                ],
            };
            client.set_snapshot(&snapshot).await.unwrap();
            let got: Snapshot<Level2> = client
                .get_snapshot(TestExchange::EXCHANGE_NAME, "BTC/USDT")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(got.orders[0].len(), 1);
            assert_eq!(got.orders[1].len(), 1);
            assert_eq!(got.total_sz, 3.0);
            assert_eq!(got.updated_at, 1234567890000);
            client.del_snapshot(TestExchange::EXCHANGE_NAME, "BTC/USDT").await.unwrap();
        }

        #[tokio::test]
        async fn test_snapshot_raw_order() {
            let client = get_client().await;
            let snapshot: Snapshot<RawOrder> = Snapshot {
                exchange: TestExchange::EXCHANGE_NAME.to_string(),
                pair_id: "ETH/USDT".into(),
                total_sz: 3.0,
                updated_at: 1234567890000,
                orders: [
                    vec![RawOrder {
                        user: "alice".into(),
                        oid: "1".into(),
                        side: Side::Bid,
                        limit_px: BigDecimal::from(3000),
                        sz: BigDecimal::from(1),
                        timestamp: 1234567890,
                    }],
                    vec![RawOrder {
                        user: "bob".into(),
                        oid: "2".into(),
                        side: Side::Ask,
                        limit_px: BigDecimal::from(3001),
                        sz: BigDecimal::from(2),
                        timestamp: 1234567891,
                    }],
                ],
            };
            client.set_snapshot(&snapshot).await.unwrap();
            let got: Snapshot<RawOrder> = client
                .get_snapshot(TestExchange::EXCHANGE_NAME, "ETH/USDT")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(got.orders[0][0].user, "alice");
            assert_eq!(got.orders[1][0].user, "bob");
            assert_eq!(got.total_sz, 3.0);
            assert_eq!(got.updated_at, 1234567890000);
            client.del_snapshot(TestExchange::EXCHANGE_NAME, "ETH/USDT").await.unwrap();
        }

        #[tokio::test]
        async fn test_get_snapshot_metadata_separately() {
            let client = get_client().await;
            let snapshot: Snapshot<Level2> = Snapshot {
                exchange: TestExchange::EXCHANGE_NAME.to_string(),
                pair_id: "SOL/USDT".into(),
                total_sz: 100.0,
                updated_at: 9999999999000,
                orders: [
                    vec![Level2 { px: 50.0, sz: 40.0, n: 5 }],
                    vec![Level2 { px: 51.0, sz: 60.0, n: 10 }],
                ],
            };
            client.set_snapshot(&snapshot).await.unwrap();

            // Test getting total_sz separately
            let total_sz = client
                .get_snapshot_total_sz(TestExchange::EXCHANGE_NAME, "SOL/USDT")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(total_sz, 100.0);

            // Test getting updated_at separately
            let updated_at = client
                .get_snapshot_updated_at(TestExchange::EXCHANGE_NAME, "SOL/USDT")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(updated_at, 9999999999000);

            // Test getting both metadata at once
            let (meta_total_sz, meta_updated_at) = client
                .get_snapshot_metadata(TestExchange::EXCHANGE_NAME, "SOL/USDT")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(meta_total_sz, 100.0);
            assert_eq!(meta_updated_at, 9999999999000);

            client.del_snapshot(TestExchange::EXCHANGE_NAME, "SOL/USDT").await.unwrap();
        }
    }
}
