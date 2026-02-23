use crate::types::{Exchange, Network, perp::PerpTrade};
use bigdecimal::BigDecimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct RawPerpTrade {
    pub network: String,
    pub exchange: String,
    pub pool_id: String,
    pub tid: String,
    pub tx_hash: String,
    pub px: BigDecimal,
    pub quote_px: BigDecimal,
    pub sz: BigDecimal,
    pub volume: BigDecimal,

    pub base: String,
    pub quote: String,

    pub trader: String,
    pub maker: Option<String>,
    pub taker: Option<String>,

    pub side: u8,

    // Perp trade specific fields
    pub leverage: Option<u8>,
    pub dir: Option<String>,
    pub margin_mode: String,

    pub fee: BigDecimal,
    pub fee_token: String,

    pub block_number: u64,
    pub timestamp_millis: i64,
}

impl<T: PerpTrade> From<&T> for RawPerpTrade {
    fn from(trade: &T) -> Self {
        Self {
            network: trade.network().as_str().to_string(),
            exchange: trade.exchange().as_str().to_string(),
            pool_id: trade.pool_id().to_string(),
            tid: trade.tid().to_string(),
            tx_hash: trade.tx_hash().to_string(),
            px: trade.px(),
            quote_px: trade.quote_px(),
            sz: trade.sz(),
            volume: trade.volume(),
            base: trade.base().to_string(),
            quote: trade.quote().to_string(),
            trader: trade.trader().to_string(),
            maker: trade.maker().map(|s| s.to_string()),
            taker: trade.taker().map(|s| s.to_string()),
            side: trade.side() as u8,
            block_number: trade.block_number(),
            timestamp_millis: trade.timestamp_millis(),
            leverage: trade.leverage(),
            dir: trade.dir().map(|s| s.to_string()),
            margin_mode: trade.margin_mode().to_string(),
            fee: trade.fee(),
            fee_token: trade.fee_token().to_string(),
        }
    }
}

#[cfg(feature = "datahub")]
pub mod pg_impl {
    use super::RawPerpTrade;
    use crate::datahub::{error::Result, postgres::PgHandle};
    use sqlx::{PgExecutor, Postgres, QueryBuilder};

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        pub async fn upsert_perp_trades(
            self,
            trades: &[RawPerpTrade],
            chunk_size: Option<usize>,
        ) -> Result<()>
        where
            E: Copy,
        {
            if trades.is_empty() {
                return Ok(());
            }

            // PG has a limit of ~65535 parameters per query
            // 21 columns → 65535/21 ≈ 3120, use 3000 for safety
            let chunk_size = chunk_size.unwrap_or(3000);

            for chunk in trades.chunks(chunk_size) {
                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                    "INSERT INTO perp_trade (network, exchange, pool_id, tid, tx_hash, px, quote_px, sz, volume, base, quote, trader, maker, taker, side, leverage, dir, margin_mode, fee, fee_token, block_number, timestamp_millis) ",
                );

                qb.push_values(chunk, |mut b, t| {
                    b.push_bind(&t.network)
                        .push_bind(&t.exchange)
                        .push_bind(&t.pool_id)
                        .push_bind(&t.tid)
                        .push_bind(&t.tx_hash)
                        .push_bind(&t.px)
                        .push_bind(&t.quote_px)
                        .push_bind(&t.sz)
                        .push_bind(&t.volume)
                        .push_bind(&t.base)
                        .push_bind(&t.quote)
                        .push_bind(&t.trader)
                        .push_bind(&t.maker)
                        .push_bind(&t.taker)
                        .push_bind(t.side as i16)
                        .push_bind(t.leverage.map(|v| v as i16))
                        .push_bind(&t.dir)
                        .push_bind(t.margin_mode.to_string())
                        .push_bind(&t.fee)
                        .push_bind(&t.fee_token)
                        .push_bind(t.block_number as i64)
                        .push_bind(t.timestamp_millis);
                });

                qb.push(
                    " ON CONFLICT (network, exchange, pool_id, tid) DO UPDATE SET \
                    tx_hash = EXCLUDED.tx_hash, px = EXCLUDED.px, quote_px = EXCLUDED.quote_px, sz = EXCLUDED.sz, \
                    volume = EXCLUDED.volume, base = EXCLUDED.base, quote = EXCLUDED.quote, \
                    trader = EXCLUDED.trader, maker = EXCLUDED.maker, taker = EXCLUDED.taker, \
                    side = EXCLUDED.side, leverage = EXCLUDED.leverage, dir = EXCLUDED.dir, \
                    margin_mode = EXCLUDED.margin_mode, fee = EXCLUDED.fee, fee_token = EXCLUDED.fee_token, \
                    block_number = EXCLUDED.block_number, timestamp_millis = EXCLUDED.timestamp_millis"
                );

                qb.build().execute(self.executor).await?;
            }
            Ok(())
        }
    }
}

#[cfg(feature = "datahub")]
pub mod ch_impl {
    use super::RawPerpTrade;
    use crate::{
        datahub::{
            clickhouse::{ClickHouseClient, bigdecimal_to_ch_decimal128},
            error::Result,
        },
        schema::network::Exchanges,
    };
    use serde::Serialize;

    /// ClickHouse-specific row structure (uses i128 for Decimal128 fields)
    #[derive(Debug, Clone, Serialize, clickhouse::Row)]
    struct PerpTradeChRow {
        network: String,
        exchange: String,
        pool_id: String,
        tid: String,
        tx_hash: String,
        px: i128,
        quote_px: i128,
        sz: i128,
        volume: i128,
        base: String,
        quote: String,
        trader: String,
        maker: Option<String>,
        taker: Option<String>,
        side: u8,
        leverage: Option<u8>,
        dir: Option<String>,
        margin_mode: String,
        fee: i128,
        fee_token: String,
        block_number: u64,
        timestamp_millis: i64,
    }

    impl From<&RawPerpTrade> for PerpTradeChRow {
        fn from(t: &RawPerpTrade) -> Self {
            Self {
                network: t.network.clone(),
                exchange: t.exchange.clone(),
                pool_id: t.pool_id.clone(),
                tid: t.tid.clone(),
                tx_hash: t.tx_hash.clone(),
                px: bigdecimal_to_ch_decimal128(&t.px),
                quote_px: bigdecimal_to_ch_decimal128(&t.quote_px),
                sz: bigdecimal_to_ch_decimal128(&t.sz),
                volume: bigdecimal_to_ch_decimal128(&t.volume),
                base: t.base.clone(),
                quote: t.quote.clone(),
                trader: t.trader.clone(),
                maker: t.maker.clone(),
                taker: t.taker.clone(),
                side: t.side,
                leverage: t.leverage,
                dir: t.dir.clone(),
                margin_mode: t.margin_mode.clone(),
                fee: bigdecimal_to_ch_decimal128(&t.fee),
                fee_token: t.fee_token.clone(),
                block_number: t.block_number,
                timestamp_millis: t.timestamp_millis,
            }
        }
    }

    impl ClickHouseClient {
        pub async fn upsert_perp_trades(
            &self,
            trades: &[RawPerpTrade],
            chunk_size: Option<usize>,
        ) -> Result<()> {
            if trades.is_empty() {
                return Ok(());
            }

            const CHUNK_SIZE: usize = 100_000;
            let chunk_size = chunk_size.unwrap_or(CHUNK_SIZE);
            for chunk in trades.chunks(chunk_size) {
                let mut insert = self.client.insert::<PerpTradeChRow>("perp_trade").await?;
                for trade in chunk {
                    let ch_row = PerpTradeChRow::from(trade);
                    insert.write(&ch_row).await?;
                }
                insert.end().await?;
            }
            Ok(())
        }

        pub async fn get_latest_exchange_perp_trade_timestamp_millis(
            &self,
            exchange: String,
        ) -> Result<Option<i64>> {
            let network = Exchanges::from_exchange_name(&exchange).unwrap().get_chain_name();
            let result: Option<i64> = self
                .client
                .query("SELECT max(timestamp_millis) FROM perp_trade WHERE network = ? AND exchange = ?")
                .bind(network)
                .bind(exchange)
                .fetch_optional()
                .await?;
            Ok(result)
        }
    }

    #[cfg(test)]
    mod tests {
        use bigdecimal::BigDecimal;

        use super::*;

        #[tokio::test]
        async fn test_upsert_perp_trades() {
            dotenv::dotenv().ok();

            let url =
                std::env::var("CLICKHOUSE_URL").unwrap_or_else(|_| "http://localhost:8123".into());
            let user = std::env::var("CLICKHOUSE_USER").unwrap_or_else(|_| "default".into());
            let password = std::env::var("CLICKHOUSE_PASSWORD").unwrap_or_default();
            let database =
                std::env::var("CLICKHOUSE_DATABASE").unwrap_or_else(|_| "default".into());
            let client = ClickHouseClient::new(&url, &user, &password, &database);

            client.migrator().run().await.unwrap();

            let trades = vec![RawPerpTrade {
                network: "hyperliquid".to_string(),
                exchange: "hyperliquid".to_string(),
                pool_id: "1".to_string(),
                tid: "1".to_string(),
                tx_hash: "1".to_string(),
                px: BigDecimal::from(100),
                quote_px: BigDecimal::from(1),
                sz: BigDecimal::from(1),
                volume: BigDecimal::from(100),
                base: "1".to_string(),
                quote: "1".to_string(),
                trader: "1".to_string(),
                maker: None,
                taker: None,
                side: 1,
                leverage: None,
                dir: None,
                margin_mode: "cross".to_string(),
                fee: BigDecimal::from(1),
                fee_token: "1".to_string(),
                block_number: 1,
                timestamp_millis: 1,
            }];
            client.upsert_perp_trades(&trades, None).await.unwrap();
        }
    }
}
