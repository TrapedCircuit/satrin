use crate::types::{Exchange, Network, trade::Trade};
use bigdecimal::BigDecimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct RawTrade {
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

    pub fee: BigDecimal,
    pub fee_token: String,

    pub block_number: u64,
    pub timestamp_millis: i64,
}

impl<T: Trade> From<&T> for RawTrade {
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
            fee: trade.fee(),
            fee_token: trade.fee_token().to_string(),
            block_number: trade.block_number(),
            timestamp_millis: trade.timestamp_millis(),
        }
    }
}

#[cfg(feature = "datahub")]
pub mod pg_impl {
    use super::RawTrade;
    use crate::datahub::{error::Result, postgres::PgHandle};
    use sqlx::{PgExecutor, Postgres, QueryBuilder};

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        pub async fn upsert_trade(self, trade: &RawTrade) -> Result<()> {
            sqlx::query!(
                r#"
                INSERT INTO trade (network, exchange, pool_id, tid, tx_hash, px, quote_px, sz, volume, base, quote, trader, maker, taker, side, fee, fee_token, block_number, timestamp_millis)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)
                ON CONFLICT (network, exchange, pool_id, tid) DO UPDATE SET
                    tx_hash = EXCLUDED.tx_hash, px = EXCLUDED.px, quote_px = EXCLUDED.quote_px, sz = EXCLUDED.sz,
                    volume = EXCLUDED.volume, base = EXCLUDED.base, quote = EXCLUDED.quote,
                    trader = EXCLUDED.trader, maker = EXCLUDED.maker, taker = EXCLUDED.taker,
                    side = EXCLUDED.side, fee = EXCLUDED.fee, fee_token = EXCLUDED.fee_token,
                    block_number = EXCLUDED.block_number, timestamp_millis = EXCLUDED.timestamp_millis
                "#,
                trade.network,
                trade.exchange,
                trade.pool_id,
                trade.tid,
                trade.tx_hash,
                trade.px,
                trade.quote_px,
                trade.sz,
                trade.volume,
                trade.base,
                trade.quote,
                trade.trader,
                trade.maker,
                trade.taker,
                trade.side as i16,
                trade.fee,
                trade.fee_token,
                trade.block_number as i64,
                trade.timestamp_millis
            )
            .execute(self.executor)
            .await?;
            Ok(())
        }

        pub async fn upsert_trades(
            self,
            trades: &[RawTrade],
            chunk_size: Option<usize>,
        ) -> Result<()>
        where
            E: Copy,
        {
            if trades.is_empty() {
                return Ok(());
            }

            // PG has a limit of ~65535 parameters per query
            // 18 columns → 65535/18 ≈ 3640, use 3000 for safety
            let chunk_size = chunk_size.unwrap_or(3000);

            for chunk in trades.chunks(chunk_size) {
                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                    "INSERT INTO trade (network, exchange, pool_id, tid, tx_hash, px, quote_px, sz, volume, base, quote, trader, maker, taker, side, fee, fee_token, block_number, timestamp_millis) ",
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
                    side = EXCLUDED.side, fee = EXCLUDED.fee, fee_token = EXCLUDED.fee_token, \
                    block_number = EXCLUDED.block_number, timestamp_millis = EXCLUDED.timestamp_millis",
                );

                qb.build().execute(self.executor).await?;
            }
            Ok(())
        }
    }
}

#[cfg(feature = "datahub")]
pub mod ch_impl {
    use super::RawTrade;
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
    struct TradeChRow {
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
        fee: i128,
        fee_token: String,
        block_number: u64,
        timestamp_millis: i64,
    }

    impl From<&RawTrade> for TradeChRow {
        fn from(t: &RawTrade) -> Self {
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
                fee: bigdecimal_to_ch_decimal128(&t.fee),
                fee_token: t.fee_token.clone(),
                block_number: t.block_number,
                timestamp_millis: t.timestamp_millis,
            }
        }
    }

    impl ClickHouseClient {
        pub async fn upsert_trades(
            &self,
            trades: &[RawTrade],
            chunk_size: Option<usize>,
        ) -> Result<()> {
            if trades.is_empty() {
                return Ok(());
            }

            const CHUNK_SIZE: usize = 100_000;
            let chunk_size = chunk_size.unwrap_or(CHUNK_SIZE);
            for chunk in trades.chunks(chunk_size) {
                let mut insert = self.client.insert::<TradeChRow>("trade").await?;
                for trade in chunk {
                    let ch_row = TradeChRow::from(trade);
                    insert.write(&ch_row).await?;
                }
                insert.end().await?;
            }
            Ok(())
        }

        pub async fn get_latest_exchange_trade_timestamp_millis(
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
}
