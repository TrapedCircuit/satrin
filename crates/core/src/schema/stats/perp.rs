pub mod position;
pub mod state;
pub mod trade;

use serde::{Deserialize, Serialize};

use crate::schema::{
    perps::perp::RawPerp,
    stats::{
        Windowed,
        perp::{state::PerpStateStatistic, trade::PerpTradeStatistic},
    },
};

/// Unique identifier for a perp
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct PerpId {
    pub network: String,
    pub exchange: String,
    pub perp_id: String,
}

impl PerpId {
    pub fn new(network: String, exchange: String, perp_id: String) -> Self {
        Self { network, exchange, perp_id }
    }
}

#[cfg(feature = "datahub")]
impl crate::schema::stats::DedupeKey for PerpId {
    type Key<'a> = (&'a str, &'a str, &'a str, &'a str);
    fn dedup_key(&self, tf: &crate::types::timeframe::Timeframe) -> Self::Key<'_> {
        (self.network.as_str(), self.exchange.as_str(), self.perp_id.as_str(), tf.as_str())
    }
}

pub type PerpStatWithPrev = Windowed<PerpId, PerpStatistic>;

/// Combined perp statistic (info + state + trade)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(from = "PerpStatisticFlat")]
pub struct PerpStatistic {
    pub info: RawPerp,
    pub state: PerpStateStatistic,
    pub trade: PerpTradeStatistic,
}

/// Flat structure for JSON deserialization from database
#[derive(Debug, Clone, Deserialize)]
pub struct PerpStatisticFlat {
    pub network: String,
    pub exchange: String,
    pub pool_id: String,
    pub base_id: String,
    pub base_symbol: String,
    pub quote_id: String,
    pub quote_symbol: String,
    pub sz_decimals: i16,
    pub max_leverage: i64,
    pub only_isolated: Option<bool>,
    pub funding_interval: Option<String>,
    pub created_at: Option<i64>,
    pub updated_at: Option<i64>,
    pub creator: Option<String>,
    #[serde(default)]
    pub additional_info: serde_json::Value,
    pub px: f64,
    pub open_interest: f64,
    pub liquidity: f64,
    pub funding_rate: f64,
    pub day_volume: f64,
    pub latest_px: f64,
    pub quote_px: f64,
    pub volume: f64,
    pub buy_volume: f64,
    pub sell_volume: f64,
    pub txns: u64,
    pub buy_txns: u64,
    pub sell_txns: u64,
    pub makers: u64,
    pub buyers: u64,
    pub sellers: u64,
}

impl From<PerpStatisticFlat> for PerpStatistic {
    fn from(f: PerpStatisticFlat) -> Self {
        Self {
            info: RawPerp {
                network: f.network,
                exchange: f.exchange,
                pool_id: f.pool_id,
                base_id: f.base_id,
                base_symbol: f.base_symbol,
                quote_id: f.quote_id,
                quote_symbol: f.quote_symbol,
                sz_decimals: f.sz_decimals,
                max_leverage: f.max_leverage,
                only_isolated: f.only_isolated,
                funding_interval: f.funding_interval,
                created_at: f.created_at,
                updated_at: f.updated_at,
                creator: f.creator,
                additional_info: f.additional_info,
            },
            state: PerpStateStatistic {
                px: f.px,
                open_interest: f.open_interest,
                liquidity: f.liquidity,
                funding_rate: f.funding_rate,
                day_volume: f.day_volume,
            },
            trade: PerpTradeStatistic {
                latest_px: f.latest_px,
                quote_px: f.quote_px,
                volume: f.volume,
                buy_volume: f.buy_volume,
                sell_volume: f.sell_volume,
                txns: f.txns,
                buy_txns: f.buy_txns,
                sell_txns: f.sell_txns,
                makers: f.makers,
                buyers: f.buyers,
                sellers: f.sellers,
            },
        }
    }
}

#[cfg(feature = "datahub")]
pub mod pg_impl {
    use super::*;
    use crate::{
        datahub::{error::Result, postgres::PgHandle},
        schema::{perps::perp::RawPerp, stats::Windowed},
        types::timeframe::Timeframe,
    };
    use serde::Deserialize as SerdeDeserialize;
    use sqlx::PgExecutor;

    /// Raw row from the wide table query (JOIN with perp table for metadata)
    #[derive(Debug, Clone, SerdeDeserialize, sqlx::FromRow)]
    struct WideStatRow {
        // Key
        network: String,
        exchange: String,
        perp_id: String,
        updated_at: i64,
        // Info (from perp table)
        base_id: String,
        base_symbol: String,
        quote_id: String,
        quote_symbol: String,
        sz_decimals: i16,
        max_leverage: i64,
        only_isolated: Option<bool>,
        funding_interval: Option<String>,
        created_at: Option<i64>,
        creator: Option<String>,
        additional_info: serde_json::Value,
        // Current state
        px: f64,
        open_interest: f64,
        liquidity: f64,
        funding_rate: f64,
        day_volume: f64,
        // Current trade
        latest_px: f64,
        quote_px: f64,
        volume: f64,
        buy_volume: f64,
        sell_volume: f64,
        txns: i64,
        buy_txns: i64,
        sell_txns: i64,
        makers: i64,
        buyers: i64,
        sellers: i64,
        // Previous state
        prev_px: f64,
        prev_open_interest: f64,
        prev_liquidity: f64,
        prev_funding_rate: f64,
        prev_day_volume: f64,
        // Previous trade
        prev_latest_px: f64,
        prev_quote_px: f64,
        prev_volume: f64,
        prev_buy_volume: f64,
        prev_sell_volume: f64,
        prev_txns: i64,
        prev_buy_txns: i64,
        prev_sell_txns: i64,
        prev_makers: i64,
        prev_buyers: i64,
        prev_sellers: i64,
    }

    impl WideStatRow {
        fn into_windowed(self, tf: Timeframe) -> Windowed<PerpId, PerpStatistic> {
            let info = RawPerp {
                network: self.network.clone(),
                exchange: self.exchange.clone(),
                pool_id: self.perp_id.clone(),
                base_id: self.base_id,
                base_symbol: self.base_symbol,
                quote_id: self.quote_id,
                quote_symbol: self.quote_symbol,
                sz_decimals: self.sz_decimals,
                max_leverage: self.max_leverage,
                only_isolated: self.only_isolated,
                funding_interval: self.funding_interval,
                created_at: self.created_at,
                updated_at: Some(self.updated_at),
                creator: self.creator,
                additional_info: self.additional_info,
            };
            Windowed {
                key: PerpId {
                    network: self.network,
                    exchange: self.exchange,
                    perp_id: self.perp_id,
                },
                tf,
                updated_at: self.updated_at,
                current: PerpStatistic {
                    info: info.clone(),
                    state: PerpStateStatistic {
                        px: self.px,
                        open_interest: self.open_interest,
                        liquidity: self.liquidity,
                        funding_rate: self.funding_rate,
                        day_volume: self.day_volume,
                    },
                    trade: PerpTradeStatistic {
                        latest_px: self.latest_px,
                        quote_px: self.quote_px,
                        volume: self.volume,
                        buy_volume: self.buy_volume,
                        sell_volume: self.sell_volume,
                        txns: self.txns as u64,
                        buy_txns: self.buy_txns as u64,
                        sell_txns: self.sell_txns as u64,
                        makers: self.makers as u64,
                        buyers: self.buyers as u64,
                        sellers: self.sellers as u64,
                    },
                },
                previous: PerpStatistic {
                    info,
                    state: PerpStateStatistic {
                        px: self.prev_px,
                        open_interest: self.prev_open_interest,
                        liquidity: self.prev_liquidity,
                        funding_rate: self.prev_funding_rate,
                        day_volume: self.prev_day_volume,
                    },
                    trade: PerpTradeStatistic {
                        latest_px: self.prev_latest_px,
                        quote_px: self.prev_quote_px,
                        volume: self.prev_volume,
                        buy_volume: self.prev_buy_volume,
                        sell_volume: self.prev_sell_volume,
                        txns: self.prev_txns as u64,
                        buy_txns: self.prev_buy_txns as u64,
                        sell_txns: self.prev_sell_txns as u64,
                        makers: self.prev_makers as u64,
                        buyers: self.prev_buyers as u64,
                        sellers: self.prev_sellers as u64,
                    },
                },
            }
        }
    }

    /// SELECT columns: c = current stat, p = previous stat, m = metadata from perp table
    const WIDE_SELECT: &str = r#"
        c.network, c.exchange, c.perp_id, c.updated_at,
        m.base_id, m.base_symbol, m.quote_id, m.quote_symbol, m.sz_decimals, m.max_leverage, m.only_isolated, m.funding_interval,
        m.created_at, m.creator, m.additional_info,
        c.px, c.open_interest, c.liquidity, c.funding_rate, c.day_volume,
        c.latest_px, c.quote_px, c.volume, c.buy_volume, c.sell_volume,
        c.txns, c.buy_txns, c.sell_txns, c.makers, c.buyers, c.sellers,
        COALESCE(p.px, 0) AS prev_px, COALESCE(p.open_interest, 0) AS prev_open_interest,
        COALESCE(p.liquidity, 0) AS prev_liquidity, COALESCE(p.funding_rate, 0) AS prev_funding_rate,
        COALESCE(p.day_volume, 0) AS prev_day_volume,
        COALESCE(p.latest_px, 0) AS prev_latest_px, COALESCE(p.quote_px, 0) AS prev_quote_px,
        COALESCE(p.volume, 0) AS prev_volume, COALESCE(p.buy_volume, 0) AS prev_buy_volume,
        COALESCE(p.sell_volume, 0) AS prev_sell_volume, COALESCE(p.txns, 0) AS prev_txns,
        COALESCE(p.buy_txns, 0) AS prev_buy_txns, COALESCE(p.sell_txns, 0) AS prev_sell_txns,
        COALESCE(p.makers, 0) AS prev_makers, COALESCE(p.buyers, 0) AS prev_buyers,
        COALESCE(p.sellers, 0) AS prev_sellers
    "#;

    impl<'a, E: PgExecutor<'a>> PgHandle<'a, E> {
        /// Get all perp statistics for a given asset (by base id).
        pub async fn get_perp_statistics_by_asset(
            self,
            network: &str,
            asset_id: &str,
            timeframe: Timeframe,
        ) -> Result<Vec<Windowed<PerpId, PerpStatistic>>> {
            let tf_str = timeframe.as_str();

            let sql = format!(
                "SELECT {} \
                 FROM perp_statistic c \
                 INNER JOIN perp m ON c.network = m.network AND c.exchange = m.exchange AND c.perp_id = m.pool_id \
                 LEFT JOIN perp_statistic p \
                     ON c.network = p.network AND c.exchange = p.exchange AND c.perp_id = p.perp_id \
                     AND c.timeframe = p.timeframe AND p.is_current = false \
                 WHERE c.network = $1 AND m.base_id = $2 AND c.timeframe = $3 AND c.is_current = true \
                 ORDER BY c.open_interest DESC NULLS LAST",
                WIDE_SELECT
            );

            let rows = sqlx::query_as::<_, WideStatRow>(&sql)
                .bind(network)
                .bind(asset_id)
                .bind(tf_str)
                .fetch_all(self.executor)
                .await?;

            Ok(rows.into_iter().map(|r| r.into_windowed(timeframe)).collect())
        }

        /// Get a single perp statistic by ID.
        pub async fn get_perp_statistic_by_id(
            self,
            network: &str,
            exchange: &str,
            perp_id: &str,
            timeframe: Timeframe,
        ) -> Result<Option<Windowed<PerpId, PerpStatistic>>> {
            let tf_str = timeframe.as_str();

            let sql = format!(
                "SELECT {} \
                 FROM perp_statistic c \
                 INNER JOIN perp m ON c.network = m.network AND c.exchange = m.exchange AND c.perp_id = m.pool_id \
                 LEFT JOIN perp_statistic p \
                     ON c.network = p.network AND c.exchange = p.exchange AND c.perp_id = p.perp_id \
                     AND c.timeframe = p.timeframe AND p.is_current = false \
                 WHERE c.network = $1 AND c.exchange = $2 AND c.perp_id = $3 AND c.timeframe = $4 AND c.is_current = true",
                WIDE_SELECT
            );

            let row = sqlx::query_as::<_, WideStatRow>(&sql)
                .bind(network)
                .bind(exchange)
                .bind(perp_id)
                .bind(tf_str)
                .fetch_optional(self.executor)
                .await?;

            Ok(row.map(|r| r.into_windowed(timeframe)))
        }
    }
}
