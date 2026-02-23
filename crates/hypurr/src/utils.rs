use std::sync::{OnceLock, atomic::AtomicU64};

use bigdecimal::ToPrimitive;
use satrin_core::{
    datahub::{
        clickhouse::ClickHouseClient,
        kafka::{KafkaConfig, KafkaProducer},
        postgres::PostgresClient,
        redis::RedisClient,
    },
    provider::coinglass::CoinglassClient,
    schema::{network::Exchanges, user::activity::RawUserActivityEvent},
};
use tokio::sync::OnceCell;

use crate::config::Config;

pub const USDC_DECIMALS: u8 = 6;

pub async fn get_postgres() -> &'static PostgresClient {
    static PG: OnceCell<PostgresClient> = OnceCell::const_new();
    PG.get_or_init(|| async {
        let config = Config::get();
        PostgresClient::new(&config.pg_url, config.pg_max_connections, false)
            .await
            .expect("Failed to initialize postgres")
    })
    .await
}

pub async fn get_redis() -> &'static RedisClient {
    static REDIS: OnceCell<RedisClient> = OnceCell::const_new();
    REDIS
        .get_or_init(|| async {
            let config = Config::get();
            RedisClient::new(&config.redis_url).await.expect("Failed to initialize redis")
        })
        .await
}

pub async fn get_clickhouse() -> &'static ClickHouseClient {
    static CLICKHOUSE: OnceCell<ClickHouseClient> = OnceCell::const_new();
    CLICKHOUSE
        .get_or_init(|| async {
            let config = Config::get();
            let ch = ClickHouseClient::new(
                &config.clickhouse_url,
                &config.clickhouse_user,
                &config.clickhouse_password,
                &config.clickhouse_database,
            );
            ch.migrator().run().await.expect("Failed to run clickhouse migrations");
            ch
        })
        .await
}

pub async fn get_kafka_producer() -> &'static KafkaProducer {
    static KAFKA_CLIENT: OnceCell<KafkaProducer> = OnceCell::const_new();
    KAFKA_CLIENT
        .get_or_init(|| async {
            let config = Config::get();
            let confluent_config = KafkaConfig::confluent(
                config.kafka_bootstrap_servers.clone(),
                config.kafka_api_key.clone(),
                config.kafka_api_secret.clone(),
            );

            let kafka = KafkaProducer::new(&confluent_config).unwrap();

            // ensure topics
            kafka.ensure_topic::<RawUserActivityEvent>().await.unwrap();

            kafka
        })
        .await
}

pub fn get_coinglass_client() -> &'static CoinglassClient {
    static COINGLASS_CLIENT: OnceLock<CoinglassClient> = OnceLock::new();
    COINGLASS_CLIENT.get_or_init(|| {
        let config = Config::get();
        CoinglassClient::new(&config.coinglasuperstack_api_key)
    })
}
// }}

pub fn find_value<'a>(map: &'a rmpv::Value, key: &str) -> Option<&'a rmpv::Value> {
    map.as_map().and_then(|m| m.iter().find(|(k, _)| k.as_str() == Some(key)).map(|(_, v)| v))
}

pub fn convert_u128(val: u128, decimals: u8) -> f64 {
    (val as f64) / (10_u64.pow(decimals as u32) as f64)
}

pub fn convert_px(px: u64, sz_decimals: u8, base_decimals: u8) -> f64 {
    let sz_decimals = sz_decimals as u32;
    let base_decimals = base_decimals as u32;
    if base_decimals > sz_decimals {
        px as f64 / 10_u64.pow(base_decimals - sz_decimals) as f64
    } else {
        px as f64 * 10_u64.pow(sz_decimals - base_decimals) as f64
    }
}

// entry decimals = 6 (usdc decimals)
// sz decimals depends on perp, e.g. 5 for BTC
// entry_px = (entry / 10**6) / (sz / 10**sz_decimals) in $
// so avg = (sum(entry) / 10**6) / (sum(sz) / 10**sz_decimals) in $
// = (sum(entry) / sum(sz)) * 10**(sz_decimals - 6) in $
pub fn calc_entry_px(amt_acc: u128, sz_acc: u128, sz_decimals: u8, base_decimals: u8) -> f64 {
    if amt_acc == 0 || sz_acc == 0 {
        return 0.0;
    }
    let amt = bigdecimal::BigDecimal::from(amt_acc);
    let exp = sz_decimals as i64 - base_decimals as i64;
    let (int_val, scale) = amt.into_bigint_and_scale();
    let amt = bigdecimal::BigDecimal::from_bigint(int_val, scale - exp);
    let res = amt / sz_acc;
    res.to_f64().unwrap_or_default()
}

pub fn get_price_decimal(sz_decimals: u8) -> u8 {
    6 - sz_decimals
}

pub fn get_max_price() -> &'static AtomicU64 {
    static MAX_PRICE: OnceLock<AtomicU64> = OnceLock::new();
    MAX_PRICE.get_or_init(|| AtomicU64::new(0))
}

/// mark_px + side * margin/size*(1-level/(max-level*2))
pub fn calculate_liquidation(
    max_leverage: u64,
    entry_amount_usd: f64,
    leverage: u64,
    mark_px_usd: f64,
    is_long: bool,
    size: f64,
) -> Option<f64> {
    if leverage == 0 || max_leverage == 0 || max_leverage == 2 * leverage || leverage == 1 {
        return None;
    }

    let margin_used = entry_amount_usd / leverage as f64;
    let side = if is_long { -1.0 } else { 1.0 };
    let f = 1.0 - leverage as f64 / (max_leverage * 2) as f64;

    let liq = mark_px_usd + side * margin_used / size * f;

    Some(liq)
}

/// Convert seconds since Unix epoch to chrono UTC DateTime
pub fn secs_to_utc(secs: i64) -> Option<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::from_timestamp(secs, 0)
}

/// Convert milliseconds since Unix epoch to chrono UTC DateTime
pub fn millis_to_utc(millis: i64) -> Option<chrono::DateTime<chrono::Utc>> {
    let secs = millis / 1000;
    let nsecs = ((millis % 1000) * 1_000_000) as u32; // Convert to nanoseconds
    chrono::DateTime::from_timestamp(secs, nsecs)
}

/// builder-dex perps like "flx:TSLA"
pub fn is_builder_dex(perp_id: &str) -> bool {
    perp_id.contains(':')
}

/// builder-dex perps like "flx:TSLA" -> ("flx", "TSLA")
pub fn try_get_builder_dex(perp_id: &str) -> Option<(&str, &str)> {
    perp_id.split_once(':')
}

pub fn extract_base_symbol(perp_id: &str) -> String {
    if let Some((_, symbol)) = try_get_builder_dex(perp_id) {
        symbol.to_string()
    } else {
        perp_id.to_string()
    }
}

/// same as definination at superstack-indexer/src/hypercore/types/perp.rs
pub fn extract_exchange_and_symbol(perp_id: &str) -> (Exchanges, String) {
    if let Some((exchange_name, symbol)) = try_get_builder_dex(perp_id) &&
        let Some(exchange) = Exchanges::from_exchange_name(exchange_name)
    {
        return (exchange, symbol.to_string());
    }
    (Exchanges::HyperLiquid, perp_id.to_string())
}

/// same as definination at superstack-indexer/src/hypercore/types/perp.rs
pub fn extract_exchange_base_quote(perp_id: &str) -> (Exchanges, String, String) {
    let (exchange, base) = extract_exchange_and_symbol(perp_id);
    #[allow(unreachable_patterns)]
    match exchange {
        Exchanges::HyperLiquid => (exchange, base, "USDC".into()),
        Exchanges::TradeXYZ => (exchange, base, "USDC".into()),
        Exchanges::TradeFLX => (exchange, base, "USDH".into()),
        Exchanges::TradeVNTL => (exchange, base, "USDH".into()),
        Exchanges::TradeHYNA => (exchange, base, "USDE".into()),
        Exchanges::TradeKM => (exchange, base, "USDH".into()),
        Exchanges::TradeABCD => (exchange, base, "USDC".into()), // ? is it USDC?
        Exchanges::TradeCash => (exchange, base, "USDT".into()),
        _ => unreachable!("Invalid exchange: {}", exchange.as_str()),
    }
}
