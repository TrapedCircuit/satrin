use bigdecimal::BigDecimal;
use chrono::{DateTime, Utc};
use num_traits::FromPrimitive;

pub fn value_to_x_url(v: &serde_json::Value) -> Option<String> {
    v.as_str().map(|s| format!("https://x.com/{s}"))
}

pub fn value_to_tg_url(v: &serde_json::Value) -> Option<String> {
    v.as_str().map(|s| format!("https://t.me/{s}"))
}

pub fn value_float_to_decimal(v: &serde_json::Value) -> Option<BigDecimal> {
    v.as_f64().and_then(BigDecimal::from_f64)
}

pub fn str_to_timestamp_millis(v: &str) -> Option<i64> {
    v.parse::<DateTime<Utc>>().ok().map(|dt| dt.timestamp_millis())
}
