use crate::types::{orderbook::InnerOrder, trade::Side};
use bigdecimal::BigDecimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct RawOrder {
    pub user: String,
    pub oid: String,
    pub side: Side,
    pub limit_px: BigDecimal,
    pub sz: BigDecimal,
    pub timestamp: u64,
}

impl<O: InnerOrder> From<&O> for RawOrder {
    fn from(order: &O) -> Self {
        Self {
            user: order.user().to_string(),
            oid: order.oid().to_string(),
            side: order.side(),
            limit_px: order.limit_px(),
            sz: order.sz(),
            timestamp: order.timestamp(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "datahub", derive(clickhouse::Row, sqlx::FromRow))]
pub struct Level2 {
    pub px: f64,
    pub sz: f64,
    pub n: u64,
}
