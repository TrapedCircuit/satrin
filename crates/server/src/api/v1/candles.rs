use std::str::FromStr;

use axum::extract::{Path, Query, State};
use satrin_core::{
    schema::{network::Exchanges, ohlcv::CandleQuery},
    types::timeframe::Timeframe,
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    api::types::{ApiResponse, AppError, AppResult},
    models::Resourcer,
};

#[derive(Debug, Deserialize)]
pub struct CandleParams {
    #[serde(alias = "interval")]
    pub tf: String,
    pub start_time: Option<i64>,
    pub end_time: Option<i64>,
    pub limit: Option<u64>,
}

pub async fn get_perp_candles(
    State(state): State<Resourcer>,
    Path((exchange, perp_id)): Path<(String, String)>,
    Query(params): Query<CandleParams>,
) -> AppResult<ApiResponse<Value>> {
    let exchange = Exchanges::from_exchange_name(exchange.as_str())
        .ok_or_else(|| AppError::BadRequest(format!("invalid exchange: {}", exchange)))?;

    let network = exchange
        .get_chain()
        .ok_or_else(|| AppError::BadRequest(format!("invalid exchange: {}", exchange.as_str())))?;

    let timeframe = Timeframe::from_str(&params.tf)
        .map_err(|e| AppError::BadRequest(format!("invalid timeframe: {}", e)))?;

    if let (Some(st), Some(et)) = (params.start_time, params.end_time) &&
        st >= et
    {
        return Err(AppError::BadRequest("Invalid time range".to_string()));
    }

    let candle_query = CandleQuery::new(network.as_str(), exchange.as_str(), &perp_id)
        .from_time(params.start_time)
        .to_time(params.end_time)
        .limit(params.limit);

    let candles = state.clickhouse.get_perp_candles_with_fallback(timeframe, &candle_query).await?;

    // TODO(ethan): need to change this logic
    let has_more = if params.start_time.is_some() { false } else { !candles.is_empty() };

    Ok(ApiResponse::success(json!(
        {
            "data": candles,
            "has_more": has_more
        }
    )))
}

pub async fn get_spot_candles(
    State(state): State<Resourcer>,
    Path((exchange, pair_id)): Path<(String, String)>,
    Query(params): Query<CandleParams>,
) -> AppResult<ApiResponse<Value>> {
    let exchange = Exchanges::from_exchange_name(exchange.as_str())
        .ok_or_else(|| AppError::BadRequest(format!("invalid exchange: {}", exchange)))?;
    let network = exchange
        .get_chain()
        .ok_or_else(|| AppError::BadRequest(format!("invalid exchange: {}", exchange.as_str())))?;

    let timeframe = Timeframe::from_str(&params.tf)
        .map_err(|e| AppError::BadRequest(format!("invalid timeframe: {}", e)))?;

    if let (Some(st), Some(et)) = (params.start_time, params.end_time) &&
        st >= et
    {
        return Err(AppError::BadRequest("Invalid time range".to_string()));
    }

    let candle_query = CandleQuery::new(network.as_str(), exchange.as_str(), &pair_id)
        .from_time(params.start_time)
        .to_time(params.end_time)
        .limit(params.limit);

    let candles = state.clickhouse.get_spot_candles_with_fallback(timeframe, &candle_query).await?;

    // TODO(ethan): need to change this logic
    let has_more = if params.start_time.is_some() { false } else { !candles.is_empty() };

    Ok(ApiResponse::success(json!(
        {
            "data": candles,
            "has_more": has_more
        }
    )))
}
