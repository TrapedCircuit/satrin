use axum::extract::{Path, State};
use satrin_core::{
    schema::{
        network::Exchanges,
        stats::{
            Windowed,
            pool::{PoolId, PoolStatistic},
        },
    },
    types::timeframe::Timeframe,
};

use crate::{
    api::types::{ApiResponse, AppError, AppResult},
    models::Resourcer,
};

/// GET /api/v1/spots/token/{network}/{token_id}/markets
pub async fn get_pool_list_by_token_id(
    State(state): State<Resourcer>,
    Path((network, token_id)): Path<(String, String)>,
) -> AppResult<ApiResponse<Vec<Windowed<PoolId, PoolStatistic>>>> {
    let stats = state
        .db
        .query()
        .get_pool_statistics_by_token(&network, &token_id, Timeframe::D1)
        .await
        .map_err(|e| AppError::Internal(anyhow::Error::from(e)))?;

    Ok(ApiResponse::success(stats))
}

/// GET /api/v1/spots/{exchange}/{pool_id}/info
pub async fn get_pool_info(
    State(state): State<Resourcer>,
    Path((exchange, pool_id)): Path<(String, String)>,
) -> AppResult<ApiResponse<Windowed<PoolId, PoolStatistic>>> {
    let exchange = Exchanges::from_exchange_name(&exchange)
        .ok_or_else(|| AppError::BadRequest(format!("invalid exchange: {exchange}")))?;

    let network = exchange
        .get_chain()
        .ok_or_else(|| AppError::BadRequest(format!("invalid exchange: {}", exchange.as_str())))?;

    let stat = state
        .db
        .query()
        .get_pool_statistic_by_id(network.as_str(), exchange.as_str(), &pool_id, Timeframe::D1)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("pool not found: {pool_id}")))?;

    Ok(ApiResponse::success(stat))
}
