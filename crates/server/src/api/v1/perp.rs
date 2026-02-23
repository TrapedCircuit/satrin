use axum::extract::{Path, State};
use satrin_core::{
    schema::{
        network::Exchanges,
        stats::{
            Windowed,
            perp::{PerpId, PerpStatistic},
        },
    },
    types::timeframe::Timeframe,
};

use crate::{
    api::types::{ApiResponse, AppError, AppResult},
    models::Resourcer,
};

/// GET /api/v1/perps/asset/{network}/{asset_id}/markets
pub async fn get_perp_list_by_asset_id(
    State(state): State<Resourcer>,
    Path((network, asset_id)): Path<(String, String)>,
) -> AppResult<ApiResponse<Vec<Windowed<PerpId, PerpStatistic>>>> {
    let stats = state
        .db
        .query()
        .get_perp_statistics_by_asset(&network, &asset_id, Timeframe::D1)
        .await
        .map_err(|e| AppError::Internal(anyhow::Error::from(e)))?;

    Ok(ApiResponse::success(stats))
}

/// GET /api/v1/perps/{exchange}/{perp_id}/info
pub async fn get_perp_info(
    State(state): State<Resourcer>,
    Path((exchange, perp_id)): Path<(String, String)>,
) -> AppResult<ApiResponse<Windowed<PerpId, PerpStatistic>>> {
    let exchange = Exchanges::from_exchange_name(&exchange)
        .ok_or_else(|| AppError::BadRequest(format!("invalid exchange: {exchange}")))?;

    let network = exchange
        .get_chain()
        .ok_or_else(|| AppError::BadRequest(format!("invalid exchange: {}", exchange.as_str())))?;

    let stat = state
        .db
        .query()
        .get_perp_statistic_by_id(network.as_str(), exchange.as_str(), &perp_id, Timeframe::D1)
        .await?
        .ok_or_else(|| {
            AppError::NotFound(format!("perp not found: {}/{perp_id}", exchange.as_str()))
        })?;

    Ok(ApiResponse::success(stat))
}
