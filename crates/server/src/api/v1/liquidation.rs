use axum::extract::{Path, State};
use satrin_core::schema::{network::Exchanges, perps::liquidation::PerpLiquidations};

use crate::{
    api::types::{ApiResponse, AppError, AppResult, CacheControl, response::CachedResponse},
    models::Resourcer,
};

pub async fn get_perp_liquidation(
    State(state): State<Resourcer>,
    Path((exchange, perp_id)): Path<(String, String)>,
) -> AppResult<CachedResponse<PerpLiquidations>> {
    let exchange = Exchanges::from_exchange_name(exchange.as_str())
        .ok_or_else(|| AppError::BadRequest(format!("invalid exchange: {}", exchange)))?;

    let perp_liquidation =
        state.redis.get_liquidation(exchange.as_str(), &perp_id).await?.ok_or_else(|| {
            AppError::NotFound(format!(
                "perp liquidation not found for exchange: {}, perp_id: {}",
                exchange.as_str(),
                perp_id
            ))
        })?;

    Ok(ApiResponse::success(perp_liquidation).with_cache(CacheControl::no_cache().with_cdn(30)))
}
