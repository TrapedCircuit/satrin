use axum::extract::{Path, State};
use satrin_core::schema::{
    network::Exchanges,
    orderbook::{order::Level2, snapshot::Snapshot},
};

use crate::{
    api::types::{ApiResponse, AppError, AppResult, CacheControl, response::CachedResponse},
    models::Resourcer,
};

/// Get perp books for a specific perp
pub async fn get_perp_books(
    State(state): State<Resourcer>,
    Path((exchange, perp_id)): Path<(String, String)>,
) -> AppResult<CachedResponse<Snapshot<Level2>>> {
    let exchange = Exchanges::from_exchange_name(exchange.as_str())
        .ok_or_else(|| AppError::BadRequest(format!("invalid exchange: {}", exchange)))?;
    let perp_books =
        state.redis.get_snapshot::<Level2>(exchange.as_str(), &perp_id).await?.ok_or_else(
            || {
                AppError::NotFound(format!(
                    "perp books not found for exchange: {}, perp_id: {}",
                    exchange.as_str(),
                    perp_id
                ))
            },
        )?;

    Ok(ApiResponse::success(perp_books).with_cache(CacheControl::no_cache().with_cdn(30)))
}

/// Get spot books for a specific pair
pub async fn get_spot_books(
    State(state): State<Resourcer>,
    Path((exchange, pair_id)): Path<(String, String)>,
) -> AppResult<CachedResponse<Snapshot<Level2>>> {
    let exchange = Exchanges::from_exchange_name(exchange.as_str())
        .ok_or_else(|| AppError::BadRequest(format!("invalid exchange: {}", exchange)))?;
    let spot_books =
        state.redis.get_snapshot::<Level2>(exchange.as_str(), &pair_id).await?.ok_or_else(
            || {
                AppError::NotFound(format!(
                    "spot books not found for exchange: {}, pair_id: {}",
                    exchange.as_str(),
                    pair_id
                ))
            },
        )?;

    Ok(ApiResponse::success(spot_books).with_cache(CacheControl::no_cache().with_cdn(30)))
}
