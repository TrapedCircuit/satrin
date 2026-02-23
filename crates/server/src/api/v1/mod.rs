mod books;
mod candles;
mod holders;
mod leaderboard;
mod liquidation;
mod market;
mod perp;
mod spot;

use axum::{Router, extract::State, routing::get};
pub use books::{get_perp_books, get_spot_books};
pub use candles::{get_perp_candles, get_spot_candles};
pub use holders::get_perp_holders;
pub use liquidation::get_perp_liquidation;
pub use market::{get_perp_asset_detail, get_perps, get_spots, get_token_detail};
pub use perp::{get_perp_info, get_perp_list_by_asset_id};
pub use spot::{get_pool_info, get_pool_list_by_token_id};

use crate::{
    api::types::{ApiResponse, AppResult},
    models::{Resourcer, health::HealthStatus},
};

pub async fn health(State(state): State<Resourcer>) -> AppResult<ApiResponse<HealthStatus>> {
    let health_status = state.health_check().await;
    Ok(ApiResponse::success(health_status))
}

pub fn router(storage_state: Resourcer) -> Router {
    let v1_routes = public();
    Router::<Resourcer>::new().nest("/api/v1", v1_routes).with_state(storage_state)
}

fn public() -> Router<Resourcer> {
    Router::<Resourcer>::new()
        .route("/health", get(health))
        // Perps
        .route("/perps", get(get_perps))
        .route("/perps/asset/{network}/{asset_id}", get(get_perp_asset_detail))
        .route("/perps/asset/{network}/{asset_id}/markets", get(get_perp_list_by_asset_id))
        .route("/perps/{exchange}/{perp_id}/info", get(get_perp_info))
        .route("/perps/{exchange}/{perp_id}/books", get(get_perp_books))
        .route("/perps/{exchange}/{perp_id}/candles", get(get_perp_candles))
        .route("/perps/{exchange}/{perp_id}/liquidation", get(get_perp_liquidation))
        .route("/perps/{exchange}/{perp_id}/holders", get(get_perp_holders))
        // Spots
        .route("/spots", get(get_spots))
        .route("/spots/token/{network}/{token_id}", get(get_token_detail))
        .route("/spots/token/{network}/{token_id}/markets", get(get_pool_list_by_token_id))
        .route("/spots/{exchange}/{pool_id}/info", get(get_pool_info))
        .route("/spots/{exchange}/{pair_id}/books", get(get_spot_books))
        .route("/spots/{exchange}/{pair_id}/candles", get(get_spot_candles))
}
