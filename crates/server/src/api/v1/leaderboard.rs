// use axum::{
//     Json,
//     extract::{Path, State},
// };
// use reqwest::StatusCode;
// use serde::Serialize;
// use satrin_core::schema::{
//     network::Networks, perps::perp_position::redis_impl::PerpTopUserState,
// };

// use crate::{api::legacy::handlers::ErrorResponse, models::StorageState};

// #[derive(Debug, Serialize)]
// pub struct PerpTopUserResponse {
//     pub perp_name: String,
//     pub user_addr: String,
//     pub ntl: f64,
//     pub is_long: bool,
//     pub entry_px: f64,
//     pub liq_px: Option<f64>,
//     pub size: f64,
//     pub funding: Option<f64>,
//     pub timestamp_millis: i64,
// }

// impl From<PerpTopUserState> for PerpTopUserResponse {
//     fn from(v: PerpTopUserState) -> Self {
//         Self {
//             perp_name: v.perp_id,
//             user_addr: v.user_address,
//             ntl: v.ntl,
//             is_long: v.size.is_sign_positive(),
//             entry_px: v.entry_px,
//             liq_px: v.liq_px,
//             size: v.size,
//             funding: v.funding,
//             timestamp_millis: v.updated_at,
//         }
//     }
// }

// /// "/api/perps/{network}/leaderboard/{perp_id}"
// #[deprecated]
// pub async fn get_perp_top_users(
//     State(state): State<StorageState>,
//     Path((network, perp_id)): Path<(Networks, String)>,
// ) -> Result<Json<Vec<PerpTopUserResponse>>, (StatusCode, Json<ErrorResponse>)> {
//     if !matches!(network, Networks::HyperCore) {
//         return Err((StatusCode::BAD_REQUEST, Json(ErrorResponse::new("Unsupported network"))));
//     }

//     let top_users = state
//         .redis_client
//         .get_perp_top_users(&perp_id)
//         .await
//         .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR,
// Json(ErrorResponse::new(e.to_string()))))?         .into_iter()
//         .map(|v| v.into())
//         .collect();
//     Ok(Json(top_users))
// }
