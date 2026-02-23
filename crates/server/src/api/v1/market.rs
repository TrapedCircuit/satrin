use axum::extract::{Path, Query, State};
use satrin_core::{
    schema::{
        network::Networks,
        stats::{
            Windowed,
            perp_asset::{
                PerpAssetId, PerpAssetStatistic,
                pg_impl::{QueryFilters as PerpQueryFilters, SortBy as PerpSortBy},
            },
            token::{
                TokenId, TokenStatistic,
                pg_impl::{QueryFilters as SpotQueryFilters, SortBy as SpotSortBy},
            },
        },
    },
    types::{perp::PerpAssetClass, timeframe::Timeframe},
};
use serde::Deserialize;

use crate::{
    api::types::{ApiResponse, AppError, AppResult, PaginationMeta},
    models::Resourcer,
};

// ============================================================================
// Perp Market
// ============================================================================

#[derive(Debug, Deserialize)]
pub struct PerpListQuery {
    pub network: Networks,
    pub class: PerpAssetClass,
    pub sort_by: Option<String>,
    pub sort_desc: Option<bool>,
    pub limit: Option<i64>,
    #[serde(default)]
    pub offset: i64,
    pub timeframe: Option<Timeframe>,
    // Filters
    pub volume_min: Option<f64>,
    pub volume_max: Option<f64>,
    pub funding_min: Option<f64>,
    pub funding_max: Option<f64>,
    pub open_interest_min: Option<f64>,
    pub open_interest_max: Option<f64>,
}

impl PerpListQuery {
    fn limit(&self) -> i64 {
        self.limit.unwrap_or(300).clamp(1, 500)
    }

    fn timeframe(&self) -> Timeframe {
        self.timeframe.unwrap_or(Timeframe::D1)
    }

    fn query_filters(&self) -> PerpQueryFilters {
        let limit = self.limit();
        PerpQueryFilters {
            asset_class: Some(self.class.to_string()),
            volume_min: self.volume_min,
            volume_max: self.volume_max,
            funding_min: self.funding_min,
            funding_max: self.funding_max,
            open_interest_min: self.open_interest_min,
            open_interest_max: self.open_interest_max,
            sort_by: self.sort_by.as_deref().map_or(PerpSortBy::Volume, |s| match s {
                "volume" | "trend" => PerpSortBy::Volume,
                "open_interest" => PerpSortBy::OpenInterest,
                "funding" | "funding_rate" => PerpSortBy::FundingRate,
                "price_change" | "top_gainers" => PerpSortBy::PriceChange,
                _ => PerpSortBy::Volume,
            }),
            sort_desc: self.sort_desc.unwrap_or(true),
            limit: Some(limit + 1), // +1 for has_more
            offset: Some(self.offset),
            include_perps: Some(10),
        }
    }
}

/// GET /api/v1/perps
pub async fn get_perps(
    State(state): State<Resourcer>,
    Query(query): Query<PerpListQuery>,
) -> AppResult<ApiResponse<Vec<Windowed<PerpAssetId, PerpAssetStatistic>>>> {
    let limit = query.limit();
    let offset = query.offset;

    let mut stats = state
        .db
        .query()
        .get_perp_asset_statistics(query.network.as_str(), query.timeframe(), query.query_filters())
        .await
        .map_err(|e| {
            tracing::error!("Failed to get perp asset statistics: {e}");
            AppError::Internal(anyhow::Error::from(e))
        })?;

    stats.truncate(limit as usize);

    let pagination = PaginationMeta::new(limit, offset, None, stats.len());
    Ok(ApiResponse::success(stats).with_pagination(pagination))
}

/// GET /api/v1/perps/asset/{network}/{asset_id}
pub async fn get_perp_asset_detail(
    State(state): State<Resourcer>,
    Path((network, asset_id)): Path<(String, String)>,
) -> AppResult<ApiResponse<Windowed<PerpAssetId, PerpAssetStatistic>>> {
    let network = Networks::from_chain_name(&network)
        .ok_or_else(|| AppError::BadRequest(format!("invalid network: {network}")))?;

    let windowed = state
        .db
        .query()
        .get_perp_asset_statistic_by_id(network.as_str(), &asset_id, Timeframe::D1)
        .await
        .map_err(|e| AppError::Internal(anyhow::Error::from(e)))?
        .ok_or_else(|| AppError::NotFound(format!("asset not found: {asset_id}")))?;

    Ok(ApiResponse::success(windowed))
}

// ============================================================================
// Spot Market
// ============================================================================

#[derive(Debug, Deserialize)]
pub struct TokenListQuery {
    pub network: Networks,
    pub timeframe: Option<Timeframe>,
    pub sort_by: Option<SpotSortBy>,
    pub sort_desc: Option<bool>,
    pub limit: Option<i64>,
    #[serde(default)]
    pub offset: i64,
    // Filters
    pub market_cap_min: Option<f64>,
    pub market_cap_max: Option<f64>,
    pub volume_min: Option<f64>,
    pub volume_max: Option<f64>,
    pub price_change_min: Option<f64>,
    pub price_change_max: Option<f64>,
}

impl TokenListQuery {
    fn limit(&self) -> i64 {
        self.limit.unwrap_or(300).clamp(1, 500)
    }

    fn timeframe(&self) -> Timeframe {
        self.timeframe.unwrap_or(Timeframe::D1)
    }

    fn query_filters(&self) -> SpotQueryFilters {
        let limit = self.limit();
        SpotQueryFilters {
            market_cap_min: self.market_cap_min,
            market_cap_max: self.market_cap_max,
            volume_min: self.volume_min,
            volume_max: self.volume_max,
            price_change_min: self.price_change_min,
            price_change_max: self.price_change_max,
            sort_by: self.sort_by.unwrap_or(SpotSortBy::Volume),
            sort_desc: self.sort_desc.unwrap_or(true),
            limit: Some(limit + 1), // +1 for has_more
            offset: Some(self.offset),
            include_pools: Some(10),
            ..Default::default()
        }
    }
}

/// GET /api/v1/spots
pub async fn get_spots(
    State(state): State<Resourcer>,
    Query(query): Query<TokenListQuery>,
) -> AppResult<ApiResponse<Vec<Windowed<TokenId, TokenStatistic>>>> {
    let limit = query.limit();
    let offset = query.offset;

    let mut stats = state
        .db
        .query()
        .get_token_statistics(query.network.as_str(), query.timeframe(), query.query_filters())
        .await
        .map_err(|e| {
            tracing::error!("Failed to get token statistics: {e}");
            AppError::Internal(anyhow::Error::from(e))
        })?;

    stats.truncate(limit as usize);

    let pagination = PaginationMeta::new(limit, offset, None, stats.len());
    Ok(ApiResponse::success(stats).with_pagination(pagination))
}

/// GET /api/v1/spots/token/{network}/{token_id}
pub async fn get_token_detail(
    State(state): State<Resourcer>,
    Path((network, token_id)): Path<(String, String)>,
) -> AppResult<ApiResponse<Windowed<TokenId, TokenStatistic>>> {
    let network = Networks::from_chain_name(&network)
        .ok_or_else(|| AppError::BadRequest(format!("invalid network: {network}")))?;

    let windowed = state
        .db
        .query()
        .get_token_statistic_by_id(network.as_str(), &token_id, Timeframe::D1)
        .await
        .map_err(|e| AppError::Internal(anyhow::Error::from(e)))?
        .ok_or_else(|| AppError::NotFound(format!("token not found: {token_id}")))?;

    Ok(ApiResponse::success(windowed))
}
