use crate::{
    api::types::{ApiResponse, AppError, AppResult, PaginationMeta},
    models::Resourcer,
};
use axum::extract::{Path, Query, State};
use satrin_core::schema::{
    network::Exchanges,
    perps::perp_holder::{PerpHolderQuery as QueryFilter, PerpHolderSortBy, RawPerpHolder},
};
use serde::Deserialize;

/// Query parameters for perp holders endpoint
#[derive(Debug, Deserialize)]
pub struct PerpHoldersQuery {
    // Pagination
    pub limit: Option<i64>,
    pub offset: Option<i64>,

    // Sort options
    #[serde(default = "default_sort_by")]
    pub sort_by: String, // "ntl", "entry_px", "liq_px", "funding", "size", default: "ntl"
    #[serde(default = "default_sort_desc")]
    pub sort_desc: bool,
}

fn default_sort_by() -> String {
    "ntl".to_string()
}

const fn default_sort_desc() -> bool {
    true
}

impl PerpHoldersQuery {
    fn validate(&self) -> AppResult<()> {
        // Validate pagination
        if let Some(limit) = self.limit &&
            (limit <= 0 || limit > 50000)
        {
            return Err(AppError::BadRequest("Limit must be between 1 and 50000".to_string()));
        }

        if let Some(offset) = self.offset &&
            offset < 0
        {
            return Err(AppError::BadRequest("Offset must be non-negative".to_string()));
        }

        // Validate sort_by
        let valid_fields = ["ntl", "entry_px", "liq_px", "funding", "size"];
        if !valid_fields.contains(&self.sort_by.as_str()) {
            return Err(AppError::BadRequest(format!(
                "Invalid sort_by field. Must be one of: {}",
                valid_fields.join(", ")
            )));
        }

        Ok(())
    }

    fn as_query_filter(
        &self,
        network: impl Into<String>,
        exchange: impl Into<String>,
        perp_id: impl Into<String>,
    ) -> QueryFilter {
        QueryFilter {
            network: network.into(),
            exchange: exchange.into(),
            perp_id: perp_id.into(),
            sort_by: match self.sort_by.as_str() {
                "ntl" => PerpHolderSortBy::Ntl,
                "entry_px" => PerpHolderSortBy::EntryPx,
                "liq_px" => PerpHolderSortBy::LiqPx,
                "funding" => PerpHolderSortBy::Funding,
                "size" => PerpHolderSortBy::Size,
                _ => PerpHolderSortBy::Ntl,
            },
            sort_desc: self.sort_desc,
            limit: self.limit.unwrap_or(25000),
            offset: self.offset.unwrap_or(0),
        }
    }
}

pub async fn get_perp_holders(
    State(state): State<Resourcer>,
    Path((exchange, perp_id)): Path<(String, String)>,
    Query(query): Query<PerpHoldersQuery>,
) -> AppResult<ApiResponse<Vec<RawPerpHolder>>> {
    query.validate()?;

    let exchange = Exchanges::from_exchange_name(exchange.as_str())
        .ok_or_else(|| AppError::BadRequest(format!("invalid exchange: {}", exchange)))?;

    let network = exchange
        .get_chain()
        .ok_or_else(|| AppError::BadRequest(format!("invalid exchange: {}", exchange.as_str())))?;
    let query_filter = query.as_query_filter(network.as_str(), exchange.as_str(), &perp_id);
    let holders = state.db.query().get_perp_holders(&query_filter).await?;

    let result_count = holders.len();
    let total = state
        .db
        .query()
        .get_perp_holders_total_count(network.as_str(), exchange.as_str(), &perp_id)
        .await?;

    Ok(ApiResponse::success(holders).with_pagination(PaginationMeta::new(
        query_filter.limit,
        query_filter.offset,
        Some(total),
        result_count,
    )))
}
