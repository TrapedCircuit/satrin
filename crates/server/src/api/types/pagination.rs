use serde::Serialize;

/// Pagination response metadata.
#[derive(Debug, Clone, Serialize)]
pub struct PaginationMeta {
    /// Number of items per page.
    pub limit: i64,
    /// Number of items to skip.
    pub offset: i64,
    /// Total count (optional, some queries may skip this for performance).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total: Option<i64>,
    /// Whether there are more items available.
    pub has_more: bool,
}

impl PaginationMeta {
    /// Build pagination metadata from query parameters and result.
    pub fn new(limit: i64, offset: i64, total: Option<i64>, result_count: usize) -> Self {
        let has_more = match total {
            Some(t) => offset + limit < t,
            None => result_count as i64 >= limit,
        };
        Self { limit, offset, total, has_more }
    }

    /// Simple build: only limit and offset, no total.
    #[allow(unused)]
    pub fn simple(limit: i64, offset: i64, result_count: usize) -> Self {
        Self::new(limit, offset, None, result_count)
    }
}
