use axum::{
    Json,
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Serialize;

use super::pagination::PaginationMeta;

/// Unified API response format.
#[derive(Debug, Serialize)]
pub struct ApiResponse<T: Serialize> {
    pub success: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ApiError>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub meta: Option<ResponseMeta>,
}

/// API error details.
#[derive(Debug, Serialize)]
pub struct ApiError {
    /// Machine-readable error code, e.g., "INVALID_INPUT", "NOT_FOUND"
    pub code: String,
    /// Human-readable error message
    pub message: String,
    /// Additional error details (optional)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
}

/// Response metadata.
#[derive(Debug, Serialize)]
pub struct ResponseMeta {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pagination: Option<PaginationMeta>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
}

impl<T: Serialize> ApiResponse<T> {
    /// Create a success response.
    pub fn success(data: T) -> Self {
        Self { success: true, data: Some(data), error: None, meta: None }
    }

    /// Add pagination metadata.
    pub fn with_pagination(mut self, pagination: PaginationMeta) -> Self {
        match &mut self.meta {
            Some(meta) => meta.pagination = Some(pagination),
            None => {
                self.meta = Some(ResponseMeta { pagination: Some(pagination), request_id: None })
            }
        }
        self
    }

    /// Add request ID.
    #[allow(dead_code)]
    pub fn with_request_id(mut self, request_id: impl Into<String>) -> Self {
        match &mut self.meta {
            Some(meta) => meta.request_id = Some(request_id.into()),
            None => {
                self.meta =
                    Some(ResponseMeta { pagination: None, request_id: Some(request_id.into()) })
            }
        }
        self
    }

    /// Wrap response with CDN cache control.
    pub fn with_cache(self, cache: CacheControl) -> CachedResponse<T> {
        CachedResponse { response: self, cache }
    }
}

impl ApiResponse<()> {
    /// Create an error response.
    pub fn error(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            success: false,
            data: None,
            error: Some(ApiError { code: code.into(), message: message.into(), details: None }),
            meta: None,
        }
    }
}

impl<T: Serialize> IntoResponse for ApiResponse<T> {
    fn into_response(self) -> Response {
        let status = if self.success { StatusCode::OK } else { StatusCode::BAD_REQUEST };
        (status, Json(self)).into_response()
    }
}

/// CDN cache control configuration.
#[derive(Debug, Clone)]
pub struct CacheControl {
    /// max-age in seconds (browser cache)
    pub max_age: u32,
    /// s-maxage in seconds (CDN cache), defaults to max_age if not set
    pub s_maxage: Option<u32>,
    /// stale-while-revalidate in seconds
    pub stale_while_revalidate: Option<u32>,
    /// Whether the response is public (can be cached by CDN)
    pub public: bool,
}

impl CacheControl {
    /// No caching (private, no-store).
    pub fn no_cache() -> Self {
        Self { max_age: 0, s_maxage: None, stale_while_revalidate: None, public: false }
    }

    /// Short cache for real-time data (5s browser, 10s CDN).
    #[allow(unused)]
    pub fn realtime() -> Self {
        Self { max_age: 5, s_maxage: Some(10), stale_while_revalidate: Some(30), public: true }
    }

    /// Medium cache for semi-static data (60s browser, 300s CDN).
    #[allow(unused)]
    pub fn medium() -> Self {
        Self { max_age: 60, s_maxage: Some(300), stale_while_revalidate: Some(600), public: true }
    }

    /// Long cache for static data (1h browser, 24h CDN).
    #[allow(unused)]
    pub fn long() -> Self {
        Self {
            max_age: 3600,
            s_maxage: Some(86400),
            stale_while_revalidate: Some(86400),
            public: true,
        }
    }

    /// Custom cache duration in seconds.
    #[allow(unused)]
    pub fn seconds(max_age: u32) -> Self {
        Self { max_age, s_maxage: None, stale_while_revalidate: None, public: true }
    }

    /// Custom cache with CDN-specific duration.
    pub fn with_cdn(mut self, s_maxage: u32) -> Self {
        self.s_maxage = Some(s_maxage);
        self
    }

    /// Add stale-while-revalidate.
    #[allow(unused)]
    pub fn with_swr(mut self, swr: u32) -> Self {
        self.stale_while_revalidate = Some(swr);
        self
    }

    /// Build Cache-Control header value.
    fn to_header_value(&self) -> String {
        let mut parts = Vec::new();

        if self.public {
            parts.push("public".to_string());
        } else {
            parts.push("private".to_string());
            if self.max_age == 0 {
                parts.push("no-store".to_string());
                return parts.join(", ");
            }
        }

        parts.push(format!("max-age={}", self.max_age));

        if let Some(s_maxage) = self.s_maxage {
            parts.push(format!("s-maxage={}", s_maxage));
        }

        if let Some(swr) = self.stale_while_revalidate {
            parts.push(format!("stale-while-revalidate={}", swr));
        }

        parts.join(", ")
    }
}

/// API response with CDN cache control headers.
pub struct CachedResponse<T: Serialize> {
    pub response: ApiResponse<T>,
    pub cache: CacheControl,
}

impl<T: Serialize> IntoResponse for CachedResponse<T> {
    fn into_response(self) -> Response {
        let status = if self.response.success { StatusCode::OK } else { StatusCode::BAD_REQUEST };
        let cache_value = self.cache.to_header_value();

        let mut response = (status, Json(self.response)).into_response();
        if let Ok(value) = HeaderValue::from_str(&cache_value) {
            response.headers_mut().insert(header::CACHE_CONTROL, value);
        }
        response
    }
}
