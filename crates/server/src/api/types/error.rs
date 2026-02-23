use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use satrin_core::datahub::error::DataProviderError;
use thiserror::Error;

use super::response::ApiResponse;

/// Application-level error type.
///
/// Implements the `IntoResponse` trait for use as handler return type.
/// Errors are automatically converted to a unified JSON response format.
///
/// # Error Categories
///
/// ## Client Errors (4xx)
/// - `BadRequest` - Malformed request
/// - `Unauthorized` - Not authenticated
/// - `Forbidden` - No permission
/// - `NotFound` - Resource not found
/// - `MethodNotAllowed` - HTTP method not allowed
/// - `Conflict` - Resource conflict
/// - `Gone` - Resource permanently deleted
/// - `PayloadTooLarge` - Request body too large
/// - `UnsupportedMediaType` - Unsupported media type
/// - `UnprocessableEntity` - Business rule validation failed
/// - `RateLimited` - Too many requests
///
/// ## Server Errors (5xx)
/// - `Internal` - Internal error
/// - `DataProvider` - Database/cache/storage error
/// - `ExternalService` - External service error
/// - `ServiceUnavailable` - Service temporarily unavailable
/// - `Timeout` - Operation timed out
#[derive(Debug, Error)]
#[allow(dead_code)]
pub enum AppError {
    // ==================== Client Errors (4xx) ====================
    /// Malformed request (e.g., JSON parse failure, missing required fields)
    #[error("Bad request: {0}")]
    BadRequest(String),

    /// Not authenticated (not logged in or token invalid/expired)
    #[error("Unauthorized: {0}")]
    Unauthorized(String),

    /// Access forbidden (authenticated but no permission to access resource)
    #[error("Forbidden: {0}")]
    Forbidden(String),

    /// Resource not found
    #[error("Not found: {0}")]
    NotFound(String),

    /// HTTP method not allowed
    #[error("Method not allowed: {0}")]
    MethodNotAllowed(String),

    /// Resource conflict (e.g., creating existing resource, concurrent update conflict)
    #[error("Conflict: {0}")]
    Conflict(String),

    /// Resource permanently deleted (unlike NotFound, indicates resource once existed)
    #[error("Gone: {0}")]
    Gone(String),

    /// Precondition failed (e.g., If-Match header mismatch)
    #[error("Precondition failed: {0}")]
    PreconditionFailed(String),

    /// Request body too large
    #[error("Payload too large: {0}")]
    PayloadTooLarge(String),

    /// Unsupported media type
    #[error("Unsupported media type: {0}")]
    UnsupportedMediaType(String),

    /// Semantic error / business rule validation failed.
    /// Unlike BadRequest: request format is correct but doesn't satisfy business rules.
    #[error("Unprocessable entity: {0}")]
    UnprocessableEntity(String),

    /// Too many requests
    #[error("Rate limit exceeded: {0}")]
    RateLimited(String),

    // ==================== Server Errors (5xx) ====================
    /// Internal server error (generic)
    #[error("Internal error: {0}")]
    Internal(#[from] anyhow::Error),

    /// Data provider error (database, cache, storage)
    #[error("Data provider error: {0}")]
    DataProvider(#[from] DataProviderError),

    /// External service error (e.g., third-party API call failed)
    #[error("External service error: {0}")]
    ExternalService(String),

    /// Feature not implemented
    #[error("Not implemented: {0}")]
    NotImplemented(String),

    /// Service temporarily unavailable (e.g., maintenance, overloaded)
    #[error("Service unavailable: {0}")]
    ServiceUnavailable(String),

    /// Operation timed out
    #[error("Timeout: {0}")]
    Timeout(String),
}

impl AppError {
    /// Get the HTTP status code for this error.
    pub fn status_code(&self) -> StatusCode {
        match self {
            // 4xx Client Errors
            AppError::BadRequest(_) => StatusCode::BAD_REQUEST,
            AppError::Unauthorized(_) => StatusCode::UNAUTHORIZED,
            AppError::Forbidden(_) => StatusCode::FORBIDDEN,
            AppError::NotFound(_) => StatusCode::NOT_FOUND,
            AppError::MethodNotAllowed(_) => StatusCode::METHOD_NOT_ALLOWED,
            AppError::Conflict(_) => StatusCode::CONFLICT,
            AppError::Gone(_) => StatusCode::GONE,
            AppError::PreconditionFailed(_) => StatusCode::PRECONDITION_FAILED,
            AppError::PayloadTooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
            AppError::UnsupportedMediaType(_) => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            AppError::UnprocessableEntity(_) => StatusCode::UNPROCESSABLE_ENTITY,
            AppError::RateLimited(_) => StatusCode::TOO_MANY_REQUESTS,
            // 5xx Server Errors
            AppError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
            AppError::DataProvider(_) => StatusCode::INTERNAL_SERVER_ERROR,
            AppError::ExternalService(_) => StatusCode::BAD_GATEWAY,
            AppError::NotImplemented(_) => StatusCode::NOT_IMPLEMENTED,
            AppError::ServiceUnavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            AppError::Timeout(_) => StatusCode::GATEWAY_TIMEOUT,
        }
    }

    /// Get the machine-readable error code.
    pub fn error_code(&self) -> &'static str {
        match self {
            // 4xx Client Errors
            AppError::BadRequest(_) => "BAD_REQUEST",
            AppError::Unauthorized(_) => "UNAUTHORIZED",
            AppError::Forbidden(_) => "FORBIDDEN",
            AppError::NotFound(_) => "NOT_FOUND",
            AppError::MethodNotAllowed(_) => "METHOD_NOT_ALLOWED",
            AppError::Conflict(_) => "CONFLICT",
            AppError::Gone(_) => "GONE",
            AppError::PreconditionFailed(_) => "PRECONDITION_FAILED",
            AppError::PayloadTooLarge(_) => "PAYLOAD_TOO_LARGE",
            AppError::UnsupportedMediaType(_) => "UNSUPPORTED_MEDIA_TYPE",
            AppError::UnprocessableEntity(_) => "UNPROCESSABLE_ENTITY",
            AppError::RateLimited(_) => "RATE_LIMITED",
            // 5xx Server Errors
            AppError::Internal(_) => "INTERNAL_ERROR",
            AppError::DataProvider(_) => "DATA_PROVIDER_ERROR",
            AppError::ExternalService(_) => "EXTERNAL_SERVICE_ERROR",
            AppError::NotImplemented(_) => "NOT_IMPLEMENTED",
            AppError::ServiceUnavailable(_) => "SERVICE_UNAVAILABLE",
            AppError::Timeout(_) => "TIMEOUT",
        }
    }

    /// Get the user-visible error message.
    ///
    /// For server errors (5xx), internal details are hidden from the client.
    pub fn user_message(&self) -> String {
        match self {
            // 4xx - Show specific info to user
            AppError::BadRequest(msg) |
            AppError::Unauthorized(msg) |
            AppError::Forbidden(msg) |
            AppError::NotFound(msg) |
            AppError::MethodNotAllowed(msg) |
            AppError::Conflict(msg) |
            AppError::Gone(msg) |
            AppError::PreconditionFailed(msg) |
            AppError::PayloadTooLarge(msg) |
            AppError::UnsupportedMediaType(msg) |
            AppError::UnprocessableEntity(msg) |
            AppError::RateLimited(msg) => msg.clone(),

            // 5xx - Hide internal details
            AppError::Internal(_) => "An internal error occurred".to_string(),
            AppError::DataProvider(_) => "A data provider error occurred".to_string(),
            AppError::ExternalService(_) => "An external service error occurred".to_string(),
            AppError::NotImplemented(msg) => msg.clone(),
            AppError::ServiceUnavailable(msg) => msg.clone(),
            AppError::Timeout(_) => "The operation timed out".to_string(),
        }
    }

    /// Check if this is a client error (4xx).
    #[allow(dead_code)]
    pub fn is_client_error(&self) -> bool {
        self.status_code().is_client_error()
    }

    /// Check if this is a server error (5xx).
    #[allow(dead_code)]
    pub fn is_server_error(&self) -> bool {
        self.status_code().is_server_error()
    }

    /// Check if the error is retryable.
    ///
    /// Some errors are transient and clients can retry.
    #[allow(dead_code)]
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            AppError::ServiceUnavailable(_) |
                AppError::Timeout(_) |
                AppError::RateLimited(_) |
                AppError::ExternalService(_)
        )
    }
}

// ==================== Convenience Constructors ====================

#[allow(dead_code)]
impl AppError {
    /// Create a BadRequest error.
    pub fn bad_request(msg: impl Into<String>) -> Self {
        Self::BadRequest(msg.into())
    }

    /// Create an Unauthorized error.
    pub fn unauthorized(msg: impl Into<String>) -> Self {
        Self::Unauthorized(msg.into())
    }

    /// Create a Forbidden error.
    pub fn forbidden(msg: impl Into<String>) -> Self {
        Self::Forbidden(msg.into())
    }

    /// Create a NotFound error.
    pub fn not_found(msg: impl Into<String>) -> Self {
        Self::NotFound(msg.into())
    }

    /// Create a Conflict error.
    pub fn conflict(msg: impl Into<String>) -> Self {
        Self::Conflict(msg.into())
    }

    /// Create an UnprocessableEntity error (business rule validation failed).
    pub fn unprocessable(msg: impl Into<String>) -> Self {
        Self::UnprocessableEntity(msg.into())
    }

    /// Create a RateLimited error.
    pub fn rate_limited(msg: impl Into<String>) -> Self {
        Self::RateLimited(msg.into())
    }

    /// Create an ExternalService error.
    pub fn external_service(msg: impl Into<String>) -> Self {
        Self::ExternalService(msg.into())
    }

    /// Create a ServiceUnavailable error.
    pub fn service_unavailable(msg: impl Into<String>) -> Self {
        Self::ServiceUnavailable(msg.into())
    }

    /// Create a Timeout error.
    pub fn timeout(msg: impl Into<String>) -> Self {
        Self::Timeout(msg.into())
    }

    /// Create an Internal error from any error type.
    pub fn internal(err: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Internal(anyhow::Error::from(err))
    }

    /// Create an Internal error from a string message.
    pub fn internal_msg(msg: impl Into<String>) -> Self {
        Self::Internal(anyhow::anyhow!("{}", msg.into()))
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        // Choose log level based on error type
        match &self {
            // 5xx errors use error level
            AppError::Internal(e) => {
                tracing::error!(error = ?e, "Internal error occurred");
            }
            AppError::DataProvider(e) => {
                tracing::error!(error = ?e, "Data provider error occurred");
            }
            AppError::ExternalService(msg) => {
                tracing::error!(error = %msg, "External service error occurred");
            }
            AppError::Timeout(msg) => {
                tracing::warn!(error = %msg, "Timeout occurred");
            }
            AppError::ServiceUnavailable(msg) => {
                tracing::warn!(error = %msg, "Service unavailable");
            }
            // 4xx errors use debug/warn level
            AppError::Unauthorized(_) | AppError::Forbidden(_) => {
                tracing::warn!(error = %self, "Auth error");
            }
            AppError::RateLimited(_) => {
                tracing::warn!(error = %self, "Rate limit hit");
            }
            _ => {
                tracing::debug!(error = %self, "Client error");
            }
        }

        let status = self.status_code();
        let body = ApiResponse::<()>::error(self.error_code(), self.user_message());

        (status, Json(body)).into_response()
    }
}

/// Result type alias to simplify handler return types.
pub type AppResult<T> = Result<T, AppError>;

// ==================== From implementations for common errors ====================

impl From<std::io::Error> for AppError {
    fn from(err: std::io::Error) -> Self {
        AppError::Internal(anyhow::Error::from(err))
    }
}

impl From<serde_json::Error> for AppError {
    fn from(err: serde_json::Error) -> Self {
        AppError::BadRequest(format!("JSON error: {}", err))
    }
}

impl From<std::num::ParseIntError> for AppError {
    fn from(err: std::num::ParseIntError) -> Self {
        AppError::BadRequest(format!("Invalid number: {}", err))
    }
}

impl From<std::num::ParseFloatError> for AppError {
    fn from(err: std::num::ParseFloatError) -> Self {
        AppError::BadRequest(format!("Invalid number: {}", err))
    }
}

impl From<uuid::Error> for AppError {
    fn from(err: uuid::Error) -> Self {
        AppError::BadRequest(format!("Invalid UUID: {}", err))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_error_status_codes() {
        // 4xx errors
        assert_eq!(AppError::bad_request("test").status_code(), StatusCode::BAD_REQUEST);
        assert_eq!(AppError::unauthorized("test").status_code(), StatusCode::UNAUTHORIZED);
        assert_eq!(AppError::forbidden("test").status_code(), StatusCode::FORBIDDEN);
        assert_eq!(AppError::not_found("test").status_code(), StatusCode::NOT_FOUND);
        assert_eq!(AppError::conflict("test").status_code(), StatusCode::CONFLICT);
        assert_eq!(AppError::unprocessable("test").status_code(), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(AppError::rate_limited("test").status_code(), StatusCode::TOO_MANY_REQUESTS);

        // 5xx errors
        assert_eq!(AppError::internal_msg("test").status_code(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(AppError::external_service("test").status_code(), StatusCode::BAD_GATEWAY);
        assert_eq!(
            AppError::service_unavailable("test").status_code(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(AppError::timeout("test").status_code(), StatusCode::GATEWAY_TIMEOUT);
    }

    #[test]
    fn test_error_codes() {
        assert_eq!(AppError::not_found("test").error_code(), "NOT_FOUND");
        assert_eq!(AppError::bad_request("test").error_code(), "BAD_REQUEST");
        assert_eq!(AppError::unprocessable("test").error_code(), "UNPROCESSABLE_ENTITY");
    }

    #[test]
    fn test_is_retryable() {
        assert!(AppError::service_unavailable("test").is_retryable());
        assert!(AppError::timeout("test").is_retryable());
        assert!(AppError::rate_limited("test").is_retryable());
        assert!(AppError::external_service("test").is_retryable());

        assert!(!AppError::not_found("test").is_retryable());
        assert!(!AppError::bad_request("test").is_retryable());
        assert!(!AppError::internal_msg("test").is_retryable());
    }

    #[test]
    fn test_error_classification() {
        assert!(AppError::not_found("test").is_client_error());
        assert!(!AppError::not_found("test").is_server_error());

        assert!(AppError::internal_msg("test").is_server_error());
        assert!(!AppError::internal_msg("test").is_client_error());
    }
}
