use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Serialize;

use crate::domain::errors::DomainError;

#[derive(Debug, Serialize)]
pub struct ErrorResponse {
    pub code: &'static str,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
}

pub struct ApiError {
    pub error: DomainError,
    pub request_id: Option<String>,
}

impl ApiError {
    pub fn new(error: DomainError, request_id: Option<String>) -> Self {
        Self { error, request_id }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, code, message) = match self.error {
            DomainError::Validation(msg) => (StatusCode::BAD_REQUEST, "bad_request", msg),
            DomainError::Unauthorized(msg) => (StatusCode::UNAUTHORIZED, "unauthorized", msg),
            DomainError::Forbidden(msg) => (StatusCode::FORBIDDEN, "forbidden", msg),
            DomainError::NotFound => (
                StatusCode::NOT_FOUND,
                "not_found",
                "smith not found".to_string(),
            ),
            DomainError::SmithInactive => (
                StatusCode::CONFLICT,
                "smith_inactive",
                "smith is inactive and cannot be modified".to_string(),
            ),
            DomainError::Unavailable(msg) => {
                (StatusCode::SERVICE_UNAVAILABLE, "service_unavailable", msg)
            }
            DomainError::Internal(msg) => {
                tracing::error!(error = %msg, request_id = ?self.request_id, "internal server error");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal_error",
                    "internal server error".to_string(),
                )
            }
        };

        (
            status,
            Json(ErrorResponse {
                code,
                message,
                request_id: self.request_id,
            }),
        )
            .into_response()
    }
}
