use axum::extract::FromRequestParts;
use axum::http::header::AUTHORIZATION;
use axum::http::request::Parts;

use crate::adapter::http::error::ApiError;
use crate::adapter::http::router::AppState;
use crate::domain::errors::DomainError;
use crate::domain::model::Claims;

pub struct AuthUser {
    pub claims: Claims,
    pub request_id: String,
}

pub fn extract_request_id(parts: &Parts) -> Option<String> {
    parts
        .headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned)
}

impl FromRequestParts<AppState> for AuthUser {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let request_id = extract_request_id(parts);

        let header_value = parts
            .headers
            .get(AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| {
                ApiError::new(
                    DomainError::Unauthorized("missing authorization header".to_string()),
                    request_id.clone(),
                )
            })?;

        let token = header_value
            .strip_prefix("Bearer ")
            .or_else(|| header_value.strip_prefix("bearer "))
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .ok_or_else(|| {
                ApiError::new(
                    DomainError::Unauthorized("invalid bearer authorization header".to_string()),
                    request_id.clone(),
                )
            })?;

        let claims = state
            .token_verifier
            .verify(token)
            .await
            .map_err(|err| ApiError::new(err, request_id.clone()))?;

        Ok(Self {
            claims,
            request_id: request_id.unwrap_or_default(),
        })
    }
}
