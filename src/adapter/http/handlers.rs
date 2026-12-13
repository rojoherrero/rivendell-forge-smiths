use std::str::FromStr;

use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::Json;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::adapter::http::auth::AuthUser;
use crate::adapter::http::error::ApiError;
use crate::adapter::http::router::AppState;
use crate::domain::errors::DomainError;
use crate::domain::model::{
    Availability, ListSmithsFilter, ProfilePatch, Rank, Smith, SmithPage, Specialty,
};

#[derive(Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
}

#[derive(Debug, Deserialize)]
pub struct ListSmithsQuery {
    pub active: Option<String>,
    pub rank: Option<String>,
    pub availability: Option<String>,
    pub specialty: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct UpdateSmithProfileBody {
    pub display_name: Option<String>,
    pub rank: Option<Rank>,
    pub specialties: Option<Vec<Specialty>>,
    pub bio: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct UpdateAvailabilityBody {
    pub availability: Availability,
}

fn header_request_id(headers: &HeaderMap) -> Option<String> {
    headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned)
}

fn parse_uuid(raw: &str, req_id: &Option<String>) -> Result<Uuid, ApiError> {
    Uuid::parse_str(raw).map_err(|_| {
        ApiError::new(
            DomainError::Validation("invalid identity_id uuid".to_string()),
            req_id.clone(),
        )
    })
}

pub async fn healthz() -> Json<HealthResponse> {
    Json(HealthResponse { status: "ok" })
}

pub async fn readyz(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<HealthResponse>, ApiError> {
    let req_id = header_request_id(&headers);
    state
        .readiness
        .check_ready()
        .await
        .map_err(|e| ApiError::new(e, req_id))?;

    Ok(Json(HealthResponse { status: "ok" }))
}

pub async fn list_smiths(
    State(state): State<AppState>,
    auth: AuthUser,
    Query(query): Query<ListSmithsQuery>,
) -> Result<Json<SmithPage>, ApiError> {
    let req_id = Some(auth.request_id.clone());

    let active = match query.active.as_deref() {
        None => None,
        Some("true") => Some(true),
        Some("false") => Some(false),
        Some(other) => {
            return Err(ApiError::new(
                DomainError::Validation(format!("invalid active filter: {other}")),
                req_id,
            ))
        }
    };

    let rank = match query.rank.as_deref() {
        None => None,
        Some(raw) => Some(Rank::from_str(raw).map_err(|e| ApiError::new(e, req_id.clone()))?),
    };

    let availability = match query.availability.as_deref() {
        None => None,
        Some(raw) => {
            Some(Availability::from_str(raw).map_err(|e| ApiError::new(e, req_id.clone()))?)
        }
    };

    let specialty = match query.specialty.as_deref() {
        None => None,
        Some(raw) => Some(Specialty::from_str(raw).map_err(|e| ApiError::new(e, req_id.clone()))?),
    };

    let filter = ListSmithsFilter {
        active,
        rank,
        availability,
        specialty,
        limit: query.limit.unwrap_or(50),
        offset: query.offset.unwrap_or(0),
    };

    let page = state
        .smith_service
        .list_smiths(&auth.claims, filter)
        .await
        .map_err(|e| ApiError::new(e, req_id))?;

    Ok(Json(page))
}

pub async fn get_my_profile(
    State(state): State<AppState>,
    auth: AuthUser,
) -> Result<Json<Smith>, ApiError> {
    let req_id = Some(auth.request_id.clone());
    let smith = state
        .smith_service
        .get_my_profile(&auth.claims)
        .await
        .map_err(|e| ApiError::new(e, req_id))?;

    Ok(Json(smith))
}

pub async fn get_smith(
    State(state): State<AppState>,
    auth: AuthUser,
    Path(raw_id): Path<String>,
) -> Result<Json<Smith>, ApiError> {
    let req_id = Some(auth.request_id.clone());
    let identity_id = parse_uuid(&raw_id, &req_id)?;

    let smith = state
        .smith_service
        .get_smith(&auth.claims, identity_id)
        .await
        .map_err(|e| ApiError::new(e, req_id))?;

    Ok(Json(smith))
}

pub async fn update_smith_profile(
    State(state): State<AppState>,
    auth: AuthUser,
    Path(raw_id): Path<String>,
    body: Result<Json<UpdateSmithProfileBody>, axum::extract::rejection::JsonRejection>,
) -> Result<Json<Smith>, ApiError> {
    let req_id = Some(auth.request_id.clone());
    let identity_id = parse_uuid(&raw_id, &req_id)?;
    let Json(payload) = body.map_err(|e| {
        ApiError::new(
            DomainError::Validation(format!("invalid json body: {}", e.body_text())),
            req_id.clone(),
        )
    })?;

    let patch = ProfilePatch {
        display_name: payload.display_name,
        rank: payload.rank,
        specialties: payload.specialties,
        bio: payload.bio,
    };

    let smith = state
        .smith_service
        .update_profile(&auth.claims, identity_id, patch, auth.request_id)
        .await
        .map_err(|e| ApiError::new(e, req_id))?;

    Ok(Json(smith))
}

pub async fn update_smith_availability(
    State(state): State<AppState>,
    auth: AuthUser,
    Path(raw_id): Path<String>,
    body: Result<Json<UpdateAvailabilityBody>, axum::extract::rejection::JsonRejection>,
) -> Result<Json<Smith>, ApiError> {
    let req_id = Some(auth.request_id.clone());
    let identity_id = parse_uuid(&raw_id, &req_id)?;
    let Json(payload) = body.map_err(|e| {
        ApiError::new(
            DomainError::Validation(format!("invalid json body: {}", e.body_text())),
            req_id.clone(),
        )
    })?;

    let smith = state
        .smith_service
        .update_availability(
            &auth.claims,
            identity_id,
            payload.availability,
            auth.request_id,
        )
        .await
        .map_err(|e| ApiError::new(e, req_id))?;

    Ok(Json(smith))
}
