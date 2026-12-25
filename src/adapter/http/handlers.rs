use axum::extract::rejection::{JsonRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::Json;

use crate::adapter::http::auth::AuthUser;
use crate::adapter::http::dto::{
    header_request_id, parse_uuid, HealthResponse, ListSmithsQuery, UpdateAvailabilityBody,
    UpdateSmithProfileBody,
};
use crate::adapter::http::error::ApiError;
use crate::adapter::http::router::AppState;
use crate::domain::errors::DomainError;
use crate::domain::model::{Smith, SmithPage};

fn unwrap_json<T>(
    body: Result<Json<T>, JsonRejection>,
    req_id: &Option<String>,
) -> Result<T, ApiError> {
    body.map(|Json(v)| v).map_err(|e| {
        ApiError::new(
            DomainError::Validation(format!("invalid json body: {}", e.body_text())),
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
    query: Result<Query<ListSmithsQuery>, QueryRejection>,
) -> Result<Json<SmithPage>, ApiError> {
    let req_id = Some(auth.request_id.clone());
    let Query(query) = query.map_err(|rejection| {
        ApiError::new(
            DomainError::Validation(rejection.body_text()),
            req_id.clone(),
        )
    })?;
    let filter = query.into_filter(&req_id)?;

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
    body: Result<Json<UpdateSmithProfileBody>, JsonRejection>,
) -> Result<Json<Smith>, ApiError> {
    let req_id = Some(auth.request_id.clone());
    let identity_id = parse_uuid(&raw_id, &req_id)?;
    let payload = unwrap_json(body, &req_id)?;

    let smith = state
        .smith_service
        .update_profile(&auth.claims, identity_id, payload.into(), auth.request_id)
        .await
        .map_err(|e| ApiError::new(e, req_id))?;

    Ok(Json(smith))
}

pub async fn update_smith_availability(
    State(state): State<AppState>,
    auth: AuthUser,
    Path(raw_id): Path<String>,
    body: Result<Json<UpdateAvailabilityBody>, JsonRejection>,
) -> Result<Json<Smith>, ApiError> {
    let req_id = Some(auth.request_id.clone());
    let identity_id = parse_uuid(&raw_id, &req_id)?;
    let payload = unwrap_json(body, &req_id)?;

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
