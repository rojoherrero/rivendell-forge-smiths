use std::sync::Arc;

use async_trait::async_trait;
use axum::http::HeaderName;
use axum::middleware;
use axum::routing::{get, put};
use axum::Router;
use tower_http::request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer};
use uuid::Uuid;

use crate::adapter::http::handlers;
use crate::adapter::http::tracing_mw::trace_http_request;
use crate::app::smith_service::SmithService;
use crate::domain::errors::DomainError;
use crate::domain::model::{
    Availability, Claims, ListSmithsFilter, ProfilePatch, Smith, SmithPage,
};
use crate::domain::ports::{ReadinessChecker, TokenVerifier};

/// Narrow DIP port consumed by the HTTP adapter.
#[async_trait]
pub trait SmithUseCases: Send + Sync {
    async fn list_smiths(
        &self,
        caller: &Claims,
        filter: ListSmithsFilter,
    ) -> Result<SmithPage, DomainError>;

    async fn get_smith(&self, caller: &Claims, identity_id: Uuid) -> Result<Smith, DomainError>;

    async fn get_my_profile(&self, caller: &Claims) -> Result<Smith, DomainError>;

    async fn update_profile(
        &self,
        caller: &Claims,
        identity_id: Uuid,
        patch: ProfilePatch,
        correlation_id: String,
    ) -> Result<Smith, DomainError>;

    async fn update_availability(
        &self,
        caller: &Claims,
        identity_id: Uuid,
        availability: Availability,
        correlation_id: String,
    ) -> Result<Smith, DomainError>;
}

#[async_trait]
impl SmithUseCases for SmithService {
    async fn list_smiths(
        &self,
        caller: &Claims,
        filter: ListSmithsFilter,
    ) -> Result<SmithPage, DomainError> {
        SmithService::list_smiths(self, caller, filter).await
    }

    async fn get_smith(&self, caller: &Claims, identity_id: Uuid) -> Result<Smith, DomainError> {
        SmithService::get_smith(self, caller, identity_id).await
    }

    async fn get_my_profile(&self, caller: &Claims) -> Result<Smith, DomainError> {
        SmithService::get_my_profile(self, caller).await
    }

    async fn update_profile(
        &self,
        caller: &Claims,
        identity_id: Uuid,
        patch: ProfilePatch,
        correlation_id: String,
    ) -> Result<Smith, DomainError> {
        SmithService::update_profile(self, caller, identity_id, patch, correlation_id).await
    }

    async fn update_availability(
        &self,
        caller: &Claims,
        identity_id: Uuid,
        availability: Availability,
        correlation_id: String,
    ) -> Result<Smith, DomainError> {
        SmithService::update_availability(self, caller, identity_id, availability, correlation_id)
            .await
    }
}

#[derive(Clone)]
pub struct AppState {
    pub smith_service: Arc<dyn SmithUseCases>,
    pub token_verifier: Arc<dyn TokenVerifier>,
    pub readiness: Arc<dyn ReadinessChecker>,
}

pub fn build_router(state: AppState) -> Router {
    let x_request_id = HeaderName::from_static("x-request-id");

    Router::new()
        .route("/healthz", get(handlers::healthz))
        .route("/readyz", get(handlers::readyz))
        .route("/v1/smiths", get(handlers::list_smiths))
        .route("/v1/smiths/me", get(handlers::get_my_profile))
        .route(
            "/v1/smiths/{identity_id}",
            get(handlers::get_smith).patch(handlers::update_smith_profile),
        )
        .route(
            "/v1/smiths/{identity_id}/availability",
            put(handlers::update_smith_availability),
        )
        .with_state(state)
        .layer(PropagateRequestIdLayer::new(x_request_id.clone()))
        .layer(middleware::from_fn(trace_http_request))
        .layer(SetRequestIdLayer::new(x_request_id, MakeRequestUuid))
}
