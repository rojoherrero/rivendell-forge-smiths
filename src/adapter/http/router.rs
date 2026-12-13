use std::sync::Arc;

use axum::http::HeaderName;
use axum::routing::{get, put};
use axum::Router;
use tower_http::request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer};
use tower_http::trace::TraceLayer;

use crate::adapter::http::handlers;
use crate::app::smith_service::SmithService;
use crate::domain::ports::{ReadinessChecker, TokenVerifier};

#[derive(Clone)]
pub struct AppState {
    pub smith_service: Arc<SmithService>,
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
        .layer(TraceLayer::new_for_http())
        .layer(SetRequestIdLayer::new(x_request_id, MakeRequestUuid))
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use chrono::Utc;
    use http_body_util::BodyExt;
    use tower::ServiceExt;
    use uuid::Uuid;

    use super::*;
    use crate::app::test_fakes::{InMemoryEventPublisher, InMemoryUnitOfWork};
    use crate::domain::errors::DomainError;
    use crate::domain::model::{Availability, Claims, Rank, Role, Smith};

    struct StaticVerifier(Claims);

    #[async_trait]
    impl TokenVerifier for StaticVerifier {
        async fn verify(&self, token: &str) -> Result<Claims, DomainError> {
            if token == "valid" {
                Ok(self.0.clone())
            } else {
                Err(DomainError::Unauthorized("bad token".to_string()))
            }
        }
    }

    struct AlwaysReady;

    #[async_trait]
    impl ReadinessChecker for AlwaysReady {
        async fn check_ready(&self) -> Result<(), DomainError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn healthz_and_auth_rbac_routing() {
        let smith_id = Uuid::new_v4();
        let uow = Arc::new(InMemoryUnitOfWork::default());
        let now = Utc::now();
        uow.seed(Smith {
            identity_id: smith_id,
            email: "celebrimbor@rivendell.elf".to_string(),
            display_name: "Celebrimbor".to_string(),
            rank: Rank::Journeyman,
            availability: Availability::Available,
            active: true,
            specialties: vec![],
            bio: String::new(),
            created_at: now,
            updated_at: now,
            deactivated_at: None,
        });

        let state = AppState {
            smith_service: Arc::new(SmithService::new(
                uow,
                Arc::new(InMemoryEventPublisher::default()),
            )),
            token_verifier: Arc::new(StaticVerifier(Claims {
                identity_id: smith_id,
                email: "celebrimbor@rivendell.elf".to_string(),
                roles: vec![Role::Smith],
            })),
            readiness: Arc::new(AlwaysReady),
        };

        let app = build_router(state);

        // /healthz returns 200 without auth
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // /v1/smiths/me without bearer returns 401
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v1/smiths/me")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

        // /v1/smiths/me with valid bearer returns 200
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v1/smiths/me")
                    .header("authorization", "Bearer valid")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.unwrap().to_bytes();
        let smith: Smith = serde_json::from_slice(&body).unwrap();
        assert_eq!(smith.identity_id, smith_id);

        // PATCH by regular smith returns 403
        let res = app
            .oneshot(
                Request::builder()
                    .method("PATCH")
                    .uri(format!("/v1/smiths/{smith_id}"))
                    .header("authorization", "Bearer valid")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"rank":"master"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
    }
}
