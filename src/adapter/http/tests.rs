use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::Utc;
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;
use uuid::Uuid;

use crate::adapter::http::router::{build_router, AppState, SmithUseCases};
use crate::app::smith_service::SmithService;
use crate::app::test_fakes::InMemoryUnitOfWork;
use crate::domain::errors::DomainError;
use crate::domain::model::{
    Availability, Claims, ListSmithsFilter, ProfilePatch, Rank, Role, Smith, SmithPage, Specialty,
};
use crate::domain::ports::{ReadinessChecker, TokenVerifier};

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

struct ConfigurableReadiness(Option<DomainError>);

#[async_trait]
impl ReadinessChecker for ConfigurableReadiness {
    async fn check_ready(&self) -> Result<(), DomainError> {
        match &self.0 {
            None => Ok(()),
            Some(DomainError::Unavailable(m)) => Err(DomainError::Unavailable(m.clone())),
            Some(other) => Err(DomainError::Internal(other.to_string())),
        }
    }
}

struct StubSmithUseCases {
    next_error: Mutex<Option<DomainError>>,
    last_correlation_id: Mutex<Option<String>>,
    last_filter: Mutex<Option<ListSmithsFilter>>,
}

impl StubSmithUseCases {
    fn failing(err: DomainError) -> Self {
        Self {
            next_error: Mutex::new(Some(err)),
            last_correlation_id: Mutex::new(None),
            last_filter: Mutex::new(None),
        }
    }

    fn take_err(&self) -> DomainError {
        self.next_error
            .lock()
            .unwrap()
            .take()
            .unwrap_or(DomainError::NotFound)
    }
}

#[async_trait]
impl SmithUseCases for StubSmithUseCases {
    async fn list_smiths(
        &self,
        _caller: &Claims,
        filter: ListSmithsFilter,
    ) -> Result<SmithPage, DomainError> {
        *self.last_filter.lock().unwrap() = Some(filter);
        Err(self.take_err())
    }

    async fn get_smith(&self, _caller: &Claims, _identity_id: Uuid) -> Result<Smith, DomainError> {
        Err(self.take_err())
    }

    async fn get_my_profile(&self, _caller: &Claims) -> Result<Smith, DomainError> {
        Err(self.take_err())
    }

    async fn update_profile(
        &self,
        _caller: &Claims,
        _identity_id: Uuid,
        _patch: ProfilePatch,
        correlation_id: String,
    ) -> Result<Smith, DomainError> {
        *self.last_correlation_id.lock().unwrap() = Some(correlation_id);
        Err(self.take_err())
    }

    async fn update_availability(
        &self,
        _caller: &Claims,
        _identity_id: Uuid,
        _availability: Availability,
        correlation_id: String,
    ) -> Result<Smith, DomainError> {
        *self.last_correlation_id.lock().unwrap() = Some(correlation_id);
        Err(self.take_err())
    }
}

fn sample_smith(id: Uuid, active: bool) -> Smith {
    let now = Utc::now();
    Smith {
        identity_id: id,
        email: "celebrimbor@rivendell.elf".to_string(),
        display_name: "Celebrimbor".to_string(),
        rank: Rank::Journeyman,
        availability: if active {
            Availability::Available
        } else {
            Availability::Unavailable
        },
        active,
        specialties: vec![Specialty::Blades],
        bio: "Master of Eregion".to_string(),
        created_at: now,
        updated_at: now,
        deactivated_at: if active { None } else { Some(now) },
    }
}

fn build_test_app(uow: Arc<InMemoryUnitOfWork>, caller: Claims) -> axum::Router {
    build_router(AppState {
        smith_service: Arc::new(SmithService::new(uow)),
        token_verifier: Arc::new(StaticVerifier(caller)),
        readiness: Arc::new(ConfigurableReadiness(None)),
    })
}

async fn read_json(res: axum::response::Response) -> Value {
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn healthz_and_readyz_cover_ok_and_unavailable_and_request_id() {
    let ok_app = build_router(AppState {
        smith_service: Arc::new(SmithService::new(Arc::new(InMemoryUnitOfWork::default()))),
        token_verifier: Arc::new(StaticVerifier(Claims {
            identity_id: Uuid::new_v4(),
            email: "e@r.elf".to_string(),
            roles: vec![Role::Steward],
        })),
        readiness: Arc::new(ConfigurableReadiness(None)),
    });

    // /healthz generates x-request-id when omitted
    let res = ok_app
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
    assert!(res.headers().get("x-request-id").is_some());
    assert_eq!(read_json(res).await["status"], "ok");

    // /readyz propagates caller x-request-id
    let res = ok_app
        .oneshot(
            Request::builder()
                .uri("/readyz")
                .header("x-request-id", "req-ready-1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.headers().get("x-request-id").unwrap(), "req-ready-1");
    assert_eq!(read_json(res).await["status"], "ok");

    // /readyz returns 503 when dependency is unavailable
    let down_app = build_router(AppState {
        smith_service: Arc::new(SmithService::new(Arc::new(InMemoryUnitOfWork::default()))),
        token_verifier: Arc::new(StaticVerifier(Claims {
            identity_id: Uuid::new_v4(),
            email: "e@r.elf".to_string(),
            roles: vec![Role::Steward],
        })),
        readiness: Arc::new(ConfigurableReadiness(Some(DomainError::Unavailable(
            "postgres unreachable".to_string(),
        )))),
    });
    let res = down_app
        .oneshot(
            Request::builder()
                .uri("/readyz")
                .header("x-request-id", "req-down-1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = read_json(res).await;
    assert_eq!(body["code"], "service_unavailable");
    assert_eq!(body["request_id"], "req-down-1");
}

#[tokio::test]
async fn auth_extractor_handles_missing_invalid_lowercase_and_bad_tokens() {
    let smith_id = Uuid::new_v4();
    let uow = Arc::new(InMemoryUnitOfWork::default());
    uow.seed(sample_smith(smith_id, true));
    let app = build_test_app(
        uow,
        Claims {
            identity_id: smith_id,
            email: "celebrimbor@rivendell.elf".to_string(),
            roles: vec![Role::Smith],
        },
    );

    // Missing header -> 401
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

    // Wrong scheme -> 401
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/smiths/me")
                .header("authorization", "Basic dXNlcjpwYXNz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    // Empty bearer token -> 401
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/smiths/me")
                .header("authorization", "Bearer   ")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    // Invalid token -> 401
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/smiths/me")
                .header("authorization", "Bearer wrong")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    // Lowercase bearer prefix -> 200
    let res = app
        .oneshot(
            Request::builder()
                .uri("/v1/smiths/me")
                .header("authorization", "bearer valid")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.into_body().collect().await.unwrap().to_bytes();
    let smith: Smith = serde_json::from_slice(&body).unwrap();
    assert_eq!(smith.identity_id, smith_id);
}

#[tokio::test]
async fn list_smiths_supports_all_filters_and_rejects_invalid_queries() {
    let active_id = Uuid::new_v4();
    let inactive_id = Uuid::new_v4();
    let uow = Arc::new(InMemoryUnitOfWork::default());
    uow.seed(sample_smith(active_id, true));
    uow.seed(sample_smith(inactive_id, false));

    let app = build_test_app(
        uow,
        Claims {
            identity_id: Uuid::new_v4(),
            email: "steward@rivendell.elf".to_string(),
            roles: vec![Role::Steward],
        },
    );

    // Valid full filter query (active=true)
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/smiths?active=true&rank=journeyman&availability=available&specialty=blades&limit=10&offset=0")
                .header("authorization", "Bearer valid")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let page: SmithPage =
        serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(page.items[0].identity_id, active_id);

    // active=false query
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/smiths?active=false")
                .header("authorization", "Bearer valid")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let page: SmithPage =
        serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(page.items[0].identity_id, inactive_id);

    // Invalid filter values -> 400
    for uri in [
        "/v1/smiths?active=maybe",
        "/v1/smiths?rank=wizard",
        "/v1/smiths?availability=flying",
        "/v1/smiths?specialty=alchemy",
        "/v1/smiths?limit=500",
        "/v1/smiths?offset=-1",
    ] {
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(uri)
                    .header("authorization", "Bearer valid")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            res.status(),
            StatusCode::BAD_REQUEST,
            "expected 400 for {uri}"
        );
    }
}

#[tokio::test]
async fn get_patch_and_availability_endpoints_cover_success_and_validation() {
    let smith_id = Uuid::new_v4();
    let uow = Arc::new(InMemoryUnitOfWork::default());
    uow.seed(sample_smith(smith_id, true));

    let steward_app = build_test_app(
        uow.clone(),
        Claims {
            identity_id: Uuid::new_v4(),
            email: "steward@rivendell.elf".to_string(),
            roles: vec![Role::Steward],
        },
    );

    // GET /v1/smiths/{id} invalid UUID -> 400
    let res = steward_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/smiths/not-a-uuid")
                .header("authorization", "Bearer valid")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // GET /v1/smiths/{id} unknown -> 404
    let res = steward_app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/smiths/{}", Uuid::new_v4()))
                .header("authorization", "Bearer valid")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);

    // GET /v1/smiths/{id} found -> 200
    let res = steward_app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/smiths/{smith_id}"))
                .header("authorization", "Bearer valid")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    // PATCH invalid UUID -> 400
    let res = steward_app
        .clone()
        .oneshot(
            Request::builder()
                .method("PATCH")
                .uri("/v1/smiths/not-a-uuid")
                .header("authorization", "Bearer valid")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"bio":"hi"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // PUT availability invalid UUID -> 400
    let res = steward_app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/v1/smiths/not-a-uuid/availability")
                .header("authorization", "Bearer valid")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"availability":"forging"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // GET /v1/smiths/me by non-worker steward -> 403
    let res = steward_app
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
    assert_eq!(res.status(), StatusCode::FORBIDDEN);

    // PATCH invalid JSON -> 400
    let res = steward_app
        .clone()
        .oneshot(
            Request::builder()
                .method("PATCH")
                .uri(format!("/v1/smiths/{smith_id}"))
                .header("authorization", "Bearer valid")
                .header("content-type", "application/json")
                .body(Body::from("{broken"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // PATCH valid profile update -> 200 + correlation_id propagated to outbox
    let res = steward_app
        .clone()
        .oneshot(
            Request::builder()
                .method("PATCH")
                .uri(format!("/v1/smiths/{smith_id}"))
                .header("authorization", "Bearer valid")
                .header("x-request-id", "req-patch-77")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"rank":"master","specialties":["mithril_work"],"bio":"Forged Narya"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let updated: Smith =
        serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(updated.rank, Rank::Master);
    assert_eq!(updated.specialties, vec![Specialty::MithrilWork]);

    // PUT availability malformed JSON -> 400
    let res = steward_app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri(format!("/v1/smiths/{smith_id}/availability"))
                .header("authorization", "Bearer valid")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"availability":"invalid"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // PUT availability valid -> 200
    let res = steward_app
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri(format!("/v1/smiths/{smith_id}/availability"))
                .header("authorization", "Bearer valid")
                .header("x-request-id", "req-avail-88")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"availability":"forging"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let updated: Smith =
        serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(updated.availability, Availability::Forging);

    let events = uow.outbox_events();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].ctx().correlation_id, "req-patch-77");
    assert_eq!(events[1].ctx().correlation_id, "req-avail-88");
}

#[tokio::test]
async fn regular_smith_patch_returns_403_and_all_domain_errors_map_correctly() {
    let smith_id = Uuid::new_v4();
    let uow = Arc::new(InMemoryUnitOfWork::default());
    uow.seed(sample_smith(smith_id, true));

    let smith_app = build_test_app(
        uow,
        Claims {
            identity_id: smith_id,
            email: "celebrimbor@rivendell.elf".to_string(),
            roles: vec![Role::Smith],
        },
    );

    let res = smith_app
        .clone()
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

    let res = smith_app
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri(format!("/v1/smiths/{}/availability", Uuid::new_v4()))
                .header("authorization", "Bearer valid")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"availability":"resting"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::FORBIDDEN);

    // Verify all DomainError variants via DIP stub
    let cases = [
        (
            DomainError::Validation("bad input".to_string()),
            StatusCode::BAD_REQUEST,
            "bad_request",
            "bad input",
        ),
        (
            DomainError::Unauthorized("expired".to_string()),
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "expired",
        ),
        (
            DomainError::Forbidden("denied".to_string()),
            StatusCode::FORBIDDEN,
            "forbidden",
            "denied",
        ),
        (
            DomainError::NotFound,
            StatusCode::NOT_FOUND,
            "not_found",
            "smith not found",
        ),
        (
            DomainError::SmithInactive,
            StatusCode::CONFLICT,
            "smith_inactive",
            "smith is inactive and cannot be modified",
        ),
        (
            DomainError::Unavailable("db down".to_string()),
            StatusCode::SERVICE_UNAVAILABLE,
            "service_unavailable",
            "db down",
        ),
        (
            DomainError::Internal("secret db error".to_string()),
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal_error",
            "internal server error",
        ),
    ];

    for (err, expected_status, expected_code, expected_msg) in cases {
        let stub = Arc::new(StubSmithUseCases::failing(err));
        let app = build_router(AppState {
            smith_service: stub,
            token_verifier: Arc::new(StaticVerifier(Claims {
                identity_id: smith_id,
                email: "e@r.elf".to_string(),
                roles: vec![Role::Steward],
            })),
            readiness: Arc::new(ConfigurableReadiness(None)),
        });

        let res = app
            .oneshot(
                Request::builder()
                    .uri(format!("/v1/smiths/{smith_id}"))
                    .header("authorization", "Bearer valid")
                    .header("x-request-id", "req-err-1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), expected_status);
        let body = read_json(res).await;
        assert_eq!(body["code"], expected_code);
        assert_eq!(body["message"], expected_msg);
        assert_eq!(body["request_id"], "req-err-1");
    }
}

#[tokio::test]
async fn http_tracing_middleware_extracts_w3c_context_skips_probes_and_marks_5xx() {
    use opentelemetry::trace::{SpanKind, Status, TracerProvider as _};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::Registry;

    crate::observability::tests::init_test_tracing();
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let tracer = provider.tracer("http-mw-test");
    let subscriber = Registry::default().with(tracing_opentelemetry::layer().with_tracer(tracer));

    let smith_id = Uuid::new_v4();
    let uow = Arc::new(InMemoryUnitOfWork::default());
    uow.seed(sample_smith(smith_id, true));
    let app = build_test_app(
        uow,
        Claims {
            identity_id: smith_id,
            email: "celebrimbor@rivendell.elf".to_string(),
            roles: vec![Role::Smith],
        },
    );

    let trace_hex = "4bf92f3577b34da6a3ce929d0e0e4736";
    let parent_span_hex = "00f067aa0ba902b7";
    let traceparent = format!("00-{trace_hex}-{parent_span_hex}-01");

    async {
        // 1. /healthz and /readyz must NOT create spans
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .header("traceparent", &traceparent)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/readyz")
                    .header("traceparent", &traceparent)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // 2. /v1/smiths/me creates SERVER span linked to incoming W3C parent
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v1/smiths/me")
                    .header("authorization", "Bearer valid")
                    .header("x-request-id", "req-otel-200")
                    .header("traceparent", &traceparent)
                    .header("tracestate", "forge=1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // 3. 5xx marks span status as ERROR
        let err_app = build_router(AppState {
            smith_service: Arc::new(StubSmithUseCases::failing(DomainError::Internal(
                "boom".to_string(),
            ))),
            token_verifier: Arc::new(StaticVerifier(Claims {
                identity_id: smith_id,
                email: "e@r.elf".to_string(),
                roles: vec![Role::Steward],
            })),
            readiness: Arc::new(ConfigurableReadiness(None)),
        });
        let res = err_app
            .oneshot(
                Request::builder()
                    .uri(format!("/v1/smiths/{smith_id}"))
                    .header("authorization", "Bearer valid")
                    .header("x-request-id", "req-otel-500")
                    .header("traceparent", &traceparent)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }
    .with_subscriber(subscriber)
    .await;

    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 2, "probes must be excluded from spans");

    let ok_span = &spans[0];
    assert_eq!(ok_span.name.as_ref(), "GET /v1/smiths/me");
    assert_eq!(ok_span.span_kind, SpanKind::Server);
    assert_eq!(ok_span.span_context.trace_id().to_string(), trace_hex);
    assert_eq!(ok_span.parent_span_id.to_string(), parent_span_hex);
    assert!(matches!(ok_span.status, Status::Unset));
    let has_attr = |span: &opentelemetry_sdk::trace::SpanData, key: &str, expected: &str| {
        span.attributes
            .iter()
            .any(|kv| kv.key.as_str() == key && kv.value.as_str() == expected)
    };
    assert!(has_attr(ok_span, "http.request.method", "GET"));
    assert!(has_attr(ok_span, "url.path", "/v1/smiths/me"));
    assert!(has_attr(ok_span, "http.response.status_code", "200"));
    assert!(has_attr(ok_span, "forge.request_id", "req-otel-200"));

    let err_span = &spans[1];
    assert_eq!(err_span.span_kind, SpanKind::Server);
    assert_eq!(err_span.span_context.trace_id().to_string(), trace_hex);
    assert!(has_attr(err_span, "http.response.status_code", "500"));
    assert!(has_attr(err_span, "forge.request_id", "req-otel-500"));
    assert!(matches!(err_span.status, Status::Error { .. }));

    let _ = provider.shutdown();
}

#[tokio::test]
async fn list_smiths_returns_uniform_api_error_json_on_query_rejection() {
    let uow = Arc::new(InMemoryUnitOfWork::default());
    let app = build_test_app(
        uow,
        Claims {
            identity_id: Uuid::new_v4(),
            email: "steward@rivendell.elf".to_string(),
            roles: vec![Role::Steward],
        },
    );

    for (uri, req_id) in [
        ("/v1/smiths?limit=abc", "req-bad-limit-1"),
        ("/v1/smiths?offset=notanumber", "req-bad-offset-2"),
    ] {
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(uri)
                    .header("authorization", "Bearer valid")
                    .header("x-request-id", req_id)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            res.status(),
            StatusCode::BAD_REQUEST,
            "expected 400 for {uri}"
        );
        let content_type = res
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        assert!(
            content_type.starts_with("application/json"),
            "expected JSON content-type for {uri}, got {content_type}"
        );
        let body = read_json(res).await;
        assert_eq!(body["code"], "bad_request");
        assert!(
            !body["message"].as_str().unwrap_or_default().is_empty(),
            "expected non-empty error message for {uri}"
        );
        assert_eq!(body["request_id"], req_id);
    }
}
