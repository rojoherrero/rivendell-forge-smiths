use std::sync::Arc;
use std::time::Duration;

use async_nats::header::{HeaderMap, NATS_MESSAGE_ID};
use async_nats::jetstream::{self, consumer, stream};
use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chrono::Utc;
use futures::StreamExt;
use http_body_util::BodyExt;
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use prost::Message;
use prost_types::Timestamp;
use ring::rand::SystemRandom;
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde::Serialize;
use sqlx::PgPool;
use tokio::sync::watch;
use tower::ServiceExt;
use uuid::Uuid;

use rivendell_forge_smiths::adapter::http::router::{build_router, AppState};
use rivendell_forge_smiths::adapter::jwks::JwksTokenVerifier;
use rivendell_forge_smiths::adapter::nats::consumer::run_identity_consumer;
use rivendell_forge_smiths::adapter::nats::publisher::{ensure_smiths_stream, NatsEventPublisher};
use rivendell_forge_smiths::adapter::postgres::connect_and_migrate;
use rivendell_forge_smiths::adapter::postgres::uow::PostgresUnitOfWork;
use rivendell_forge_smiths::app::identity_sync::IdentitySyncService;
use rivendell_forge_smiths::app::smith_service::SmithService;
use rivendell_forge_smiths::config::Config;
use rivendell_forge_smiths::domain::errors::DomainError;
use rivendell_forge_smiths::domain::model::{Availability, Rank, Smith, SmithPage, Specialty};
use rivendell_forge_smiths::domain::ports::{ReadinessChecker, UnitOfWork};
use rivendell_forge_smiths::gen::forge::common::v1::EventMetadata;
use rivendell_forge_smiths::gen::forge::identity::v1 as id_pb;
use rivendell_forge_smiths::gen::forge::smiths::v1 as sm_pb;

struct TestReadiness(PgPool);

#[async_trait]
impl ReadinessChecker for TestReadiness {
    async fn check_ready(&self) -> Result<(), DomainError> {
        sqlx::query_scalar::<_, i32>("SELECT 1")
            .fetch_one(&self.0)
            .await
            .map(|_| ())
            .map_err(|e| DomainError::Unavailable(e.to_string()))
    }
}

#[derive(Serialize)]
struct JwtClaims {
    iss: String,
    aud: Vec<String>,
    sub: String,
    email: String,
    roles: Vec<String>,
    iat: i64,
    exp: i64,
}

fn sign_token(enc: &EncodingKey, kid: &str, sub: Uuid, email: &str, roles: &[&str]) -> String {
    let now = Utc::now().timestamp();
    let mut header = Header::new(Algorithm::EdDSA);
    header.kid = Some(kid.to_string());

    encode(
        &header,
        &JwtClaims {
            iss: "rivendell-forge-identity".to_string(),
            aud: vec!["rivendell-forge".to_string()],
            sub: sub.to_string(),
            email: email.to_string(),
            roles: roles.iter().map(|r| (*r).to_string()).collect(),
            iat: now,
            exp: now + 900,
        },
        enc,
    )
    .expect("sign test jwt")
}

async fn publish_identity_event(
    js: &jetstream::Context,
    subject: &str,
    event_id: Uuid,
    payload: Vec<u8>,
) {
    let mut headers = HeaderMap::new();
    headers.insert(NATS_MESSAGE_ID, event_id.to_string().as_str());
    headers.insert("X-Event-Type", subject);
    js.publish_with_headers(subject.to_string(), headers, payload.into())
        .await
        .expect("publish identity event")
        .await
        .expect("ack identity event");
}

async fn wait_for_smith<F>(pool: &PgPool, identity_id: Uuid, predicate: F) -> Smith
where
    F: Fn(&Smith) -> bool,
{
    let uow = PostgresUnitOfWork::new(pool.clone());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let mut tx = uow.begin_tx().await.expect("begin tx");
        if let Some(smith) = tx.find_by_id(identity_id).await.expect("find smith") {
            if predicate(&smith) {
                return smith;
            }
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for smith {identity_id} to reach expected state");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn cleanup_test_data(pool: &PgPool, identity_id: Uuid, event_ids: &[Uuid]) {
    let _ = sqlx::query("DELETE FROM smiths WHERE identity_id = $1")
        .bind(identity_id)
        .execute(pool)
        .await;
    for eid in event_ids {
        let _ = sqlx::query("DELETE FROM processed_events WHERE event_id = $1")
            .bind(eid)
            .execute(pool)
            .await;
    }
}

#[tokio::test]
#[ignore = "requires local Podman Compose Postgres + NATS"]
async fn smiths_end_to_end_postgres_nats_and_http() {
    let cfg = Config::from_env();
    let pool = connect_and_migrate(&cfg.database_url)
        .await
        .expect("connect and migrate smiths schema");

    // Verify Postgres schema isolation: smiths_user must NOT be able to query identity.identities.
    let isolation_res = sqlx::query("SELECT 1 FROM identity.identities LIMIT 1")
        .execute(&pool)
        .await;
    assert!(
        isolation_res.is_err(),
        "smiths_user should be denied access to identity schema"
    );

    let nats_client = async_nats::connect(&cfg.nats_url)
        .await
        .expect("connect to NATS");
    let js = jetstream::new(nats_client);

    // Ensure both streams exist for the integration test.
    js.get_or_create_stream(stream::Config {
        name: cfg.identity_stream_name.clone(),
        subjects: vec!["forge.identity.v1.>".to_string()],
        ..Default::default()
    })
    .await
    .expect("ensure FORGE_IDENTITY stream");

    ensure_smiths_stream(&js, &cfg.smiths_stream_name)
        .await
        .expect("ensure FORGE_SMITHS stream");

    // Generate Ed25519 keypair for stateless JWT verification.
    let rng = SystemRandom::new();
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
    let pair = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
    let pub_b64 = URL_SAFE_NO_PAD.encode(pair.public_key().as_ref());
    let enc_key = EncodingKey::from_ed_der(pkcs8.as_ref());

    let verifier = Arc::new(
        JwksTokenVerifier::from_static_keys(
            cfg.jwt_issuer.clone(),
            cfg.jwt_audience.clone(),
            vec![("int-key".to_string(), pub_b64)],
        )
        .unwrap(),
    );

    let uow = Arc::new(PostgresUnitOfWork::new(pool.clone()));
    let publisher = Arc::new(NatsEventPublisher::new(js.clone()));
    let smith_service = Arc::new(SmithService::new(uow.clone(), publisher.clone()));
    let sync_service = Arc::new(IdentitySyncService::new(uow, publisher));

    let test_consumer_name = format!("smiths-int-{}", Uuid::new_v4().simple());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let consumer_task = tokio::spawn(run_identity_consumer(
        js.clone(),
        cfg.identity_stream_name.clone(),
        test_consumer_name.clone(),
        sync_service.clone(),
        shutdown_rx,
    ));

    let app = build_router(AppState {
        smith_service,
        token_verifier: verifier,
        readiness: Arc::new(TestReadiness(pool.clone())),
    });

    let smith_id = Uuid::new_v4();
    let steward_id = Uuid::new_v4();
    let other_smith_id = Uuid::new_v4();
    let ev_created = Uuid::now_v7();
    let ev_deactivated = Uuid::now_v7();

    let steward_jwt = sign_token(
        &enc_key,
        "int-key",
        steward_id,
        "elrond@rivendell.elf",
        &["steward"],
    );
    let smith_jwt = sign_token(
        &enc_key,
        "int-key",
        smith_id,
        "celebrimbor@rivendell.elf",
        &["smith"],
    );
    let other_smith_jwt = sign_token(
        &enc_key,
        "int-key",
        other_smith_id,
        "enerdhil@rivendell.elf",
        &["smith"],
    );

    // Subscribe to FORGE_SMITHS events created from now on.
    let smiths_stream = js
        .get_stream(&cfg.smiths_stream_name)
        .await
        .expect("get FORGE_SMITHS stream");
    let observer = smiths_stream
        .create_consumer(consumer::pull::Config {
            filter_subject: "forge.smiths.v1.>".to_string(),
            deliver_policy: consumer::DeliverPolicy::New,
            ..Default::default()
        })
        .await
        .expect("create observer consumer");
    let mut observer_msgs = observer.messages().await.expect("observer stream");

    // 1. Publish IdentityCreated (smith) to FORGE_IDENTITY.
    let now_pb = Timestamp {
        seconds: Utc::now().timestamp(),
        nanos: 0,
    };
    let created_pb = id_pb::IdentityCreated {
        metadata: Some(EventMetadata {
            event_id: ev_created.to_string(),
            event_type: "forge.identity.v1.created".to_string(),
            occurred_at: Some(now_pb),
            producer: "rivendell-forge-identity".to_string(),
            correlation_id: "int-test-1".to_string(),
            causation_id: String::new(),
        }),
        identity_id: smith_id.to_string(),
        email: "celebrimbor@rivendell.elf".to_string(),
        display_name: "Celebrimbor".to_string(),
        roles: vec![id_pb::Role::Smith as i32],
    };
    publish_identity_event(
        &js,
        "forge.identity.v1.created",
        ev_created,
        created_pb.encode_to_vec(),
    )
    .await;

    // Wait for Rust consumer to provision the smith in Postgres.
    let provisioned = wait_for_smith(&pool, smith_id, |s| s.active).await;
    assert_eq!(provisioned.display_name, "Celebrimbor");
    assert_eq!(provisioned.rank, Rank::Journeyman);
    assert_eq!(provisioned.availability, Availability::Available);

    // Verify transactional idempotency: directly re-handling the same event_id returns false.
    let dup = sync_service
        .handle_event(
            rivendell_forge_smiths::adapter::nats::codec::decode_identity_event(
                "forge.identity.v1.created",
                &created_pb.encode_to_vec(),
            )
            .unwrap(),
        )
        .await
        .expect("duplicate handling should succeed");
    assert!(
        !dup,
        "duplicate event_id must be skipped via processed_events"
    );

    // 2. Steward enriches profile via PATCH /v1/smiths/{id}.
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PATCH")
                .uri(format!("/v1/smiths/{smith_id}"))
                .header("authorization", format!("Bearer {steward_jwt}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"rank":"master","specialties":["blades","mithril_work"],"bio":"Master of Eregion"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.into_body().collect().await.unwrap().to_bytes();
    let enriched: Smith = serde_json::from_slice(&body).unwrap();
    assert_eq!(enriched.rank, Rank::Master);
    assert_eq!(
        enriched.specialties,
        vec![Specialty::Blades, Specialty::MithrilWork]
    );

    // 3. List smiths filtered by active=true & specialty=mithril_work.
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/smiths?active=true&specialty=mithril_work")
                .header("authorization", format!("Bearer {smith_jwt}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.into_body().collect().await.unwrap().to_bytes();
    let page: SmithPage = serde_json::from_slice(&body).unwrap();
    assert!(page.items.iter().any(|s| s.identity_id == smith_id));

    // 4. Smith updates own availability -> 200; other smith -> 403.
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri(format!("/v1/smiths/{smith_id}/availability"))
                .header("authorization", format!("Bearer {smith_jwt}"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"availability":"forging"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri(format!("/v1/smiths/{smith_id}/availability"))
                .header("authorization", format!("Bearer {other_smith_jwt}"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"availability":"resting"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::FORBIDDEN);

    // 5. Publish IdentityDeactivated and verify async sync + 409 Conflict on update.
    let deactivated_pb = id_pb::IdentityDeactivated {
        metadata: Some(EventMetadata {
            event_id: ev_deactivated.to_string(),
            event_type: "forge.identity.v1.deactivated".to_string(),
            occurred_at: Some(now_pb),
            producer: "rivendell-forge-identity".to_string(),
            correlation_id: "int-test-2".to_string(),
            causation_id: String::new(),
        }),
        identity_id: smith_id.to_string(),
        reason: "Sailed west".to_string(),
    };
    publish_identity_event(
        &js,
        "forge.identity.v1.deactivated",
        ev_deactivated,
        deactivated_pb.encode_to_vec(),
    )
    .await;

    let deactivated = wait_for_smith(&pool, smith_id, |s| !s.active).await;
    assert_eq!(deactivated.availability, Availability::Unavailable);
    assert!(deactivated.deactivated_at.is_some());

    let res = app
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri(format!("/v1/smiths/{smith_id}/availability"))
                .header("authorization", format!("Bearer {steward_jwt}"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"availability":"available"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CONFLICT);

    // 6. Verify all 4 Protobuf events arrived on FORGE_SMITHS for this smith_id.
    let mut seen_subjects = Vec::new();
    let collect_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while seen_subjects.len() < 4 {
        let remaining = collect_deadline.saturating_duration_since(tokio::time::Instant::now());
        let next = tokio::time::timeout(remaining, observer_msgs.next())
            .await
            .expect("timed out waiting for FORGE_SMITHS events")
            .expect("observer stream ended")
            .expect("observer message error");
        let subject = next.subject.to_string();
        let belongs = match subject.as_str() {
            "forge.smiths.v1.onboarded" => {
                sm_pb::SmithOnboarded::decode(next.payload.as_ref())
                    .unwrap()
                    .identity_id
                    == smith_id.to_string()
            }
            "forge.smiths.v1.profile_updated" => {
                sm_pb::SmithProfileUpdated::decode(next.payload.as_ref())
                    .unwrap()
                    .identity_id
                    == smith_id.to_string()
            }
            "forge.smiths.v1.availability_changed" => {
                sm_pb::SmithAvailabilityChanged::decode(next.payload.as_ref())
                    .unwrap()
                    .identity_id
                    == smith_id.to_string()
            }
            "forge.smiths.v1.deactivated" => {
                sm_pb::SmithDeactivated::decode(next.payload.as_ref())
                    .unwrap()
                    .identity_id
                    == smith_id.to_string()
            }
            _ => false,
        };
        let _ = next.ack().await;
        if belongs {
            seen_subjects.push(subject);
        }
    }

    assert_eq!(
        seen_subjects,
        vec![
            "forge.smiths.v1.onboarded",
            "forge.smiths.v1.profile_updated",
            "forge.smiths.v1.availability_changed",
            "forge.smiths.v1.deactivated",
        ]
    );

    // Clean shutdown and cleanup of temporary test consumer & DB rows.
    let _ = shutdown_tx.send(true);
    let _ = consumer_task.await;
    if let Ok(id_stream) = js.get_stream(&cfg.identity_stream_name).await {
        let _ = id_stream.delete_consumer(&test_consumer_name).await;
    }
    cleanup_test_data(&pool, smith_id, &[ev_created, ev_deactivated]).await;
}
