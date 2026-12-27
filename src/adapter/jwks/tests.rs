use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock as StdRwLock};
use std::time::Duration;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chrono::Utc;
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use ring::rand::SystemRandom;
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde::Serialize;
use serde_json::json;
use tokio::net::TcpListener;
use uuid::Uuid;

use super::*;

#[derive(Serialize)]
struct TestClaims {
    iss: String,
    aud: String,
    sub: String,
    email: String,
    roles: Vec<String>,
    iat: i64,
    exp: i64,
}

fn make_keypair() -> (EncodingKey, String) {
    let rng = SystemRandom::new();
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
    let pair = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
    let pub_b64 = URL_SAFE_NO_PAD.encode(pair.public_key().as_ref());
    let enc = EncodingKey::from_ed_der(pkcs8.as_ref());
    (enc, pub_b64)
}

fn sign_jwt(
    enc: &EncodingKey,
    kid: Option<&str>,
    iss: &str,
    aud: &str,
    sub: &str,
    roles: &[&str],
    exp_offset_secs: i64,
) -> String {
    let now = Utc::now().timestamp();
    let mut header = Header::new(Algorithm::EdDSA);
    header.kid = kid.map(ToOwned::to_owned);
    encode(
        &header,
        &TestClaims {
            iss: iss.to_string(),
            aud: aud.to_string(),
            sub: sub.to_string(),
            email: "celebrimbor@rivendell.elf".to_string(),
            roles: roles.iter().map(|r| (*r).to_string()).collect(),
            iat: now,
            exp: now + exp_offset_secs,
        },
        enc,
    )
    .unwrap()
}

struct MockJwksState {
    status: StdRwLock<StatusCode>,
    body: StdRwLock<String>,
    requests: AtomicUsize,
}

async fn start_mock_jwks(initial_body: String) -> (String, Arc<MockJwksState>) {
    let state = Arc::new(MockJwksState {
        status: StdRwLock::new(StatusCode::OK),
        body: StdRwLock::new(initial_body),
        requests: AtomicUsize::new(0),
    });

    async fn jwks_handler(State(s): State<Arc<MockJwksState>>) -> impl IntoResponse {
        s.requests.fetch_add(1, Ordering::SeqCst);
        let status = *s.status.read().unwrap();
        let body = s.body.read().unwrap().clone();
        (status, [("content-type", "application/json")], body)
    }

    let app = Router::new()
        .route("/.well-known/jwks.json", get(jwks_handler))
        .with_state(Arc::clone(&state));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    (format!("http://{addr}/.well-known/jwks.json"), state)
}

fn jwks_body(entries: &[(&str, &str)]) -> String {
    let keys: Vec<_> = entries
        .iter()
        .map(|(kid, x)| {
            json!({
                "kty": "OKP",
                "crv": "Ed25519",
                "alg": "EdDSA",
                "kid": kid,
                "x": x,
            })
        })
        .collect();
    json!({ "keys": keys }).to_string()
}

#[tokio::test]
async fn static_verifier_covers_valid_claims_and_rejection_paths() {
    let (enc, pub_b64) = make_keypair();
    let verifier = JwksTokenVerifier::from_static_keys(
        "rivendell-forge-identity".to_string(),
        "rivendell-forge".to_string(),
        vec![("key-1".to_string(), pub_b64)],
    )
    .unwrap();

    // Refresh on static verifier is a no-op.
    verifier.refresh().await.unwrap();

    // Invalid static key returns Internal error.
    let bad_static = JwksTokenVerifier::from_static_keys(
        "iss".to_string(),
        "aud".to_string(),
        vec![("bad".to_string(), "!!!not-base64!!!".to_string())],
    );
    assert!(matches!(bad_static, Err(DomainError::Internal(_))));

    let sub = Uuid::new_v4();
    let token = sign_jwt(
        &enc,
        Some("key-1"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub.to_string(),
        &["steward", "master_smith", "smith", "patron", "unknown_role"],
        900,
    );
    let claims = verifier.verify(&token).await.unwrap();
    assert_eq!(claims.identity_id, sub);
    assert_eq!(
        claims.roles,
        vec![Role::Steward, Role::MasterSmith, Role::Smith, Role::Patron]
    );

    // Invalid signature on static verifier (no jwks_url) returns 401 without panicking.
    let (other_enc, _) = make_keypair();
    let bad_sig = sign_jwt(
        &other_enc,
        Some("key-1"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub.to_string(),
        &["smith"],
        900,
    );
    assert!(matches!(
        verifier.verify(&bad_sig).await,
        Err(DomainError::Unauthorized(_))
    ));

    // Malformed header
    assert!(matches!(
        verifier.verify("not-a-jwt").await,
        Err(DomainError::Unauthorized(_))
    ));

    // Unsupported algorithm (HS256)
    let hs256_token = encode(
        &Header::new(Algorithm::HS256),
        &TestClaims {
            iss: "rivendell-forge-identity".to_string(),
            aud: "rivendell-forge".to_string(),
            sub: sub.to_string(),
            email: "a@b.c".to_string(),
            roles: vec!["smith".to_string()],
            iat: Utc::now().timestamp(),
            exp: Utc::now().timestamp() + 900,
        },
        &EncodingKey::from_secret(b"secret"),
    )
    .unwrap();
    assert!(matches!(
        verifier.verify(&hs256_token).await,
        Err(DomainError::Unauthorized(_))
    ));

    // Missing kid
    let no_kid = sign_jwt(
        &enc,
        None,
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub.to_string(),
        &["smith"],
        900,
    );
    assert!(matches!(
        verifier.verify(&no_kid).await,
        Err(DomainError::Unauthorized(_))
    ));

    // Unknown kid
    let unknown_kid = sign_jwt(
        &enc,
        Some("key-999"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub.to_string(),
        &["smith"],
        900,
    );
    assert!(matches!(
        verifier.verify(&unknown_kid).await,
        Err(DomainError::Unauthorized(_))
    ));

    // Expired token
    let expired = sign_jwt(
        &enc,
        Some("key-1"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub.to_string(),
        &["smith"],
        -120,
    );
    assert!(matches!(
        verifier.verify(&expired).await,
        Err(DomainError::Unauthorized(_))
    ));

    // Wrong issuer & wrong audience
    let bad_iss = sign_jwt(
        &enc,
        Some("key-1"),
        "mordor-identity",
        "rivendell-forge",
        &sub.to_string(),
        &["smith"],
        900,
    );
    assert!(matches!(
        verifier.verify(&bad_iss).await,
        Err(DomainError::Unauthorized(_))
    ));

    // Invalid sub UUID
    let bad_sub = sign_jwt(
        &enc,
        Some("key-1"),
        "rivendell-forge-identity",
        "rivendell-forge",
        "not-a-uuid",
        &["smith"],
        900,
    );
    assert!(matches!(
        verifier.verify(&bad_sub).await,
        Err(DomainError::Unauthorized(_))
    ));

    // No recognized roles
    let no_roles = sign_jwt(
        &enc,
        Some("key-1"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub.to_string(),
        &["orc"],
        900,
    );
    assert!(matches!(
        verifier.verify(&no_roles).await,
        Err(DomainError::Unauthorized(_))
    ));
}

#[tokio::test]
async fn live_jwks_filters_entries_and_handles_http_and_json_errors() {
    let (enc, pub_b64) = make_keypair();
    let mixed_body = json!({
        "keys": [
            { "kty": "RSA", "crv": "Ed25519", "alg": "EdDSA", "kid": "rsa-1", "x": pub_b64 },
            { "kty": "OKP", "crv": "X25519", "alg": "EdDSA", "kid": "wrong-crv", "x": pub_b64 },
            { "kty": "OKP", "crv": "Ed25519", "alg": "RS256", "kid": "wrong-alg", "x": pub_b64 },
            { "kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "kid": "bad-x", "x": "!!!" },
            { "kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "kid": "good-1", "x": pub_b64 }
        ]
    })
    .to_string();

    let (url, state) = start_mock_jwks(mixed_body).await;
    let verifier = JwksTokenVerifier::new(
        url,
        "rivendell-forge-identity".to_string(),
        "rivendell-forge".to_string(),
        Duration::from_secs(60),
        Duration::from_secs(60),
    )
    .unwrap();

    verifier.refresh().await.unwrap();
    let sub = Uuid::new_v4().to_string();
    let token = sign_jwt(
        &enc,
        Some("good-1"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub,
        &["smith"],
        900,
    );
    assert!(verifier.verify(&token).await.is_ok());

    // Filtered-out JWKs (non-OKP kty, non-Ed25519 crv, non-EdDSA alg, bad x) must not be cached.
    for rejected_kid in ["rsa-1", "wrong-crv", "wrong-alg", "bad-x"] {
        let rejected_token = sign_jwt(
            &enc,
            Some(rejected_kid),
            "rivendell-forge-identity",
            "rivendell-forge",
            &sub,
            &["smith"],
            900,
        );
        assert!(
            matches!(
                verifier.verify(&rejected_token).await,
                Err(DomainError::Unauthorized(_))
            ),
            "expected filtered kid {rejected_kid:?} to be rejected"
        );
    }

    // HTTP 500 -> Unavailable
    *state.status.write().unwrap() = StatusCode::INTERNAL_SERVER_ERROR;
    assert!(matches!(
        verifier.refresh().await,
        Err(DomainError::Unavailable(_))
    ));

    // Invalid JSON -> Unavailable
    *state.status.write().unwrap() = StatusCode::OK;
    *state.body.write().unwrap() = "not-json".to_string();
    assert!(matches!(
        verifier.refresh().await,
        Err(DomainError::Unavailable(_))
    ));
}

#[tokio::test]
async fn live_jwks_refreshes_on_ttl_expiry_unknown_kid_and_falls_back_on_outage() {
    let (enc1, pub1) = make_keypair();
    let (enc2, pub2) = make_keypair();
    let (url, state) = start_mock_jwks(jwks_body(&[("key-1", &pub1)])).await;

    let verifier = JwksTokenVerifier::new(
        url,
        "rivendell-forge-identity".to_string(),
        "rivendell-forge".to_string(),
        Duration::from_millis(30),
        Duration::from_millis(20),
    )
    .unwrap();

    let sub = Uuid::new_v4().to_string();
    let t1 = sign_jwt(
        &enc1,
        Some("key-1"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub,
        &["smith"],
        900,
    );
    let t2 = sign_jwt(
        &enc2,
        Some("key-2"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub,
        &["smith"],
        900,
    );

    // Cold cache fetches key-1 on demand.
    assert!(verifier.verify(&t1).await.is_ok());
    assert_eq!(state.requests.load(Ordering::SeqCst), 1);

    // Unknown kid triggers on-demand refresh once min_refresh_interval passes.
    *state.body.write().unwrap() = jwks_body(&[("key-1", &pub1), ("key-2", &pub2)]);
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(verifier.verify(&t2).await.is_ok());
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);

    // TTL expiry refreshes successfully when identity is healthy.
    tokio::time::sleep(Duration::from_millis(35)).await;
    assert!(verifier.verify(&t1).await.is_ok());
    assert_eq!(state.requests.load(Ordering::SeqCst), 3);

    // TTL expiry falls back to cached key if identity returns 500.
    *state.status.write().unwrap() = StatusCode::INTERNAL_SERVER_ERROR;
    tokio::time::sleep(Duration::from_millis(35)).await;
    assert!(verifier.verify(&t1).await.is_ok());
    assert_eq!(state.requests.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn signature_mismatch_triggers_rate_limited_refresh_and_recovers_after_key_rotation() {
    let (enc_old, pub_old) = make_keypair();
    let (enc_new, pub_new) = make_keypair();
    let (enc_forged, _) = make_keypair();
    let (url, state) = start_mock_jwks(jwks_body(&[("key-1", &pub_old)])).await;

    let verifier = JwksTokenVerifier::new(
        url,
        "rivendell-forge-identity".to_string(),
        "rivendell-forge".to_string(),
        Duration::from_secs(300),
        Duration::from_millis(40),
    )
    .unwrap();

    let sub = Uuid::new_v4().to_string();
    let token_old = sign_jwt(
        &enc_old,
        Some("key-1"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub,
        &["smith"],
        900,
    );
    let token_new = sign_jwt(
        &enc_new,
        Some("key-1"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub,
        &["steward"],
        900,
    );
    let token_forged = sign_jwt(
        &enc_forged,
        Some("key-1"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub,
        &["steward"],
        900,
    );

    // 1. Seed cache with old key-1.
    assert!(verifier.verify(&token_old).await.is_ok());
    assert_eq!(state.requests.load(Ordering::SeqCst), 1);

    // 2. Rotate identity key under the SAME kid ("key-1").
    *state.body.write().unwrap() = jwks_body(&[("key-1", &pub_new)]);

    // Within min_refresh_interval -> rate-limited, returns 401 without hitting JWKS endpoint.
    assert!(matches!(
        verifier.verify(&token_new).await,
        Err(DomainError::Unauthorized(_))
    ));
    assert_eq!(state.requests.load(Ordering::SeqCst), 1);

    // 3. After min_refresh_interval, signature mismatch triggers refresh and succeeds!
    tokio::time::sleep(Duration::from_millis(45)).await;
    let claims = verifier
        .verify(&token_new)
        .await
        .expect("rotated key under same kid should succeed after refresh");
    assert_eq!(claims.roles, vec![Role::Steward]);
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);

    // 4. Expired token with valid signature does NOT trigger signature-mismatch refresh.
    let expired_new = sign_jwt(
        &enc_new,
        Some("key-1"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub,
        &["steward"],
        -120,
    );
    tokio::time::sleep(Duration::from_millis(45)).await;
    assert!(matches!(
        verifier.verify(&expired_new).await,
        Err(DomainError::Unauthorized(_))
    ));
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);

    // 5. Forged token refreshes once after interval and still returns 401.
    assert!(matches!(
        verifier.verify(&token_forged).await,
        Err(DomainError::Unauthorized(_))
    ));
    assert_eq!(state.requests.load(Ordering::SeqCst), 3);

    // 6. Signature mismatch when JWKS endpoint is down returns 401 (not 503).
    *state.status.write().unwrap() = StatusCode::SERVICE_UNAVAILABLE;
    tokio::time::sleep(Duration::from_millis(45)).await;
    assert!(matches!(
        verifier.verify(&token_forged).await,
        Err(DomainError::Unauthorized(_))
    ));
    assert_eq!(state.requests.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn from_config_applies_custom_jwt_leeway_and_timeout() {
    let (enc, pub_b64) = make_keypair();
    let (url, _state) = start_mock_jwks(jwks_body(&[("key-1", &pub_b64)])).await;

    let strict_verifier = JwksTokenVerifier::from_config(super::JwksVerifierConfig {
        jwks_url: url.clone(),
        issuer: "rivendell-forge-identity".to_string(),
        audience: "rivendell-forge".to_string(),
        cache_ttl: Duration::from_secs(300),
        min_refresh_interval: Duration::from_secs(10),
        http_timeout: Duration::from_secs(2),
        jwt_leeway: Duration::from_secs(1),
    })
    .unwrap();

    let lenient_verifier = JwksTokenVerifier::from_config(super::JwksVerifierConfig {
        jwks_url: url,
        issuer: "rivendell-forge-identity".to_string(),
        audience: "rivendell-forge".to_string(),
        cache_ttl: Duration::from_secs(300),
        min_refresh_interval: Duration::from_secs(10),
        http_timeout: Duration::from_secs(2),
        jwt_leeway: Duration::from_secs(60),
    })
    .unwrap();

    // Token expired 15s ago: rejected with 1s leeway, accepted with 60s leeway.
    let sub = Uuid::new_v4().to_string();
    let recently_expired = sign_jwt(
        &enc,
        Some("key-1"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub,
        &["smith"],
        -15,
    );
    assert!(matches!(
        strict_verifier.verify(&recently_expired).await,
        Err(DomainError::Unauthorized(_))
    ));
    assert!(lenient_verifier.verify(&recently_expired).await.is_ok());
}

#[tokio::test]
async fn jwks_refresh_injects_w3c_traceparent_header_from_active_span() {
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use tracing::instrument::WithSubscriber;
    use tracing::Instrument;
    use tracing_opentelemetry::OpenTelemetrySpanExt;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::Registry;

    use crate::observability::extract_trace_context;

    crate::observability::tests::init_test_tracing();
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let tracer = provider.tracer("jwks-test");
    let subscriber = Registry::default().with(tracing_opentelemetry::layer().with_tracer(tracer));

    let (_enc, pub_b64) = make_keypair();
    let body = jwks_body(&[("key-1", &pub_b64)]);
    let seen_traceparent = Arc::new(StdRwLock::new(None::<String>));
    let seen_clone = Arc::clone(&seen_traceparent);

    let app = Router::new().route(
        "/.well-known/jwks.json",
        get(move |headers: axum::http::HeaderMap| {
            let body = body.clone();
            let seen = Arc::clone(&seen_clone);
            async move {
                let tp = headers
                    .get("traceparent")
                    .and_then(|v| v.to_str().ok())
                    .map(ToOwned::to_owned);
                *seen.write().unwrap() = tp;
                (StatusCode::OK, [("content-type", "application/json")], body)
            }
        }),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let verifier = JwksTokenVerifier::new(
        format!("http://{addr}/.well-known/jwks.json"),
        "rivendell-forge-identity".to_string(),
        "rivendell-forge".to_string(),
        Duration::from_secs(60),
        Duration::from_secs(10),
    )
    .unwrap();

    let trace_hex = "11112222333344445555666677778888";
    let parent_span_hex = "9999aaaabbbbcccc";
    let parent_cx = extract_trace_context(&format!("00-{trace_hex}-{parent_span_hex}-01"), "");

    async {
        let parent = tracing::info_span!("incoming.req");
        let _ = parent.set_parent(parent_cx);
        verifier.refresh().instrument(parent).await.unwrap();
    }
    .with_subscriber(subscriber)
    .await;

    let got_tp = seen_traceparent
        .read()
        .unwrap()
        .clone()
        .expect("outbound JWKS request must carry W3C traceparent");
    assert!(
        got_tp.starts_with(&format!("00-{trace_hex}-")),
        "expected traceparent with trace_id {trace_hex}, got {got_tp}"
    );

    // Also verify unreachable JWKS marks CLIENT span as ERROR
    let err_exporter = InMemorySpanExporter::default();
    let err_provider = SdkTracerProvider::builder()
        .with_simple_exporter(err_exporter.clone())
        .build();
    let err_sub = Registry::default()
        .with(tracing_opentelemetry::layer().with_tracer(err_provider.tracer("jwks-err")))
        .with(tracing_subscriber::fmt::layer().with_writer(std::io::sink));
    let dead_verifier = JwksTokenVerifier::new(
        "http://127.0.0.1:1/.well-known/jwks.json".to_string(),
        "rivendell-forge-identity".to_string(),
        "rivendell-forge".to_string(),
        Duration::from_secs(60),
        Duration::from_secs(10),
    )
    .unwrap();
    assert!(dead_verifier
        .refresh()
        .with_subscriber(err_sub)
        .await
        .is_err());
    let err_spans = err_exporter.get_finished_spans().unwrap();
    assert_eq!(err_spans.len(), 1);
    assert!(matches!(
        err_spans[0].status,
        opentelemetry::trace::Status::Error { .. }
    ));

    let _ = err_provider.shutdown();
    let _ = provider.shutdown();
}

async fn start_delayed_mock_jwks(
    initial_body: String,
    delay: Duration,
) -> (String, Arc<MockJwksState>) {
    let state = Arc::new(MockJwksState {
        status: StdRwLock::new(StatusCode::OK),
        body: StdRwLock::new(initial_body),
        requests: AtomicUsize::new(0),
    });

    let app = Router::new()
        .route(
            "/.well-known/jwks.json",
            get(move |State(s): State<Arc<MockJwksState>>| async move {
                s.requests.fetch_add(1, Ordering::SeqCst);
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                let status = *s.status.read().unwrap();
                let body = s.body.read().unwrap().clone();
                (status, [("content-type", "application/json")], body)
            }),
        )
        .with_state(Arc::clone(&state));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    (format!("http://{addr}/.well-known/jwks.json"), state)
}

#[tokio::test]
async fn revoked_kid_is_rejected_after_successful_ttl_refresh() {
    let (enc1, pub1) = make_keypair();
    let (enc2, pub2) = make_keypair();
    let (url, state) = start_mock_jwks(jwks_body(&[("key-1", &pub1)])).await;

    let verifier = JwksTokenVerifier::new(
        url,
        "rivendell-forge-identity".to_string(),
        "rivendell-forge".to_string(),
        Duration::from_millis(30),
        Duration::from_millis(15),
    )
    .unwrap();

    let sub = Uuid::new_v4().to_string();
    let t1 = sign_jwt(
        &enc1,
        Some("key-1"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub,
        &["smith"],
        900,
    );
    let t2 = sign_jwt(
        &enc2,
        Some("key-2"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub,
        &["smith"],
        900,
    );

    assert!(verifier.verify(&t1).await.is_ok());
    assert_eq!(state.requests.load(Ordering::SeqCst), 1);

    // Revoke key-1 by removing it from the JWKS response and publishing only key-2.
    *state.body.write().unwrap() = jwks_body(&[("key-2", &pub2)]);
    tokio::time::sleep(Duration::from_millis(35)).await;

    // After successful TTL refresh, revoked key-1 MUST be rejected (no stale fallback).
    assert!(matches!(
        verifier.verify(&t1).await,
        Err(DomainError::Unauthorized(_))
    ));
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);

    // Newly published key-2 is already cached from that refresh.
    assert!(verifier.verify(&t2).await.is_ok());
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn failed_ttl_refresh_falls_back_to_cached_key_and_throttles_retries() {
    let (enc1, pub1) = make_keypair();
    let (_enc2, pub2) = make_keypair();
    let (url, state) = start_mock_jwks(jwks_body(&[("key-1", &pub1)])).await;

    let verifier = JwksTokenVerifier::new(
        url,
        "rivendell-forge-identity".to_string(),
        "rivendell-forge".to_string(),
        Duration::from_millis(25),
        Duration::from_millis(60),
    )
    .unwrap();

    let sub = Uuid::new_v4().to_string();
    let t1 = sign_jwt(
        &enc1,
        Some("key-1"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub,
        &["smith"],
        900,
    );

    assert!(verifier.verify(&t1).await.is_ok());
    assert_eq!(state.requests.load(Ordering::SeqCst), 1);

    // Simulate identity outage after both TTL and min_refresh_interval elapse.
    *state.status.write().unwrap() = StatusCode::INTERNAL_SERVER_ERROR;
    tokio::time::sleep(Duration::from_millis(65)).await;

    // First expired call attempts refresh, fails, and falls back to cached key.
    assert!(verifier.verify(&t1).await.is_ok());
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);

    // Subsequent calls within min_refresh_interval stay throttled and do not hit HTTP.
    for _ in 0..5 {
        assert!(verifier.verify(&t1).await.is_ok());
    }
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);

    // Once identity recovers (with key-1 revoked) and min_refresh_interval elapses,
    // refresh succeeds and rejects key-1.
    *state.status.write().unwrap() = StatusCode::OK;
    *state.body.write().unwrap() = jwks_body(&[("key-2", &pub2)]);
    tokio::time::sleep(Duration::from_millis(65)).await;
    assert!(matches!(
        verifier.verify(&t1).await,
        Err(DomainError::Unauthorized(_))
    ));
    assert_eq!(state.requests.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn concurrent_unknown_kid_and_expired_ttl_coalesce_into_single_fetch() {
    let (enc1, pub1) = make_keypair();
    let (enc2, pub2) = make_keypair();
    let (url, state) =
        start_delayed_mock_jwks(jwks_body(&[("key-1", &pub1)]), Duration::from_millis(25)).await;

    let verifier = Arc::new(
        JwksTokenVerifier::new(
            url,
            "rivendell-forge-identity".to_string(),
            "rivendell-forge".to_string(),
            Duration::from_millis(35),
            Duration::from_millis(25),
        )
        .unwrap(),
    );

    let sub = Uuid::new_v4().to_string();
    let t1 = sign_jwt(
        &enc1,
        Some("key-1"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub,
        &["smith"],
        900,
    );
    let t2 = sign_jwt(
        &enc2,
        Some("key-2"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub,
        &["smith"],
        900,
    );

    // 1. Cold cache: 10 concurrent calls coalesce into 1 HTTP fetch.
    let futs: Vec<_> = (0..10).map(|_| verifier.verify(&t1)).collect();
    for res in futures::future::join_all(futs).await {
        assert!(res.is_ok());
    }
    assert_eq!(state.requests.load(Ordering::SeqCst), 1);

    // 2. Unknown kid: 10 concurrent calls after min_refresh_interval coalesce into 1 fetch.
    *state.body.write().unwrap() = jwks_body(&[("key-1", &pub1), ("key-2", &pub2)]);
    tokio::time::sleep(Duration::from_millis(30)).await;
    let futs: Vec<_> = (0..10).map(|_| verifier.verify(&t2)).collect();
    for res in futures::future::join_all(futs).await {
        assert!(res.is_ok());
    }
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);

    // 3. Expired TTL: 10 concurrent calls coalesce into 1 fetch.
    tokio::time::sleep(Duration::from_millis(40)).await;
    let futs: Vec<_> = (0..10).map(|_| verifier.verify(&t1)).collect();
    for res in futures::future::join_all(futs).await {
        assert!(res.is_ok());
    }
    assert_eq!(state.requests.load(Ordering::SeqCst), 3);

    // 4. Expired TTL with revoked key-1: 10 concurrent calls coalesce into 1 fetch and all reject.
    *state.body.write().unwrap() = jwks_body(&[("key-2", &pub2)]);
    tokio::time::sleep(Duration::from_millis(40)).await;
    let futs: Vec<_> = (0..10).map(|_| verifier.verify(&t1)).collect();
    for res in futures::future::join_all(futs).await {
        assert!(matches!(res, Err(DomainError::Unauthorized(_))));
    }
    assert_eq!(state.requests.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn fresh_cached_key_does_not_block_on_in_flight_unknown_kid_refresh() {
    use tokio::sync::Notify;

    let (enc1, pub1) = make_keypair();
    let (enc2, _) = make_keypair();
    let body = jwks_body(&[("key-1", &pub1)]);
    let req_count = Arc::new(AtomicUsize::new(0));
    let fetch_started = Arc::new(Notify::new());
    let allow_finish = Arc::new(Notify::new());

    let req_count_h = Arc::clone(&req_count);
    let fetch_started_h = Arc::clone(&fetch_started);
    let allow_finish_h = Arc::clone(&allow_finish);
    let body_h = body.clone();

    let app = Router::new().route(
        "/.well-known/jwks.json",
        get(move || {
            let count = req_count_h.fetch_add(1, Ordering::SeqCst);
            let started = Arc::clone(&fetch_started_h);
            let finish = Arc::clone(&allow_finish_h);
            let body = body_h.clone();
            async move {
                if count >= 1 {
                    started.notify_one();
                    finish.notified().await;
                }
                (StatusCode::OK, [("content-type", "application/json")], body)
            }
        }),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let verifier = Arc::new(
        JwksTokenVerifier::new(
            format!("http://{addr}/.well-known/jwks.json"),
            "rivendell-forge-identity".to_string(),
            "rivendell-forge".to_string(),
            Duration::from_secs(60),
            Duration::from_millis(10),
        )
        .unwrap(),
    );

    let sub = Uuid::new_v4().to_string();
    let t_cached = sign_jwt(
        &enc1,
        Some("key-1"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub,
        &["smith"],
        900,
    );
    let t_unknown = sign_jwt(
        &enc2,
        Some("unknown-kid"),
        "rivendell-forge-identity",
        "rivendell-forge",
        &sub,
        &["smith"],
        900,
    );

    // 1. Seed cache with key-1 (TTL = 60s, fresh) and let min_refresh_interval elapse.
    assert!(verifier.verify(&t_cached).await.is_ok());
    tokio::time::sleep(Duration::from_millis(15)).await;

    // 2. Start an unknown-kid refresh that acquires refresh_lock and pauses inside HTTP.
    let v_bg = Arc::clone(&verifier);
    let bg_task = tokio::spawn(async move { v_bg.verify(&t_unknown).await });
    tokio::time::timeout(Duration::from_millis(500), fetch_started.notified())
        .await
        .expect("unknown-kid refresh should hit JWKS endpoint after min_refresh_interval");

    // 3. While refresh_lock is held, verifying a fresh cached key must return immediately
    //    via the fast path without blocking on refresh_lock.
    let fast_res = tokio::time::timeout(Duration::from_millis(100), verifier.verify(&t_cached))
        .await
        .expect("fresh cached key must not block on in-flight refresh_lock");
    assert!(fast_res.is_ok());

    allow_finish.notify_one();
    assert!(matches!(
        bg_task.await.unwrap(),
        Err(DomainError::Unauthorized(_))
    ));
}
