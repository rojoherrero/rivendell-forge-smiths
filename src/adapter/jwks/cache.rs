use std::collections::HashMap;
use std::time::{Duration, Instant};

use jsonwebtoken::DecodingKey;
use opentelemetry::trace::Status;
use serde::Deserialize;
use tokio::sync::RwLock;
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::domain::errors::DomainError;
use crate::observability::inject_current_http_headers;

#[derive(Debug, Deserialize)]
struct JwksDocument {
    keys: Vec<JwkEntry>,
}

#[derive(Debug, Deserialize)]
struct JwkEntry {
    kty: String,
    crv: String,
    kid: String,
    alg: Option<String>,
    x: String,
}

struct KeyCache {
    keys: HashMap<String, DecodingKey>,
    last_fetched: Option<Instant>,
}

/// Thread-safe JWKS key cache supporting TTL-based opportunistic refresh and
/// rate-limited on-demand refresh for unknown `kid`s or rotated keys.
pub(super) struct JwksKeyStore {
    jwks_url: Option<String>,
    http_client: reqwest::Client,
    cache_ttl: Duration,
    min_refresh_interval: Duration,
    cache: RwLock<KeyCache>,
}

impl JwksKeyStore {
    pub(super) fn new_remote(
        jwks_url: String,
        cache_ttl: Duration,
        min_refresh_interval: Duration,
        http_timeout: Duration,
    ) -> Result<Self, reqwest::Error> {
        let http_client = reqwest::Client::builder().timeout(http_timeout).build()?;
        Ok(Self {
            jwks_url: Some(jwks_url),
            http_client,
            cache_ttl,
            min_refresh_interval,
            cache: RwLock::new(KeyCache {
                keys: HashMap::new(),
                last_fetched: None,
            }),
        })
    }

    pub(super) fn from_static_keys(
        keys_b64url: Vec<(String, String)>,
    ) -> Result<Self, DomainError> {
        let mut keys = HashMap::new();
        for (kid, x) in keys_b64url {
            let dk = DecodingKey::from_ed_components(&x)
                .map_err(|e| DomainError::Internal(format!("invalid static ed25519 key: {e}")))?;
            keys.insert(kid, dk);
        }

        Ok(Self {
            jwks_url: None,
            http_client: reqwest::Client::new(),
            cache_ttl: Duration::from_secs(3600),
            min_refresh_interval: Duration::from_secs(3600),
            cache: RwLock::new(KeyCache {
                keys,
                last_fetched: Some(Instant::now()),
            }),
        })
    }

    pub(super) async fn refresh(&self) -> Result<(), DomainError> {
        let Some(ref url) = self.jwks_url else {
            return Ok(());
        };

        let span = tracing::info_span!(
            "http.client.jwks",
            otel.name = "GET /.well-known/jwks.json",
            otel.kind = "client",
            http.request.method = "GET",
            url.full = %url,
            http.response.status_code = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
        );

        let resp = async {
            let mut headers = http::HeaderMap::new();
            inject_current_http_headers(&mut headers);
            self.http_client
                .get(url)
                .headers(headers)
                .send()
                .await
                .map_err(|e| DomainError::Unavailable(format!("fetch jwks: {e}")))
        }
        .instrument(span.clone())
        .await;

        let resp = match resp {
            Ok(resp) => resp,
            Err(err) => {
                span.record("otel.status_code", "ERROR");
                span.set_status(Status::error(err.to_string()));
                return Err(err);
            }
        };

        let status = resp.status();
        span.record("http.response.status_code", i64::from(status.as_u16()));
        if !status.is_success() {
            let msg = format!("jwks endpoint returned status {status}");
            span.record("otel.status_code", "ERROR");
            span.set_status(Status::error(msg.clone()));
            return Err(DomainError::Unavailable(msg));
        }

        let doc: JwksDocument = resp
            .json()
            .await
            .map_err(|e| DomainError::Unavailable(format!("parse jwks json: {e}")))?;

        let parsed_keys = parse_jwks_entries(doc.keys);

        let mut guard = self.cache.write().await;
        guard.keys = parsed_keys;
        guard.last_fetched = Some(Instant::now());
        Ok(())
    }

    pub(super) async fn get_key(&self, kid: &str) -> Result<Option<DecodingKey>, DomainError> {
        let (found, needs_refresh, can_refresh) = {
            let guard = self.cache.read().await;
            let found = guard.keys.get(kid).cloned();
            let expired = guard
                .last_fetched
                .is_none_or(|t| t.elapsed() >= self.cache_ttl);
            let can_refresh = guard
                .last_fetched
                .is_none_or(|t| t.elapsed() >= self.min_refresh_interval);
            (found, expired, can_refresh)
        };

        if let Some(key) = found {
            if !needs_refresh || self.jwks_url.is_none() {
                return Ok(Some(key));
            }
            // Refresh opportunistically when TTL expired; fall back to cached key if identity is briefly unreachable.
            if let Err(err) = self.refresh().await {
                tracing::warn!(error = %err, "failed to refresh expired jwks; using cached key");
                return Ok(Some(key));
            }
            let guard = self.cache.read().await;
            return Ok(guard.keys.get(kid).cloned().or(Some(key)));
        }

        // Unknown kid: perform a single rate-limited on-demand refresh.
        if self.jwks_url.is_some() && can_refresh {
            self.refresh().await?;
            let guard = self.cache.read().await;
            return Ok(guard.keys.get(kid).cloned());
        }

        Ok(None)
    }

    /// Attempts a single rate-limited JWKS refresh when signature verification fails
    /// (e.g., `identity` rotated its signing key under the same `kid`).
    /// Swallows refresh errors and returns `None` so callers return `401 Unauthorized`
    /// rather than amplifying outages into `503` storms.
    pub(super) async fn try_refresh_after_signature_mismatch(
        &self,
        kid: &str,
    ) -> Option<DecodingKey> {
        self.jwks_url.as_ref()?;

        let can_refresh = {
            let guard = self.cache.read().await;
            guard
                .last_fetched
                .is_none_or(|t| t.elapsed() >= self.min_refresh_interval)
        };
        if !can_refresh {
            return None;
        }

        if let Err(err) = self.refresh().await {
            tracing::warn!(
                %kid,
                error = %err,
                "failed to refresh jwks after signature mismatch"
            );
            return None;
        }

        let guard = self.cache.read().await;
        guard.keys.get(kid).cloned()
    }
}

fn parse_jwks_entries(entries: Vec<JwkEntry>) -> HashMap<String, DecodingKey> {
    let mut parsed_keys = HashMap::new();
    for entry in entries {
        if entry.kty != "OKP" || entry.crv != "Ed25519" {
            continue;
        }
        if entry.alg.as_deref().is_some_and(|alg| alg != "EdDSA") {
            continue;
        }
        match DecodingKey::from_ed_components(&entry.x) {
            Ok(key) => {
                parsed_keys.insert(entry.kid, key);
            }
            Err(err) => {
                tracing::warn!(kid = %entry.kid, error = %err, "skipping invalid jwk entry");
            }
        }
    }
    parsed_keys
}
