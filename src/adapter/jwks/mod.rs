use std::collections::HashMap;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use jsonwebtoken::{decode, decode_header, Algorithm, DecodingKey, Validation};
use serde::Deserialize;
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::domain::errors::DomainError;
use crate::domain::model::{Claims, Role};
use crate::domain::ports::TokenVerifier;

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

#[derive(Debug, Deserialize)]
struct RawJwtClaims {
    sub: String,
    #[serde(default)]
    email: String,
    #[serde(default)]
    roles: Vec<String>,
}

struct KeyCache {
    keys: HashMap<String, DecodingKey>,
    last_fetched: Option<Instant>,
}

pub struct JwksTokenVerifier {
    jwks_url: Option<String>,
    http_client: reqwest::Client,
    issuer: String,
    audience: String,
    cache_ttl: Duration,
    min_refresh_interval: Duration,
    cache: RwLock<KeyCache>,
}

impl JwksTokenVerifier {
    pub fn new(
        jwks_url: String,
        issuer: String,
        audience: String,
        cache_ttl: Duration,
        min_refresh_interval: Duration,
    ) -> Result<Self, reqwest::Error> {
        let http_client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()?;

        Ok(Self {
            jwks_url: Some(jwks_url),
            http_client,
            issuer,
            audience,
            cache_ttl,
            min_refresh_interval,
            cache: RwLock::new(KeyCache {
                keys: HashMap::new(),
                last_fetched: None,
            }),
        })
    }

    /// Creates a verifier pre-loaded with static Ed25519 keys (kid -> base64url `x`).
    /// Useful for deterministic unit and integration tests.
    pub fn from_static_keys(
        issuer: String,
        audience: String,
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
            issuer,
            audience,
            cache_ttl: Duration::from_secs(3600),
            min_refresh_interval: Duration::from_secs(3600),
            cache: RwLock::new(KeyCache {
                keys,
                last_fetched: Some(Instant::now()),
            }),
        })
    }

    pub async fn refresh(&self) -> Result<(), DomainError> {
        let Some(ref url) = self.jwks_url else {
            return Ok(());
        };

        let resp = self
            .http_client
            .get(url)
            .send()
            .await
            .map_err(|e| DomainError::Unavailable(format!("fetch jwks: {e}")))?;

        if !resp.status().is_success() {
            return Err(DomainError::Unavailable(format!(
                "jwks endpoint returned status {}",
                resp.status()
            )));
        }

        let doc: JwksDocument = resp
            .json()
            .await
            .map_err(|e| DomainError::Unavailable(format!("parse jwks json: {e}")))?;

        let mut parsed_keys = HashMap::new();
        for entry in doc.keys {
            if entry.kty != "OKP" || entry.crv != "Ed25519" {
                continue;
            }
            if let Some(ref alg) = entry.alg {
                if alg != "EdDSA" {
                    continue;
                }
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

        let mut guard = self.cache.write().await;
        guard.keys = parsed_keys;
        guard.last_fetched = Some(Instant::now());
        Ok(())
    }

    async fn get_key(&self, kid: &str) -> Result<Option<DecodingKey>, DomainError> {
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
            if !needs_refresh {
                return Ok(Some(key));
            }
            // Refresh opportunistically when TTL expired; fall back to cached key if identity is briefly unreachable.
            if self.jwks_url.is_some() {
                if let Err(err) = self.refresh().await {
                    tracing::warn!(error = %err, "failed to refresh expired jwks; using cached key");
                    return Ok(Some(key));
                }
                let guard = self.cache.read().await;
                return Ok(guard.keys.get(kid).cloned().or(Some(key)));
            }
            return Ok(Some(key));
        }

        // Unknown kid: perform a single rate-limited on-demand refresh.
        if self.jwks_url.is_some() && can_refresh {
            self.refresh().await?;
            let guard = self.cache.read().await;
            return Ok(guard.keys.get(kid).cloned());
        }

        Ok(None)
    }
}

fn parse_role(raw: &str) -> Option<Role> {
    match raw {
        "steward" => Some(Role::Steward),
        "master_smith" => Some(Role::MasterSmith),
        "smith" => Some(Role::Smith),
        "patron" => Some(Role::Patron),
        _ => None,
    }
}

#[async_trait]
impl TokenVerifier for JwksTokenVerifier {
    async fn verify(&self, token: &str) -> Result<Claims, DomainError> {
        let header = decode_header(token)
            .map_err(|_| DomainError::Unauthorized("malformed jwt header".to_string()))?;

        if header.alg != Algorithm::EdDSA {
            return Err(DomainError::Unauthorized(
                "unsupported jwt algorithm".to_string(),
            ));
        }

        let kid = header
            .kid
            .ok_or_else(|| DomainError::Unauthorized("missing jwt kid".to_string()))?;

        let key = self
            .get_key(&kid)
            .await?
            .ok_or_else(|| DomainError::Unauthorized("unknown signing key".to_string()))?;

        let mut validation = Validation::new(Algorithm::EdDSA);
        validation.set_issuer(&[self.issuer.as_str()]);
        validation.set_audience(&[self.audience.as_str()]);
        validation.leeway = 30;

        let token_data = decode::<RawJwtClaims>(token, &key, &validation)
            .map_err(|_| DomainError::Unauthorized("invalid or expired jwt".to_string()))?;

        let identity_id = Uuid::parse_str(&token_data.claims.sub)
            .map_err(|_| DomainError::Unauthorized("invalid jwt subject".to_string()))?;

        let roles: Vec<Role> = token_data
            .claims
            .roles
            .iter()
            .filter_map(|r| parse_role(r))
            .collect();

        if roles.is_empty() {
            return Err(DomainError::Unauthorized(
                "jwt contains no recognized roles".to_string(),
            ));
        }

        Ok(Claims {
            identity_id,
            email: token_data.claims.email,
            roles,
        })
    }
}

#[cfg(test)]
mod tests {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;
    use chrono::Utc;
    use jsonwebtoken::{encode, EncodingKey, Header};
    use ring::rand::SystemRandom;
    use ring::signature::{Ed25519KeyPair, KeyPair};
    use serde::Serialize;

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

    #[tokio::test]
    async fn verifies_valid_ed25519_jwt_and_rejects_expired() {
        let (enc, pub_b64) = make_keypair();
        let verifier = JwksTokenVerifier::from_static_keys(
            "rivendell-forge-identity".to_string(),
            "rivendell-forge".to_string(),
            vec![("key-1".to_string(), pub_b64)],
        )
        .unwrap();

        let sub = Uuid::new_v4();
        let now = Utc::now().timestamp();
        let mut header = Header::new(Algorithm::EdDSA);
        header.kid = Some("key-1".to_string());

        let token = encode(
            &header,
            &TestClaims {
                iss: "rivendell-forge-identity".to_string(),
                aud: "rivendell-forge".to_string(),
                sub: sub.to_string(),
                email: "celebrimbor@rivendell.elf".to_string(),
                roles: vec!["smith".to_string(), "master_smith".to_string()],
                iat: now,
                exp: now + 900,
            },
            &enc,
        )
        .unwrap();

        let claims = verifier.verify(&token).await.expect("token should verify");
        assert_eq!(claims.identity_id, sub);
        assert_eq!(claims.roles, vec![Role::Smith, Role::MasterSmith]);

        let expired_token = encode(
            &header,
            &TestClaims {
                iss: "rivendell-forge-identity".to_string(),
                aud: "rivendell-forge".to_string(),
                sub: sub.to_string(),
                email: "celebrimbor@rivendell.elf".to_string(),
                roles: vec!["smith".to_string()],
                iat: now - 3600,
                exp: now - 120,
            },
            &enc,
        )
        .unwrap();

        let err = verifier
            .verify(&expired_token)
            .await
            .expect_err("expired token must fail");
        assert!(matches!(err, DomainError::Unauthorized(_)));
    }
}
