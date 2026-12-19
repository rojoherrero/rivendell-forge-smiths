mod cache;

#[cfg(test)]
mod tests;

use std::time::Duration;

use async_trait::async_trait;
use jsonwebtoken::errors::ErrorKind;
use jsonwebtoken::{decode, decode_header, Algorithm, DecodingKey, TokenData, Validation};
use serde::Deserialize;
use uuid::Uuid;

use crate::domain::errors::DomainError;
use crate::domain::model::{Claims, Role};
use crate::domain::ports::TokenVerifier;

use self::cache::JwksKeyStore;

#[derive(Debug, Deserialize)]
struct RawJwtClaims {
    sub: String,
    #[serde(default)]
    email: String,
    #[serde(default)]
    roles: Vec<String>,
}

pub struct JwksVerifierConfig {
    pub jwks_url: String,
    pub issuer: String,
    pub audience: String,
    pub cache_ttl: Duration,
    pub min_refresh_interval: Duration,
    pub http_timeout: Duration,
    pub jwt_leeway: Duration,
}

pub struct JwksTokenVerifier {
    key_store: JwksKeyStore,
    issuer: String,
    audience: String,
    leeway_secs: u64,
}

impl JwksTokenVerifier {
    pub fn from_config(cfg: JwksVerifierConfig) -> Result<Self, reqwest::Error> {
        let key_store = JwksKeyStore::new_remote(
            cfg.jwks_url,
            cfg.cache_ttl,
            cfg.min_refresh_interval,
            cfg.http_timeout,
        )?;

        Ok(Self {
            key_store,
            issuer: cfg.issuer,
            audience: cfg.audience,
            leeway_secs: cfg.jwt_leeway.as_secs(),
        })
    }

    pub fn new(
        jwks_url: String,
        issuer: String,
        audience: String,
        cache_ttl: Duration,
        min_refresh_interval: Duration,
    ) -> Result<Self, reqwest::Error> {
        Self::from_config(JwksVerifierConfig {
            jwks_url,
            issuer,
            audience,
            cache_ttl,
            min_refresh_interval,
            http_timeout: Duration::from_secs(5),
            jwt_leeway: Duration::from_secs(30),
        })
    }

    /// Creates a verifier pre-loaded with static Ed25519 keys (kid -> base64url `x`).
    /// Useful for deterministic unit and integration tests.
    pub fn from_static_keys(
        issuer: String,
        audience: String,
        keys_b64url: Vec<(String, String)>,
    ) -> Result<Self, DomainError> {
        let key_store = JwksKeyStore::from_static_keys(keys_b64url)?;
        Ok(Self {
            key_store,
            issuer,
            audience,
            leeway_secs: 30,
        })
    }

    pub async fn refresh(&self) -> Result<(), DomainError> {
        self.key_store.refresh().await
    }

    async fn decode_with_sig_retry(
        &self,
        token: &str,
        kid: &str,
        key: &DecodingKey,
        validation: &Validation,
    ) -> Result<TokenData<RawJwtClaims>, DomainError> {
        match decode::<RawJwtClaims>(token, key, validation) {
            Ok(data) => Ok(data),
            Err(err) if *err.kind() == ErrorKind::InvalidSignature => {
                let Some(refreshed_key) = self
                    .key_store
                    .try_refresh_after_signature_mismatch(kid)
                    .await
                else {
                    return Err(DomainError::Unauthorized(
                        "invalid or expired jwt".to_string(),
                    ));
                };
                decode::<RawJwtClaims>(token, &refreshed_key, validation)
                    .map_err(|_| DomainError::Unauthorized("invalid or expired jwt".to_string()))
            }
            Err(_) => Err(DomainError::Unauthorized(
                "invalid or expired jwt".to_string(),
            )),
        }
    }

    fn build_validation(&self) -> Validation {
        let mut validation = Validation::new(Algorithm::EdDSA);
        validation.set_issuer(&[self.issuer.as_str()]);
        validation.set_audience(&[self.audience.as_str()]);
        validation.leeway = self.leeway_secs;
        validation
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
            .key_store
            .get_key(&kid)
            .await?
            .ok_or_else(|| DomainError::Unauthorized("unknown signing key".to_string()))?;

        let validation = self.build_validation();
        let token_data = self
            .decode_with_sig_retry(token, &kid, &key, &validation)
            .await?;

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
