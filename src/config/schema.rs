use std::fmt;
use std::time::Duration;

use serde::Deserialize;

use super::duration::deserialize_duration;

const REDACTED: &str = "[REDACTED]";

/// Complete resolved configuration for `rivendell-forge-smiths`.
/// Secret fields are excluded from YAML decoding so `deny_unknown_fields`
/// rejects accidental plaintext secrets placed in YAML files.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub server: ServerConfig,
    pub database: DatabaseConfig,
    pub nats: NatsConfig,
    pub outbox: OutboxConfig,
    pub auth: AuthConfig,
    pub logging: LoggingConfig,
    pub observability: ObservabilityConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    pub port: u16,
    #[serde(deserialize_with = "deserialize_duration")]
    pub shutdown_timeout: Duration,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseConfig {
    pub host: String,
    pub port: u16,
    pub name: String,
    pub user: String,
    pub ssl_mode: String,
    pub max_connections: u32,

    /// Resolved PostgreSQL connection URI (from `DATABASE_URL` or assembled
    /// from the fields above plus `DATABASE_PASSWORD[_FILE]`). Never decoded from YAML.
    #[serde(skip)]
    pub url: String,
    #[serde(skip)]
    pub(crate) password: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NatsConfig {
    pub url: String,
    pub identity_stream_name: String,
    pub smiths_stream_name: String,
    pub dlq_stream_name: String,
    pub consumer_name: String,
    pub max_deliver: i64,
    #[serde(deserialize_with = "deserialize_duration")]
    pub nak_delay: Duration,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutboxConfig {
    #[serde(deserialize_with = "deserialize_duration")]
    pub poll_interval: Duration,
    pub batch_size: i64,
    #[serde(deserialize_with = "deserialize_duration")]
    pub publish_timeout: Duration,
    #[serde(deserialize_with = "deserialize_duration")]
    pub base_backoff: Duration,
    #[serde(deserialize_with = "deserialize_duration")]
    pub max_backoff: Duration,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthConfig {
    pub jwks_url: String,
    pub issuer: String,
    pub audience: String,
    #[serde(deserialize_with = "deserialize_duration")]
    pub jwks_cache_ttl: Duration,
    #[serde(deserialize_with = "deserialize_duration")]
    pub jwks_min_refresh_interval: Duration,
    #[serde(deserialize_with = "deserialize_duration")]
    pub jwks_http_timeout: Duration,
    #[serde(deserialize_with = "deserialize_duration")]
    pub jwt_leeway: Duration,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoggingConfig {
    pub dir: String,
    pub level: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservabilityConfig {
    pub service_name: String,
    pub otlp_endpoint: String,
    pub sampler: String,
    pub sampler_arg: f64,
}

impl ObservabilityConfig {
    /// Returns the non-empty OTLP base endpoint when tracing export is enabled.
    pub fn otlp_endpoint(&self) -> Option<&str> {
        let trimmed = self.otlp_endpoint.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed)
        }
    }
}

impl LoggingConfig {
    /// Returns the non-empty log directory if configured.
    pub fn log_dir(&self) -> Option<&str> {
        let trimmed = self.dir.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed)
        }
    }

    /// Validates and normalizes `logging.level` into a `tracing_subscriber`
    /// directive string (`"<level>,rivendell_forge_smiths=<level>"`).
    pub fn tracing_filter_directive(&self) -> anyhow::Result<String> {
        let normalized = match self.level.trim().to_ascii_lowercase().as_str() {
            "debug" => "debug",
            "info" => "info",
            "warn" | "warning" => "warn",
            "error" => "error",
            other => {
                anyhow::bail!(
                    "invalid logging.level {other:?} (expected debug, info, warn, or error)"
                );
            }
        };
        Ok(format!("{normalized},rivendell_forge_smiths={normalized}"))
    }
}

fn redact_if_set(value: &str) -> &'static str {
    if value.trim().is_empty() {
        ""
    } else {
        REDACTED
    }
}

impl fmt::Debug for DatabaseConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DatabaseConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("name", &self.name)
            .field("user", &self.user)
            .field("ssl_mode", &self.ssl_mode)
            .field("max_connections", &self.max_connections)
            .field("url", &redact_if_set(&self.url))
            .finish()
    }
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("server", &self.server)
            .field("database", &self.database)
            .field("nats", &self.nats)
            .field("outbox", &self.outbox)
            .field("auth", &self.auth)
            .field("logging", &self.logging)
            .field("observability", &self.observability)
            .finish()
    }
}

impl fmt::Display for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let otlp_display = self.observability.otlp_endpoint().unwrap_or("disabled");
        write!(
            f,
            "Config{{server.port={} shutdown={:?} db={}:{}/{}?sslmode={}(max_conns={},url={}) nats={}({}/{}/{}) auth.jwks={} log={}({}) otel={{service={} endpoint={} sampler={}({})}}}}",
            self.server.port,
            self.server.shutdown_timeout,
            self.database.host,
            self.database.port,
            self.database.name,
            self.database.ssl_mode,
            self.database.max_connections,
            redact_if_set(&self.database.url),
            self.nats.url,
            self.nats.identity_stream_name,
            self.nats.smiths_stream_name,
            self.nats.dlq_stream_name,
            self.auth.jwks_url,
            self.logging.level,
            self.logging.dir,
            self.observability.service_name,
            otlp_display,
            self.observability.sampler,
            self.observability.sampler_arg,
        )
    }
}
