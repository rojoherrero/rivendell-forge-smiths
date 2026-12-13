use std::env;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct Config {
    pub port: u16,
    pub database_url: String,
    pub nats_url: String,
    pub identity_jwks_url: String,
    pub jwt_issuer: String,
    pub jwt_audience: String,
    pub jwks_cache_ttl: Duration,
    pub jwks_min_refresh_interval: Duration,
    pub identity_stream_name: String,
    pub smiths_stream_name: String,
    pub dlq_stream_name: String,
    pub consumer_name: String,
    pub nats_max_deliver: i64,
    pub nats_nak_delay: Duration,
    pub log_dir: Option<String>,
}

impl Config {
    pub fn from_env() -> Self {
        let port = env::var("PORT")
            .ok()
            .and_then(|v| v.parse::<u16>().ok())
            .unwrap_or(8082);

        let database_url = env::var("DATABASE_URL").unwrap_or_else(|_| {
            "postgres://smiths_user:smiths_dev_pass@localhost:5432/rivendell_forge?sslmode=disable"
                .to_string()
        });

        let nats_url = env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".to_string());

        let identity_jwks_url = env::var("IDENTITY_JWKS_URL")
            .unwrap_or_else(|_| "http://localhost:8081/.well-known/jwks.json".to_string());

        let jwt_issuer =
            env::var("JWT_ISSUER").unwrap_or_else(|_| "rivendell-forge-identity".to_string());

        let jwt_audience =
            env::var("JWT_AUDIENCE").unwrap_or_else(|_| "rivendell-forge".to_string());

        let jwks_cache_ttl_secs = env::var("JWKS_CACHE_TTL_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(300);

        let jwks_min_refresh_secs = env::var("JWKS_MIN_REFRESH_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(10);

        let identity_stream_name =
            env::var("IDENTITY_STREAM_NAME").unwrap_or_else(|_| "FORGE_IDENTITY".to_string());

        let smiths_stream_name =
            env::var("SMITHS_STREAM_NAME").unwrap_or_else(|_| "FORGE_SMITHS".to_string());

        let dlq_stream_name =
            env::var("DLQ_STREAM_NAME").unwrap_or_else(|_| "FORGE_DLQ".to_string());

        let consumer_name =
            env::var("NATS_CONSUMER_NAME").unwrap_or_else(|_| "smiths-identity-sync".to_string());

        let nats_max_deliver = env::var("NATS_MAX_DELIVER")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .filter(|v| *v > 0)
            .unwrap_or(5);

        let nats_nak_delay_ms = env::var("NATS_NAK_DELAY_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(2000);

        let log_dir = env::var("LOG_DIR").ok().filter(|v| !v.trim().is_empty());

        Self {
            port,
            database_url,
            nats_url,
            identity_jwks_url,
            jwt_issuer,
            jwt_audience,
            jwks_cache_ttl: Duration::from_secs(jwks_cache_ttl_secs),
            jwks_min_refresh_interval: Duration::from_secs(jwks_min_refresh_secs),
            identity_stream_name,
            smiths_stream_name,
            dlq_stream_name,
            consumer_name,
            nats_max_deliver,
            nats_nak_delay: Duration::from_millis(nats_nak_delay_ms),
            log_dir,
        }
    }
}
