use std::time::Duration;

use anyhow::{bail, Context};
use url::Url;

use super::schema::{
    AuthConfig, Config, DatabaseConfig, NatsConfig, ObservabilityConfig, OutboxConfig, ServerConfig,
};

const VALID_SSL_MODES: &[&str] = &[
    "disable",
    "allow",
    "prefer",
    "require",
    "verify-ca",
    "verify-full",
];

const VALID_SAMPLERS: &[&str] = &[
    "always_on",
    "always_off",
    "traceidratio",
    "parentbased_always_on",
    "parentbased_always_off",
    "parentbased_traceidratio",
];

pub(crate) fn finalize_and_validate(cfg: &mut Config) -> anyhow::Result<()> {
    validate_server(&cfg.server)?;
    finalize_and_validate_database(&mut cfg.database)?;
    validate_nats(&cfg.nats)?;
    validate_outbox(&cfg.outbox)?;
    validate_auth(&cfg.auth)?;
    cfg.logging.tracing_filter_directive()?;
    finalize_and_validate_observability(&mut cfg.observability)?;
    Ok(())
}

pub(crate) fn validate_port(name: &str, port: u16) -> anyhow::Result<()> {
    if port == 0 {
        bail!("{name} must be between 1 and 65535, got 0");
    }
    Ok(())
}

fn validate_positive_duration(name: &str, d: Duration) -> anyhow::Result<()> {
    if d.is_zero() {
        bail!("{name} must be > 0, got 0s");
    }
    Ok(())
}

fn validate_non_empty(name: &str, val: &str) -> anyhow::Result<()> {
    if val.trim().is_empty() {
        bail!("{name} is required");
    }
    Ok(())
}

fn validate_server(s: &ServerConfig) -> anyhow::Result<()> {
    validate_port("server.port", s.port)?;
    validate_positive_duration("server.shutdown_timeout", s.shutdown_timeout)?;
    Ok(())
}

fn finalize_and_validate_database(db: &mut DatabaseConfig) -> anyhow::Result<()> {
    if db.max_connections == 0 {
        bail!("database.max_connections must be > 0, got 0");
    }

    if !db.url.trim().is_empty() {
        let parsed = Url::parse(&db.url).context("invalid DATABASE_URL")?;
        if (parsed.scheme() != "postgres" && parsed.scheme() != "postgresql")
            || parsed.host_str().is_none()
        {
            bail!("DATABASE_URL must be a valid postgres:// or postgresql:// URI with host");
        }
        return Ok(());
    }

    validate_non_empty("database.host", &db.host)?;
    validate_port("database.port", db.port)?;
    validate_non_empty("database.name", &db.name)?;
    validate_non_empty("database.user", &db.user)?;
    if !VALID_SSL_MODES.contains(&db.ssl_mode.as_str()) {
        bail!("invalid database.ssl_mode {:?}", db.ssl_mode);
    }

    let password = db
        .password
        .as_deref()
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "database password is required (set DATABASE_PASSWORD_FILE, DATABASE_PASSWORD, or DATABASE_URL)"
            )
        })?;

    db.url = build_postgres_url(
        &db.host,
        db.port,
        &db.name,
        &db.user,
        password,
        &db.ssl_mode,
    )?;
    Ok(())
}

fn build_postgres_url(
    host: &str,
    port: u16,
    name: &str,
    user: &str,
    password: &str,
    ssl_mode: &str,
) -> anyhow::Result<String> {
    let mut url = Url::parse("postgres://localhost").expect("static base postgres url");
    url.set_username(user)
        .map_err(|_| anyhow::anyhow!("invalid database.user {user:?}"))?;
    url.set_password(Some(password))
        .map_err(|_| anyhow::anyhow!("failed to encode database password into postgres URI"))?;
    url.set_host(Some(host))
        .with_context(|| format!("invalid database.host {host:?}"))?;
    url.set_port(Some(port))
        .map_err(|_| anyhow::anyhow!("invalid database.port {port}"))?;
    url.set_path(&format!("/{name}"));
    url.query_pairs_mut().append_pair("sslmode", ssl_mode);
    Ok(url.to_string())
}

fn validate_nats(n: &NatsConfig) -> anyhow::Result<()> {
    validate_non_empty("nats.url", &n.url)?;
    validate_non_empty("nats.identity_stream_name", &n.identity_stream_name)?;
    validate_non_empty("nats.smiths_stream_name", &n.smiths_stream_name)?;
    validate_non_empty("nats.dlq_stream_name", &n.dlq_stream_name)?;
    validate_non_empty("nats.consumer_name", &n.consumer_name)?;
    if n.max_deliver <= 0 {
        bail!("nats.max_deliver must be > 0, got {}", n.max_deliver);
    }
    validate_positive_duration("nats.nak_delay", n.nak_delay)?;
    Ok(())
}

fn validate_outbox(o: &OutboxConfig) -> anyhow::Result<()> {
    validate_positive_duration("outbox.poll_interval", o.poll_interval)?;
    if o.batch_size <= 0 {
        bail!("outbox.batch_size must be > 0, got {}", o.batch_size);
    }
    validate_positive_duration("outbox.publish_timeout", o.publish_timeout)?;
    validate_positive_duration("outbox.base_backoff", o.base_backoff)?;
    validate_positive_duration("outbox.max_backoff", o.max_backoff)?;
    if o.base_backoff > o.max_backoff {
        bail!(
            "outbox.base_backoff ({:?}) must not exceed outbox.max_backoff ({:?})",
            o.base_backoff,
            o.max_backoff
        );
    }
    Ok(())
}

fn validate_auth(a: &AuthConfig) -> anyhow::Result<()> {
    validate_non_empty("auth.jwks_url", &a.jwks_url)?;
    let parsed = Url::parse(&a.jwks_url).context("invalid auth.jwks_url")?;
    if (parsed.scheme() != "http" && parsed.scheme() != "https") || parsed.host_str().is_none() {
        bail!("auth.jwks_url must be a valid http:// or https:// URI");
    }
    validate_non_empty("auth.issuer", &a.issuer)?;
    validate_non_empty("auth.audience", &a.audience)?;
    validate_positive_duration("auth.jwks_cache_ttl", a.jwks_cache_ttl)?;
    validate_positive_duration(
        "auth.jwks_min_refresh_interval",
        a.jwks_min_refresh_interval,
    )?;
    validate_positive_duration("auth.jwks_http_timeout", a.jwks_http_timeout)?;
    validate_positive_duration("auth.jwt_leeway", a.jwt_leeway)?;
    Ok(())
}

fn finalize_and_validate_observability(o: &mut ObservabilityConfig) -> anyhow::Result<()> {
    o.service_name = o.service_name.trim().to_string();
    o.otlp_endpoint = o.otlp_endpoint.trim().to_string();
    o.sampler = o.sampler.trim().to_ascii_lowercase();

    validate_non_empty("observability.service_name", &o.service_name)?;

    if !o.otlp_endpoint.is_empty() {
        let parsed = Url::parse(&o.otlp_endpoint).context("invalid observability.otlp_endpoint")?;
        if (parsed.scheme() != "http" && parsed.scheme() != "https") || parsed.host_str().is_none()
        {
            bail!("observability.otlp_endpoint must be a valid http:// or https:// URL");
        }
    }

    if !VALID_SAMPLERS.contains(&o.sampler.as_str()) {
        bail!(
            "invalid observability.sampler {:?} (expected one of: {})",
            o.sampler,
            VALID_SAMPLERS.join(", ")
        );
    }

    if !o.sampler_arg.is_finite() || !(0.0..=1.0).contains(&o.sampler_arg) {
        bail!(
            "observability.sampler_arg must be between 0.0 and 1.0, got {}",
            o.sampler_arg
        );
    }

    Ok(())
}
