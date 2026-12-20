use std::str::FromStr;
use std::time::Duration;

use anyhow::Context;

use super::duration::parse_duration;
use super::schema::Config;
use super::LoadOptions;

pub(crate) fn apply_env_overrides(
    cfg: &mut Config,
    getenv: &dyn Fn(&str) -> Option<String>,
) -> anyhow::Result<()> {
    let string_bindings: [(&str, &mut String); 16] = [
        ("DATABASE_URL", &mut cfg.database.url),
        ("DATABASE_HOST", &mut cfg.database.host),
        ("DATABASE_NAME", &mut cfg.database.name),
        ("DATABASE_USER", &mut cfg.database.user),
        ("DATABASE_SSL_MODE", &mut cfg.database.ssl_mode),
        ("NATS_URL", &mut cfg.nats.url),
        ("IDENTITY_STREAM_NAME", &mut cfg.nats.identity_stream_name),
        ("SMITHS_STREAM_NAME", &mut cfg.nats.smiths_stream_name),
        ("DLQ_STREAM_NAME", &mut cfg.nats.dlq_stream_name),
        ("NATS_CONSUMER_NAME", &mut cfg.nats.consumer_name),
        ("IDENTITY_JWKS_URL", &mut cfg.auth.jwks_url),
        ("JWT_ISSUER", &mut cfg.auth.issuer),
        ("JWT_AUDIENCE", &mut cfg.auth.audience),
        ("OTEL_SERVICE_NAME", &mut cfg.observability.service_name),
        (
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            &mut cfg.observability.otlp_endpoint,
        ),
        ("OTEL_TRACES_SAMPLER", &mut cfg.observability.sampler),
    ];
    for (key, dst) in string_bindings {
        if let Some(val) = non_empty_env(getenv, key) {
            *dst = val;
        }
    }

    if let Some(val) = non_empty_env(getenv, "LOG_DIR") {
        cfg.logging.dir = val;
    }
    if let Some(val) = non_empty_env(getenv, "LOG_LEVEL") {
        cfg.logging.level = val;
    }
    if let Some(val) = non_empty_env(getenv, "DATABASE_PASSWORD") {
        cfg.database.password = Some(val);
    }

    override_parsed(getenv, "PORT", &mut cfg.server.port)?;
    override_parsed(getenv, "DATABASE_PORT", &mut cfg.database.port)?;
    override_parsed(
        getenv,
        "DATABASE_MAX_CONNECTIONS",
        &mut cfg.database.max_connections,
    )?;
    override_parsed(getenv, "NATS_MAX_DELIVER", &mut cfg.nats.max_deliver)?;
    override_duration(getenv, "NATS_NAK_DELAY", &mut cfg.nats.nak_delay)?;
    override_duration(getenv, "JWKS_CACHE_TTL", &mut cfg.auth.jwks_cache_ttl)?;
    override_duration(
        getenv,
        "JWKS_MIN_REFRESH_INTERVAL",
        &mut cfg.auth.jwks_min_refresh_interval,
    )?;
    override_duration(getenv, "JWKS_HTTP_TIMEOUT", &mut cfg.auth.jwks_http_timeout)?;
    override_duration(getenv, "JWT_LEEWAY", &mut cfg.auth.jwt_leeway)?;
    override_parsed(
        getenv,
        "OTEL_TRACES_SAMPLER_ARG",
        &mut cfg.observability.sampler_arg,
    )?;

    Ok(())
}

pub(crate) fn apply_secret_files(cfg: &mut Config, opts: &LoadOptions<'_>) -> anyhow::Result<()> {
    if let Some(path) = non_empty_env(opts.getenv, "DATABASE_PASSWORD_FILE") {
        let secret = read_secret_file("DATABASE_PASSWORD_FILE", &path, opts.read_file)?;
        cfg.database.password = Some(secret);
    }
    Ok(())
}

pub(crate) fn override_parsed<T>(
    getenv: &dyn Fn(&str) -> Option<String>,
    key: &str,
    dst: &mut T,
) -> anyhow::Result<()>
where
    T: FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    let Some(raw) = non_empty_env(getenv, key) else {
        return Ok(());
    };
    *dst = raw
        .parse::<T>()
        .with_context(|| format!("invalid {key} {raw:?}"))?;
    Ok(())
}

fn override_duration(
    getenv: &dyn Fn(&str) -> Option<String>,
    key: &str,
    dst: &mut Duration,
) -> anyhow::Result<()> {
    let Some(raw) = non_empty_env(getenv, key) else {
        return Ok(());
    };
    *dst = parse_duration(&raw).map_err(|err| anyhow::anyhow!("invalid {key} {raw:?}: {err}"))?;
    Ok(())
}

fn read_secret_file(
    env_name: &str,
    path: &str,
    read_file: &dyn Fn(&str) -> std::io::Result<String>,
) -> anyhow::Result<String> {
    let raw = (read_file)(path).with_context(|| format!("read {env_name} ({path:?})"))?;
    let secret = raw.trim().to_string();
    if secret.is_empty() {
        anyhow::bail!("{env_name} ({path:?}) is empty");
    }
    Ok(secret)
}

pub(crate) fn non_empty_env(getenv: &dyn Fn(&str) -> Option<String>, key: &str) -> Option<String> {
    (getenv)(key)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}
