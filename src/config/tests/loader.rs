use std::collections::HashMap;
use std::io;
use std::time::Duration;

use url::Url;

use crate::config::{
    load_healthcheck_port, load_healthcheck_port_with_options, Config, LoadOptions,
};

use super::{repo_default_yaml, with_mem_options};

#[test]
fn load_repo_default_yaml_and_compose_overlay() {
    let overlay = r#"
server:
  port: 8082
database:
  host: postgres
  port: 5432
  name: rivendell_forge
  user: smiths_user
  ssl_mode: disable
nats:
  url: nats://nats:4222
auth:
  jwks_url: http://identity:8081/.well-known/jwks.json
logging:
  dir: /var/log/forge
"#;
    let files = HashMap::from([
        ("/etc/forge/default.yaml", repo_default_yaml()),
        ("/etc/forge/config.yaml", overlay.to_string()),
        ("/run/secrets/db_password", "p@ss:/?#% word!\n".to_string()),
    ]);
    let env = HashMap::from([
        ("CONFIG_FILE", "/etc/forge/config.yaml"),
        ("DATABASE_PASSWORD_FILE", "/run/secrets/db_password"),
    ]);

    let cfg = with_mem_options(&["/etc/forge/default.yaml"], env, files, |opts| {
        Config::load_with_options(opts).expect("load compose config")
    });

    assert_eq!(cfg.server.port, 8082);
    assert_eq!(cfg.server.shutdown_timeout, Duration::from_secs(10));
    assert_eq!(cfg.database.host, "postgres");
    assert_eq!(cfg.database.max_connections, 10);

    let parsed = Url::parse(&cfg.database.url).expect("valid assembled postgres url");
    assert_eq!(parsed.username(), "smiths_user");
    assert_eq!(
        parsed.password().map(|p| {
            url::form_urlencoded::parse(format!("p={p}").as_bytes())
                .next()
                .map(|(_, v)| v.into_owned())
                .unwrap()
        }),
        None.or(Some("p@ss:/?#% word!".to_string()))
    );
    // Verify special characters were percent-encoded in raw URI
    assert!(cfg.database.url.contains("%40"));
    assert!(cfg.database.url.contains("sslmode=disable"));

    assert_eq!(cfg.nats.url, "nats://nats:4222");
    assert_eq!(cfg.nats.identity_stream_name, "FORGE_IDENTITY");
    assert_eq!(cfg.nats.smiths_stream_name, "FORGE_SMITHS");
    assert_eq!(cfg.nats.dlq_stream_name, "FORGE_DLQ");
    assert_eq!(cfg.nats.consumer_name, "smiths-identity-sync");
    assert_eq!(cfg.nats.max_deliver, 5);
    assert_eq!(cfg.nats.nak_delay, Duration::from_secs(2));

    assert_eq!(cfg.outbox.poll_interval, Duration::from_millis(250));
    assert_eq!(cfg.outbox.batch_size, 50);
    assert_eq!(cfg.outbox.publish_timeout, Duration::from_secs(5));
    assert_eq!(cfg.outbox.base_backoff, Duration::from_secs(1));
    assert_eq!(cfg.outbox.max_backoff, Duration::from_secs(30));

    assert_eq!(
        cfg.auth.jwks_url,
        "http://identity:8081/.well-known/jwks.json"
    );
    assert_eq!(cfg.auth.issuer, "rivendell-forge-identity");
    assert_eq!(cfg.auth.audience, "rivendell-forge");
    assert_eq!(cfg.auth.jwks_cache_ttl, Duration::from_secs(300));
    assert_eq!(cfg.auth.jwks_min_refresh_interval, Duration::from_secs(10));
    assert_eq!(cfg.auth.jwks_http_timeout, Duration::from_secs(5));
    assert_eq!(cfg.auth.jwt_leeway, Duration::from_secs(30));

    assert_eq!(cfg.logging.log_dir(), Some("/var/log/forge"));
    assert_eq!(cfg.logging.level, "info");

    assert_eq!(cfg.observability.service_name, "rivendell-forge-smiths");
    assert_eq!(cfg.observability.otlp_endpoint(), None);
    assert_eq!(cfg.observability.sampler, "parentbased_always_on");
    assert!((cfg.observability.sampler_arg - 1.0).abs() < f64::EPSILON);
}

#[test]
fn strict_disk_lookup_and_yaml_decoding_errors() {
    // 1. Missing default.yaml fails fast (no embedded fallback)
    let err = with_mem_options(
        &["/missing/default.yaml", "also-missing/default.yaml"],
        HashMap::new(),
        HashMap::new(),
        Config::load_with_options,
    )
    .expect_err("missing default.yaml should fail");
    assert!(err.to_string().contains("default config file not found"));

    // 2. Non-NotFound read error on default path fails fast immediately
    let getenv = |_: &str| None;
    let read_err = |_: &str| Err(io::Error::new(io::ErrorKind::PermissionDenied, "denied"));
    let opts = LoadOptions {
        default_paths: &["/etc/forge/default.yaml"],
        getenv: &getenv,
        read_file: &read_err,
    };
    let err = Config::load_with_options(&opts).expect_err("permission denied should fail");
    assert!(err.to_string().contains("read default config"));

    let files = HashMap::from([
        ("/etc/forge/default.yaml", repo_default_yaml()),
        (
            "/etc/forge/typo.yaml",
            "server:\n  prot: 8082\n".to_string(),
        ),
        (
            "/etc/forge/secret-in-yaml.yaml",
            "database:\n  password: leaked\n".to_string(),
        ),
        (
            "/etc/forge/multi.yaml",
            "server:\n  port: 8082\n---\nserver:\n  port: 9090\n".to_string(),
        ),
        ("/etc/forge/empty.yaml", "   \n# comment only\n".to_string()),
    ]);

    for (overlay, expected) in [
        ("/etc/forge/typo.yaml", "parse YAML"),
        ("/etc/forge/secret-in-yaml.yaml", "parse YAML"),
        ("/etc/forge/multi.yaml", "trailing YAML"),
        ("/etc/forge/missing.yaml", "CONFIG_FILE"),
    ] {
        let env = HashMap::from([("CONFIG_FILE", overlay), ("DATABASE_PASSWORD", "pw")]);
        let err = with_mem_options(
            &["/etc/forge/default.yaml"],
            env,
            files.clone(),
            Config::load_with_options,
        )
        .expect_err("invalid overlay should fail");
        assert!(
            err.to_string().contains(expected),
            "overlay {overlay}: expected {expected:?}, got {err:#}"
        );
    }

    // Empty default.yaml rejected, empty overlay allowed
    let err = with_mem_options(
        &["/etc/forge/empty.yaml"],
        HashMap::from([("DATABASE_PASSWORD", "pw")]),
        files.clone(),
        Config::load_with_options,
    )
    .expect_err("empty default.yaml should fail");
    assert!(err.to_string().contains("file is empty"));

    let ok = with_mem_options(
        &["/etc/forge/default.yaml"],
        HashMap::from([
            ("CONFIG_FILE", "/etc/forge/empty.yaml"),
            ("DATABASE_PASSWORD", "pw"),
        ]),
        files,
        Config::load_with_options,
    );
    assert!(ok.is_ok(), "empty overlay should be allowed: {ok:?}");
}

#[test]
fn overlay_applies_all_optional_sections() {
    let overlay = r#"
server:
  port: 8182
  shutdown_timeout: 15s
database:
  host: pg-overlay
  port: 5433
  name: forge_overlay
  user: overlay_user
  ssl_mode: require
  max_connections: 25
nats:
  url: nats://overlay:4222
  identity_stream_name: ID_OV
  smiths_stream_name: SM_OV
  dlq_stream_name: DLQ_OV
  consumer_name: ov-consumer
  max_deliver: 7
  nak_delay: 3s
outbox:
  poll_interval: 500ms
  batch_size: 20
  publish_timeout: 8s
  base_backoff: 2s
  max_backoff: 45s
auth:
  jwks_url: https://id.example/jwks.json
  issuer: ov-iss
  audience: ov-aud
  jwks_cache_ttl: 10m
  jwks_min_refresh_interval: 20s
  jwks_http_timeout: 4s
  jwt_leeway: 15s
logging:
  dir: /tmp/ov-logs
  level: warn
observability:
  service_name: smiths-overlay
  otlp_endpoint: https://otel.internal:4318
  sampler: traceidratio
  sampler_arg: 0.5
"#;
    let files = HashMap::from([
        ("/etc/forge/default.yaml", repo_default_yaml()),
        ("/etc/forge/overlay.yaml", overlay.to_string()),
    ]);
    let env = HashMap::from([
        ("CONFIG_FILE", "/etc/forge/overlay.yaml"),
        ("DATABASE_PASSWORD", "pw"),
    ]);

    let cfg = with_mem_options(&["/etc/forge/default.yaml"], env, files, |opts| {
        Config::load_with_options(opts).expect("load full overlay")
    });

    assert_eq!(cfg.server.port, 8182);
    assert_eq!(cfg.server.shutdown_timeout, Duration::from_secs(15));
    assert_eq!(cfg.database.max_connections, 25);
    assert_eq!(cfg.nats.max_deliver, 7);
    assert_eq!(cfg.outbox.batch_size, 20);
    assert_eq!(cfg.outbox.max_backoff, Duration::from_secs(45));
    assert_eq!(cfg.auth.jwt_leeway, Duration::from_secs(15));
    assert_eq!(cfg.logging.level, "warn");
    assert_eq!(cfg.observability.service_name, "smiths-overlay");
    assert_eq!(
        cfg.observability.otlp_endpoint(),
        Some("https://otel.internal:4318")
    );
    assert_eq!(cfg.observability.sampler, "traceidratio");
    assert!((cfg.observability.sampler_arg - 0.5).abs() < f64::EPSILON);
}

#[test]
fn healthcheck_port_skips_secrets_and_validates_input() {
    let files = HashMap::from([
        ("/etc/forge/default.yaml", repo_default_yaml()),
        (
            "/etc/forge/overlay.yaml",
            "server:\n  port: 8888\n".to_string(),
        ),
    ]);

    // Succeeds with zero secrets configured
    let port = with_mem_options(
        &["/etc/forge/default.yaml"],
        HashMap::from([("CONFIG_FILE", "/etc/forge/overlay.yaml")]),
        files.clone(),
        load_healthcheck_port_with_options,
    )
    .expect("healthcheck port from overlay");
    assert_eq!(port, 8888);

    // PORT env overrides overlay
    let port = with_mem_options(
        &["/etc/forge/default.yaml"],
        HashMap::from([("CONFIG_FILE", "/etc/forge/overlay.yaml"), ("PORT", "9191")]),
        files.clone(),
        load_healthcheck_port_with_options,
    )
    .expect("healthcheck port from env");
    assert_eq!(port, 9191);

    // Missing default.yaml, invalid PORT, and PORT=0 all fail fast
    assert!(with_mem_options(
        &["/missing/default.yaml"],
        HashMap::new(),
        files.clone(),
        load_healthcheck_port_with_options,
    )
    .is_err());
    assert!(with_mem_options(
        &["/etc/forge/default.yaml"],
        HashMap::from([("PORT", "abc")]),
        files.clone(),
        load_healthcheck_port_with_options,
    )
    .is_err());
    assert!(with_mem_options(
        &["/etc/forge/default.yaml"],
        HashMap::from([("PORT", "0")]),
        files,
        load_healthcheck_port_with_options,
    )
    .is_err());

    // Exercise default disk entrypoint directly (crate root has config/default.yaml)
    assert_eq!(
        load_healthcheck_port().expect("default disk healthcheck port"),
        8082
    );
}

#[test]
fn load_default_entrypoint_uses_disk_config() {
    // Without DATABASE_URL or DATABASE_PASSWORD in process env, Config::load()
    // still reads config/default.yaml from disk and fails fast on missing DB secret.
    if std::env::var_os("DATABASE_URL").is_none()
        && std::env::var_os("DATABASE_PASSWORD").is_none()
        && std::env::var_os("DATABASE_PASSWORD_FILE").is_none()
    {
        let err = Config::load().expect_err("expected missing DB password error");
        assert!(err.to_string().contains("database password is required"));
    }
}
