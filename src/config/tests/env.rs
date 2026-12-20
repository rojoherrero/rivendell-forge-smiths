use std::collections::HashMap;
use std::time::Duration;

use url::Url;

use crate::config::Config;

use super::{repo_default_yaml, with_mem_options};

#[test]
fn precedence_four_layers() {
    let overlay = r#"
server:
  port: 8182
database:
  host: overlay-db
  max_connections: 25
nats:
  url: nats://overlay:4222
logging:
  dir: /overlay/logs
  level: warn
"#;
    let files = HashMap::from([
        ("/etc/forge/default.yaml", repo_default_yaml()),
        ("/etc/forge/overlay.yaml", overlay.to_string()),
        ("/secrets/db_pass", "from-file-db-pass\n".to_string()),
    ]);
    let env = HashMap::from([
        ("CONFIG_FILE", "/etc/forge/overlay.yaml"),
        ("PORT", "9090"),
        ("DATABASE_HOST", "env-db"),
        ("DATABASE_PORT", "5433"),
        ("DATABASE_NAME", "env_forge"),
        ("DATABASE_USER", "env_user"),
        ("DATABASE_SSL_MODE", "require"),
        ("DATABASE_MAX_CONNECTIONS", "40"),
        ("DATABASE_PASSWORD", "from-env-db-pass"),
        ("DATABASE_PASSWORD_FILE", "/secrets/db_pass"),
        ("NATS_URL", "nats://env:4222"),
        ("IDENTITY_STREAM_NAME", "ENV_ID"),
        ("SMITHS_STREAM_NAME", "ENV_SM"),
        ("DLQ_STREAM_NAME", "ENV_DLQ"),
        ("NATS_CONSUMER_NAME", "env-consumer"),
        ("NATS_MAX_DELIVER", "9"),
        ("NATS_NAK_DELAY", "500ms"),
        ("IDENTITY_JWKS_URL", "https://id.env/jwks"),
        ("JWT_ISSUER", "env-issuer"),
        ("JWT_AUDIENCE", "env-audience"),
        ("JWKS_CACHE_TTL", "2m"),
        ("JWKS_MIN_REFRESH_INTERVAL", "15s"),
        ("JWKS_HTTP_TIMEOUT", "3s"),
        ("JWT_LEEWAY", "45s"),
        ("LOG_DIR", "/env/logs"),
        ("LOG_LEVEL", "debug"),
        ("OTEL_SERVICE_NAME", "custom-smiths"),
        ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://jaeger:4318"),
        ("OTEL_TRACES_SAMPLER", "parentbased_traceidratio"),
        ("OTEL_TRACES_SAMPLER_ARG", "0.25"),
    ]);

    let cfg = with_mem_options(&["/etc/forge/default.yaml"], env, files, |opts| {
        Config::load_with_options(opts).expect("load 4-layer config")
    });

    assert_eq!(cfg.server.port, 9090);
    assert_eq!(cfg.database.host, "env-db");
    assert_eq!(cfg.database.port, 5433);
    assert_eq!(cfg.database.name, "env_forge");
    assert_eq!(cfg.database.user, "env_user");
    assert_eq!(cfg.database.ssl_mode, "require");
    assert_eq!(cfg.database.max_connections, 40);

    let parsed = Url::parse(&cfg.database.url).expect("valid postgres url");
    assert_eq!(parsed.password(), Some("from-file-db-pass"));

    assert_eq!(cfg.nats.url, "nats://env:4222");
    assert_eq!(cfg.nats.identity_stream_name, "ENV_ID");
    assert_eq!(cfg.nats.smiths_stream_name, "ENV_SM");
    assert_eq!(cfg.nats.dlq_stream_name, "ENV_DLQ");
    assert_eq!(cfg.nats.consumer_name, "env-consumer");
    assert_eq!(cfg.nats.max_deliver, 9);
    assert_eq!(cfg.nats.nak_delay, Duration::from_millis(500));

    assert_eq!(cfg.auth.jwks_url, "https://id.env/jwks");
    assert_eq!(cfg.auth.issuer, "env-issuer");
    assert_eq!(cfg.auth.audience, "env-audience");
    assert_eq!(cfg.auth.jwks_cache_ttl, Duration::from_secs(120));
    assert_eq!(cfg.auth.jwks_min_refresh_interval, Duration::from_secs(15));
    assert_eq!(cfg.auth.jwks_http_timeout, Duration::from_secs(3));
    assert_eq!(cfg.auth.jwt_leeway, Duration::from_secs(45));

    assert_eq!(cfg.logging.log_dir(), Some("/env/logs"));
    assert_eq!(cfg.logging.level, "debug");

    assert_eq!(cfg.observability.service_name, "custom-smiths");
    assert_eq!(
        cfg.observability.otlp_endpoint(),
        Some("http://jaeger:4318")
    );
    assert_eq!(cfg.observability.sampler, "parentbased_traceidratio");
    assert!((cfg.observability.sampler_arg - 0.25).abs() < f64::EPSILON);
}

#[test]
fn explicit_database_url_wins_and_preserves_max_connections() {
    let files = HashMap::from([
        ("/etc/forge/default.yaml", repo_default_yaml()),
        ("/secrets/db_pass", "ignored-when-url-set".to_string()),
    ]);
    let env = HashMap::from([
        (
            "DATABASE_URL",
            "postgres://test_u:test_p@127.0.0.1:5433/test_db?sslmode=disable",
        ),
        ("DATABASE_PASSWORD_FILE", "/secrets/db_pass"),
    ]);

    let cfg = with_mem_options(&["/etc/forge/default.yaml"], env.clone(), files, |opts| {
        Config::load_with_options(opts).expect("load with DATABASE_URL")
    });
    assert_eq!(cfg.database.url, env["DATABASE_URL"]);
    assert_eq!(cfg.database.max_connections, 10);
}

#[test]
fn env_and_secret_file_parse_errors() {
    let files = HashMap::from([
        ("/etc/forge/default.yaml", repo_default_yaml()),
        ("/secrets/empty", "  \n\t ".to_string()),
    ]);

    let cases = [
        (
            HashMap::from([("PORT", "abc"), ("DATABASE_PASSWORD", "s")]),
            "invalid PORT",
        ),
        (
            HashMap::from([("DATABASE_PORT", "bad"), ("DATABASE_PASSWORD", "s")]),
            "invalid DATABASE_PORT",
        ),
        (
            HashMap::from([
                ("DATABASE_MAX_CONNECTIONS", "nope"),
                ("DATABASE_PASSWORD", "s"),
            ]),
            "invalid DATABASE_MAX_CONNECTIONS",
        ),
        (
            HashMap::from([("NATS_MAX_DELIVER", "x"), ("DATABASE_PASSWORD", "s")]),
            "invalid NATS_MAX_DELIVER",
        ),
        (
            HashMap::from([("NATS_NAK_DELAY", "bad"), ("DATABASE_PASSWORD", "s")]),
            "invalid NATS_NAK_DELAY",
        ),
        (
            HashMap::from([("JWKS_CACHE_TTL", "5d"), ("DATABASE_PASSWORD", "s")]),
            "invalid JWKS_CACHE_TTL",
        ),
        (
            HashMap::from([
                ("JWKS_MIN_REFRESH_INTERVAL", "-5s"),
                ("DATABASE_PASSWORD", "s"),
            ]),
            "invalid JWKS_MIN_REFRESH_INTERVAL",
        ),
        (
            HashMap::from([("JWKS_HTTP_TIMEOUT", "10x"), ("DATABASE_PASSWORD", "s")]),
            "invalid JWKS_HTTP_TIMEOUT",
        ),
        (
            HashMap::from([("JWT_LEEWAY", "bad"), ("DATABASE_PASSWORD", "s")]),
            "invalid JWT_LEEWAY",
        ),
        (
            HashMap::from([
                ("OTEL_TRACES_SAMPLER_ARG", "not-a-float"),
                ("DATABASE_PASSWORD", "s"),
            ]),
            "invalid OTEL_TRACES_SAMPLER_ARG",
        ),
        (
            HashMap::from([("DATABASE_PASSWORD_FILE", "/secrets/missing")]),
            "DATABASE_PASSWORD_FILE",
        ),
        (
            HashMap::from([("DATABASE_PASSWORD_FILE", "/secrets/empty")]),
            "is empty",
        ),
    ];

    for (env, expected) in cases {
        let err = with_mem_options(
            &["/etc/forge/default.yaml"],
            env,
            files.clone(),
            Config::load_with_options,
        )
        .expect_err("invalid env or secret file should fail");
        assert!(
            err.to_string().contains(expected),
            "expected {expected:?}, got {err:#}"
        );
    }
}
