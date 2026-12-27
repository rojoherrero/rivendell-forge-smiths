use std::collections::HashMap;

use crate::config::Config;

use super::{repo_default_yaml, with_mem_options};

type ValidationCase<'a> = (&'a str, &'a str, &'a [(&'a str, &'a str)], &'a str);

#[test]
fn validation_bounds_and_fail_fast_rules() {
    let default_yaml = repo_default_yaml();

    let cases: &[ValidationCase<'_>] = &[
        // Server
        (
            "zero server port",
            "",
            &[("PORT", "0"), ("DATABASE_PASSWORD", "s")],
            "server.port",
        ),
        (
            "zero shutdown_timeout",
            "server:\n  shutdown_timeout: 0s\n",
            &[("DATABASE_PASSWORD", "s")],
            "server.shutdown_timeout",
        ),
        // Database
        (
            "zero max_connections",
            "",
            &[
                ("DATABASE_MAX_CONNECTIONS", "0"),
                ("DATABASE_PASSWORD", "s"),
            ],
            "database.max_connections",
        ),
        (
            "unparseable DATABASE_URL",
            "",
            &[("DATABASE_URL", "://bad-uri")],
            "invalid DATABASE_URL",
        ),
        (
            "wrong DATABASE_URL scheme",
            "",
            &[("DATABASE_URL", "mysql://u:p@localhost:3306/db")],
            "DATABASE_URL",
        ),
        (
            "empty database.host",
            "database:\n  host: \"\"\n",
            &[("DATABASE_PASSWORD", "s")],
            "database.host",
        ),
        (
            "zero database.port",
            "database:\n  port: 0\n",
            &[("DATABASE_PASSWORD", "s")],
            "database.port",
        ),
        (
            "empty database.name",
            "database:\n  name: \"\"\n",
            &[("DATABASE_PASSWORD", "s")],
            "database.name",
        ),
        (
            "empty database.user",
            "database:\n  user: \"\"\n",
            &[("DATABASE_PASSWORD", "s")],
            "database.user",
        ),
        (
            "invalid database.ssl_mode",
            "",
            &[("DATABASE_SSL_MODE", "bogus"), ("DATABASE_PASSWORD", "s")],
            "database.ssl_mode",
        ),
        (
            "missing DB password",
            "",
            &[],
            "database password is required",
        ),
        // NATS
        (
            "empty nats.url",
            "nats:\n  url: \"\"\n",
            &[("DATABASE_PASSWORD", "s")],
            "nats.url",
        ),
        (
            "empty identity_stream_name",
            "nats:\n  identity_stream_name: \"\"\n",
            &[("DATABASE_PASSWORD", "s")],
            "nats.identity_stream_name",
        ),
        (
            "empty smiths_stream_name",
            "nats:\n  smiths_stream_name: \"\"\n",
            &[("DATABASE_PASSWORD", "s")],
            "nats.smiths_stream_name",
        ),
        (
            "empty dlq_stream_name",
            "nats:\n  dlq_stream_name: \"\"\n",
            &[("DATABASE_PASSWORD", "s")],
            "nats.dlq_stream_name",
        ),
        (
            "empty consumer_name",
            "nats:\n  consumer_name: \"\"\n",
            &[("DATABASE_PASSWORD", "s")],
            "nats.consumer_name",
        ),
        (
            "zero max_deliver",
            "",
            &[("NATS_MAX_DELIVER", "0"), ("DATABASE_PASSWORD", "s")],
            "nats.max_deliver",
        ),
        (
            "zero nak_delay",
            "",
            &[("NATS_NAK_DELAY", "0s"), ("DATABASE_PASSWORD", "s")],
            "nats.nak_delay",
        ),
        // Outbox
        (
            "zero poll_interval",
            "outbox:\n  poll_interval: 0s\n",
            &[("DATABASE_PASSWORD", "s")],
            "outbox.poll_interval",
        ),
        (
            "zero batch_size",
            "outbox:\n  batch_size: 0\n",
            &[("DATABASE_PASSWORD", "s")],
            "outbox.batch_size",
        ),
        (
            "zero publish_timeout",
            "outbox:\n  publish_timeout: 0s\n",
            &[("DATABASE_PASSWORD", "s")],
            "outbox.publish_timeout",
        ),
        (
            "zero base_backoff",
            "outbox:\n  base_backoff: 0s\n",
            &[("DATABASE_PASSWORD", "s")],
            "outbox.base_backoff",
        ),
        (
            "zero max_backoff",
            "outbox:\n  max_backoff: 0s\n",
            &[("DATABASE_PASSWORD", "s")],
            "outbox.max_backoff",
        ),
        (
            "base_backoff exceeds max_backoff",
            "outbox:\n  base_backoff: 60s\n  max_backoff: 10s\n",
            &[("DATABASE_PASSWORD", "s")],
            "must not exceed",
        ),
        // Auth & Logging
        (
            "empty jwks_url",
            "auth:\n  jwks_url: \"\"\n",
            &[("DATABASE_PASSWORD", "s")],
            "auth.jwks_url",
        ),
        (
            "invalid jwks_url scheme",
            "",
            &[
                ("IDENTITY_JWKS_URL", "ftp://id/jwks"),
                ("DATABASE_PASSWORD", "s"),
            ],
            "http:// or https://",
        ),
        (
            "empty auth.issuer",
            "auth:\n  issuer: \"\"\n",
            &[("DATABASE_PASSWORD", "s")],
            "auth.issuer",
        ),
        (
            "empty auth.audience",
            "auth:\n  audience: \"\"\n",
            &[("DATABASE_PASSWORD", "s")],
            "auth.audience",
        ),
        (
            "zero jwks_cache_ttl",
            "",
            &[("JWKS_CACHE_TTL", "0s"), ("DATABASE_PASSWORD", "s")],
            "auth.jwks_cache_ttl",
        ),
        (
            "zero jwks_min_refresh_interval",
            "",
            &[
                ("JWKS_MIN_REFRESH_INTERVAL", "0s"),
                ("DATABASE_PASSWORD", "s"),
            ],
            "auth.jwks_min_refresh_interval",
        ),
        (
            "zero jwks_http_timeout",
            "",
            &[("JWKS_HTTP_TIMEOUT", "0s"), ("DATABASE_PASSWORD", "s")],
            "auth.jwks_http_timeout",
        ),
        (
            "zero jwt_leeway",
            "",
            &[("JWT_LEEWAY", "0s"), ("DATABASE_PASSWORD", "s")],
            "auth.jwt_leeway",
        ),
        (
            "invalid logging.level",
            "",
            &[("LOG_LEVEL", "verbose"), ("DATABASE_PASSWORD", "s")],
            "logging.level",
        ),
        // Observability
        (
            "empty observability.service_name",
            "observability:\n  service_name: \"  \"\n",
            &[("DATABASE_PASSWORD", "s")],
            "observability.service_name",
        ),
        (
            "unparseable observability.otlp_endpoint",
            "",
            &[
                ("OTEL_EXPORTER_OTLP_ENDPOINT", "://not-a-url"),
                ("DATABASE_PASSWORD", "s"),
            ],
            "invalid observability.otlp_endpoint",
        ),
        (
            "wrong observability.otlp_endpoint scheme",
            "",
            &[
                ("OTEL_EXPORTER_OTLP_ENDPOINT", "grpc://jaeger:4317"),
                ("DATABASE_PASSWORD", "s"),
            ],
            "http:// or https://",
        ),
        (
            "invalid observability.sampler",
            "",
            &[
                ("OTEL_TRACES_SAMPLER", "random_sampler"),
                ("DATABASE_PASSWORD", "s"),
            ],
            "observability.sampler",
        ),
        (
            "negative observability.sampler_arg",
            "",
            &[
                ("OTEL_TRACES_SAMPLER_ARG", "-0.01"),
                ("DATABASE_PASSWORD", "s"),
            ],
            "observability.sampler_arg",
        ),
        (
            "sampler_arg > 1.0",
            "",
            &[
                ("OTEL_TRACES_SAMPLER_ARG", "1.5"),
                ("DATABASE_PASSWORD", "s"),
            ],
            "observability.sampler_arg",
        ),
        (
            "NaN observability.sampler_arg",
            "",
            &[
                ("OTEL_TRACES_SAMPLER_ARG", "NaN"),
                ("DATABASE_PASSWORD", "s"),
            ],
            "observability.sampler_arg",
        ),
    ];

    for (name, overlay, env_pairs, want_err) in cases {
        let mut files = HashMap::from([("/etc/forge/default.yaml", default_yaml.clone())]);
        let mut env: HashMap<&str, &str> = env_pairs.iter().copied().collect();
        if !overlay.is_empty() {
            files.insert("/etc/forge/overlay.yaml", (*overlay).to_string());
            env.insert("CONFIG_FILE", "/etc/forge/overlay.yaml");
        }

        let err = with_mem_options(
            &["/etc/forge/default.yaml"],
            env,
            files,
            Config::load_with_options,
        )
        .expect_err(&format!("case {name} should fail"));
        assert!(
            err.to_string().contains(want_err),
            "case {name}: expected {want_err:?}, got {err:#}"
        );
    }

    // Boundary: outbox.base_backoff == outbox.max_backoff is valid (must not exceed).
    let equal_backoff_files = HashMap::from([
        ("/etc/forge/default.yaml", default_yaml),
        (
            "/etc/forge/overlay.yaml",
            "outbox:\n  base_backoff: 5s\n  max_backoff: 5s\n".to_string(),
        ),
    ]);
    let equal_backoff_env = HashMap::from([
        ("CONFIG_FILE", "/etc/forge/overlay.yaml"),
        ("DATABASE_PASSWORD", "s"),
    ]);
    let cfg = with_mem_options(
        &["/etc/forge/default.yaml"],
        equal_backoff_env,
        equal_backoff_files,
        Config::load_with_options,
    )
    .expect("base_backoff == max_backoff should be accepted");
    assert_eq!(cfg.outbox.base_backoff, cfg.outbox.max_backoff);
}
