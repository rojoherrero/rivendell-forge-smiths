use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::NaiveDate;
use tracing_subscriber::fmt::MakeWriter;
use uuid::Uuid;

use crate::config::Config;
use crate::logging::{DailyFileWriter, StdoutAndDailyFile};

#[test]
fn config_from_lookup_covers_defaults_overrides_and_invalid_values() {
    let defaults = Config::from_lookup(|_| None);
    assert_eq!(defaults.port, 8082);
    assert_eq!(defaults.jwt_issuer, "rivendell-forge-identity");
    assert_eq!(defaults.jwt_audience, "rivendell-forge");
    assert_eq!(defaults.jwks_cache_ttl, Duration::from_secs(300));
    assert_eq!(defaults.jwks_min_refresh_interval, Duration::from_secs(10));
    assert_eq!(defaults.identity_stream_name, "FORGE_IDENTITY");
    assert_eq!(defaults.smiths_stream_name, "FORGE_SMITHS");
    assert_eq!(defaults.dlq_stream_name, "FORGE_DLQ");
    assert_eq!(defaults.consumer_name, "smiths-identity-sync");
    assert_eq!(defaults.nats_max_deliver, 5);
    assert_eq!(defaults.nats_nak_delay, Duration::from_millis(2000));
    assert!(defaults.log_dir.is_none());

    let overrides = HashMap::from([
        ("PORT", "9090"),
        ("DATABASE_URL", "postgres://custom/db"),
        ("NATS_URL", "nats://custom:4222"),
        ("IDENTITY_JWKS_URL", "http://id/jwks"),
        ("JWT_ISSUER", "custom-iss"),
        ("JWT_AUDIENCE", "custom-aud"),
        ("JWKS_CACHE_TTL_SECS", "120"),
        ("JWKS_MIN_REFRESH_SECS", "15"),
        ("IDENTITY_STREAM_NAME", "ID_STREAM"),
        ("SMITHS_STREAM_NAME", "SM_STREAM"),
        ("DLQ_STREAM_NAME", "DLQ_STREAM"),
        ("NATS_CONSUMER_NAME", "custom-consumer"),
        ("NATS_MAX_DELIVER", "9"),
        ("NATS_NAK_DELAY_MS", "500"),
        ("LOG_DIR", "/tmp/smiths-logs"),
    ]);
    let cfg = Config::from_lookup(|k| overrides.get(k).map(|v| (*v).to_string()));
    assert_eq!(cfg.port, 9090);
    assert_eq!(cfg.database_url, "postgres://custom/db");
    assert_eq!(cfg.nats_url, "nats://custom:4222");
    assert_eq!(cfg.identity_jwks_url, "http://id/jwks");
    assert_eq!(cfg.jwt_issuer, "custom-iss");
    assert_eq!(cfg.jwt_audience, "custom-aud");
    assert_eq!(cfg.jwks_cache_ttl, Duration::from_secs(120));
    assert_eq!(cfg.jwks_min_refresh_interval, Duration::from_secs(15));
    assert_eq!(cfg.identity_stream_name, "ID_STREAM");
    assert_eq!(cfg.smiths_stream_name, "SM_STREAM");
    assert_eq!(cfg.dlq_stream_name, "DLQ_STREAM");
    assert_eq!(cfg.consumer_name, "custom-consumer");
    assert_eq!(cfg.nats_max_deliver, 9);
    assert_eq!(cfg.nats_nak_delay, Duration::from_millis(500));
    assert_eq!(cfg.log_dir.as_deref(), Some("/tmp/smiths-logs"));

    // Invalid numbers & whitespace LOG_DIR fall back cleanly
    let invalid = HashMap::from([
        ("PORT", "not-a-port"),
        ("NATS_MAX_DELIVER", "0"),
        ("LOG_DIR", "   "),
    ]);
    let fallback = Config::from_lookup(|k| invalid.get(k).map(|v| (*v).to_string()));
    assert_eq!(fallback.port, 8082);
    assert_eq!(fallback.nats_max_deliver, 5);
    assert!(fallback.log_dir.is_none());

    // Exercise from_env() entrypoint directly
    let _ = Config::from_env();
}

#[test]
fn daily_file_writer_and_tee_writer_roll_over_and_handle_errors() {
    let dir = std::env::temp_dir().join(format!("smiths-log-test-{}", Uuid::new_v4()));
    let day = Arc::new(AtomicU32::new(13));
    let day_clock = Arc::clone(&day);

    let writer = DailyFileWriter::with_clock(
        &dir,
        "smiths",
        Box::new(move || {
            NaiveDate::from_ymd_opt(2026, 12, day_clock.load(Ordering::SeqCst))
                .expect("valid test date")
        }),
    )
    .expect("init daily writer");

    let tee = StdoutAndDailyFile::new(writer);
    {
        let mut handle = tee.make_writer();
        handle.write_all(b"{\"msg\":\"day1-a\"}\n").unwrap();
        handle.write_all(b"{\"msg\":\"day1-b\"}\n").unwrap();
        handle.flush().unwrap();
    }

    day.store(14, Ordering::SeqCst);
    {
        let mut handle = tee.make_writer();
        handle.write_all(b"{\"msg\":\"day2-a\"}\n").unwrap();
        handle.flush().unwrap();
    }

    let day1 = fs::read_to_string(dir.join("smiths-2026-12-13.log")).expect("read day1");
    assert_eq!(day1, "{\"msg\":\"day1-a\"}\n{\"msg\":\"day1-b\"}\n");

    let day2 = fs::read_to_string(dir.join("smiths-2026-12-14.log")).expect("read day2");
    assert_eq!(day2, "{\"msg\":\"day2-a\"}\n");

    // DailyFileWriter::new exercises default UTC clock
    let default_writer = DailyFileWriter::new(&dir, "smiths-default");
    assert!(default_writer.is_ok());

    // Opening a log directory where a regular file already exists fails cleanly
    let blocking_file = dir.join("not-a-dir");
    fs::write(&blocking_file, b"x").unwrap();
    assert!(DailyFileWriter::new(&blocking_file, "smiths").is_err());

    let _ = fs::remove_dir_all(&dir);
}
