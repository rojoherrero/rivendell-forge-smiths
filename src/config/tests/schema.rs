use std::collections::HashMap;
use std::time::Duration;

use crate::config::{parse_duration, Config, LoggingConfig};

use super::{repo_default_yaml, with_mem_options};

#[test]
fn parse_duration_supports_compound_go_units_and_rejects_invalid() {
    assert_eq!(parse_duration("250ms").unwrap(), Duration::from_millis(250));
    assert_eq!(parse_duration("5s").unwrap(), Duration::from_secs(5));
    assert_eq!(parse_duration("5m").unwrap(), Duration::from_secs(300));
    assert_eq!(parse_duration("2h").unwrap(), Duration::from_secs(7200));
    assert_eq!(
        parse_duration("1m30s500ms").unwrap(),
        Duration::from_millis(90_500)
    );

    for bad in [
        "",
        "   ",
        "-5s",
        "abc",
        "5d",
        "10",
        "999999999999999999999999h",
    ] {
        assert!(parse_duration(bad).is_err(), "expected {bad:?} to fail");
    }
}

#[test]
fn logging_config_dir_and_tracing_filter_directive() {
    let empty_dir = LoggingConfig {
        dir: "   ".to_string(),
        level: "INFO".to_string(),
    };
    assert_eq!(empty_dir.log_dir(), None);

    for (level, want) in [
        ("debug", "debug,rivendell_forge_smiths=debug"),
        ("INFO", "info,rivendell_forge_smiths=info"),
        ("warn", "warn,rivendell_forge_smiths=warn"),
        ("warning", "warn,rivendell_forge_smiths=warn"),
        ("error", "error,rivendell_forge_smiths=error"),
    ] {
        let log_cfg = LoggingConfig {
            dir: "/var/log/forge".to_string(),
            level: level.to_string(),
        };
        assert_eq!(log_cfg.log_dir(), Some("/var/log/forge"));
        assert_eq!(log_cfg.tracing_filter_directive().unwrap(), want);
    }

    let invalid = LoggingConfig {
        dir: String::new(),
        level: "trace".to_string(),
    };
    assert!(invalid.tracing_filter_directive().is_err());
}

#[test]
fn config_debug_and_display_redact_database_credentials() {
    let files = HashMap::from([("/etc/forge/default.yaml", repo_default_yaml())]);
    let env = HashMap::from([("DATABASE_PASSWORD", "super-secret-smiths-pass")]);

    let cfg = with_mem_options(&["/etc/forge/default.yaml"], env, files, |opts| {
        Config::load_with_options(opts).expect("load config")
    });

    let debug_out = format!("{cfg:?}");
    let display_out = format!("{cfg}");
    let combined = format!("{debug_out}\n{display_out}");

    assert!(!combined.contains("super-secret-smiths-pass"));
    assert!(debug_out.contains("[REDACTED]"));
    assert!(display_out.contains("[REDACTED]"));
    assert!(display_out.contains("rivendell-forge-smiths"));
    assert!(display_out.contains("endpoint=disabled"));
    assert!(display_out.contains("parentbased_always_on"));

    // Also exercise empty-url redaction branch
    let mut cleared = cfg;
    cleared.database.url.clear();
    assert!(!format!("{cleared:?}").contains("[REDACTED]"));
}
