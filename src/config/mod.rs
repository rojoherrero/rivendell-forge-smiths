mod duration;
mod env;
mod overlay;
mod schema;
mod validate;

#[cfg(test)]
mod tests;

use std::io;

use anyhow::{bail, Context};
use serde::de::DeserializeOwned;

pub use duration::parse_duration;
pub use schema::{
    AuthConfig, Config, DatabaseConfig, LoggingConfig, NatsConfig, ObservabilityConfig,
    OutboxConfig, ServerConfig,
};

use self::env::{apply_env_overrides, apply_secret_files, non_empty_env, override_parsed};
use self::overlay::PartialConfig;
use self::validate::{finalize_and_validate, validate_port};

/// Strict disk-only search order for the baseline non-secret YAML file.
pub const DEFAULT_CONFIG_PATHS: &[&str] = &["/etc/forge/default.yaml", "config/default.yaml"];

type EnvLookup<'a> = &'a dyn Fn(&str) -> Option<String>;
type FileReader<'a> = &'a dyn Fn(&str) -> io::Result<String>;

/// Injectable I/O hooks for deterministic unit testing.
pub struct LoadOptions<'a> {
    pub default_paths: &'a [&'a str],
    pub getenv: EnvLookup<'a>,
    pub read_file: FileReader<'a>,
}

fn std_getenv(key: &str) -> Option<String> {
    std::env::var(key).ok()
}

fn std_read_file(path: &str) -> io::Result<String> {
    std::fs::read_to_string(path)
}

impl Default for LoadOptions<'static> {
    fn default() -> Self {
        Self {
            default_paths: DEFAULT_CONFIG_PATHS,
            getenv: &std_getenv,
            read_file: &std_read_file,
        }
    }
}

impl Config {
    /// Resolves configuration using the ADR 0011 4-layer precedence:
    /// 1. `default.yaml` (`/etc/forge/default.yaml` -> `config/default.yaml`)
    /// 2. `CONFIG_FILE` YAML overlay
    /// 3. Explicit environment variables
    /// 4. `DATABASE_PASSWORD_FILE` secret file (trimmed)
    pub fn load() -> anyhow::Result<Self> {
        Self::load_with_options(&LoadOptions::default())
    }

    pub fn load_with_options(opts: &LoadOptions<'_>) -> anyhow::Result<Self> {
        let mut cfg = load_yaml_base_and_overlay(opts)?;
        apply_env_overrides(&mut cfg, opts.getenv)?;
        apply_secret_files(&mut cfg, opts)?;
        finalize_and_validate(&mut cfg)?;
        Ok(cfg)
    }
}

/// Resolves only `server.port` (`default.yaml` -> `CONFIG_FILE` -> `PORT`)
/// without reading or validating secrets so `--healthcheck` remains lightweight.
pub fn load_healthcheck_port() -> anyhow::Result<u16> {
    load_healthcheck_port_with_options(&LoadOptions::default())
}

pub fn load_healthcheck_port_with_options(opts: &LoadOptions<'_>) -> anyhow::Result<u16> {
    let mut cfg = load_yaml_base_and_overlay(opts)?;
    override_parsed(opts.getenv, "PORT", &mut cfg.server.port)?;
    validate_port("server.port", cfg.server.port)?;
    Ok(cfg.server.port)
}

fn load_yaml_base_and_overlay(opts: &LoadOptions<'_>) -> anyhow::Result<Config> {
    let (default_path, raw_default) = read_first_existing_file(opts.default_paths, opts.read_file)?;
    let mut cfg: Config = decode_single_yaml_doc(&default_path, &raw_default, false)?
        .ok_or_else(|| anyhow::anyhow!("parse YAML {default_path:?}: file is empty"))?;

    if let Some(overlay_path) = non_empty_env(opts.getenv, "CONFIG_FILE") {
        let raw_overlay = (opts.read_file)(&overlay_path)
            .with_context(|| format!("read CONFIG_FILE {overlay_path:?}"))?;
        if let Some(overlay) =
            decode_single_yaml_doc::<PartialConfig>(&overlay_path, &raw_overlay, true)?
        {
            overlay.apply_to(&mut cfg);
        }
    }

    Ok(cfg)
}

fn read_first_existing_file(
    paths: &[&str],
    read_file: FileReader<'_>,
) -> anyhow::Result<(String, String)> {
    for path in paths {
        match (read_file)(path) {
            Ok(content) => return Ok(((*path).to_string(), content)),
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => {
                return Err(err).with_context(|| format!("read default config {path:?}"));
            }
        }
    }
    bail!(
        "default config file not found (searched: {})",
        paths.join(", ")
    );
}

fn decode_single_yaml_doc<T>(
    source: &str,
    raw: &str,
    allow_empty: bool,
) -> anyhow::Result<Option<T>>
where
    T: DeserializeOwned,
{
    if is_yaml_blank(raw) {
        if allow_empty {
            return Ok(None);
        }
        bail!("parse YAML {source:?}: file is empty");
    }

    let mut docs = serde_yaml_ng::Deserializer::from_str(raw);
    let Some(first) = docs.next() else {
        return Ok(None);
    };
    let parsed = T::deserialize(first).with_context(|| format!("parse YAML {source:?}"))?;
    if docs.next().is_some() {
        bail!("parse YAML {source:?}: unexpected trailing YAML document");
    }
    Ok(Some(parsed))
}

fn is_yaml_blank(raw: &str) -> bool {
    raw.lines().all(|line| {
        let trimmed = line.trim();
        trimmed.is_empty() || trimmed.starts_with('#')
    })
}
