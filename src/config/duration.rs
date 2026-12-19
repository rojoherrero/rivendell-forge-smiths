use std::time::Duration;

use serde::de::{self, Deserializer};
use serde::Deserialize;

/// Parses Go-style duration strings composed of `ms`, `s`, `m`, and `h` units
/// (e.g. `"250ms"`, `"5s"`, `"5m"`, `"1m30s"`, `"168h"`). Rejects empty,
/// negative, unknown-unit, or overflowing values.
pub fn parse_duration(raw: &str) -> Result<Duration, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("duration must not be empty".to_string());
    }
    if trimmed.starts_with('-') {
        return Err(format!("duration must not be negative: {raw:?}"));
    }

    let bytes = trimmed.as_bytes();
    let mut idx = 0;
    let mut total_ms: u128 = 0;

    while idx < bytes.len() {
        let num_start = idx;
        while idx < bytes.len() && bytes[idx].is_ascii_digit() {
            idx += 1;
        }
        if idx == num_start {
            return Err(format!("invalid duration {raw:?}: expected digits"));
        }
        let value: u128 = trimmed[num_start..idx]
            .parse()
            .map_err(|_| format!("invalid duration {raw:?}: number out of range"))?;

        let unit_start = idx;
        while idx < bytes.len() && bytes[idx].is_ascii_alphabetic() {
            idx += 1;
        }
        let unit = &trimmed[unit_start..idx];
        let multiplier_ms: u128 = match unit {
            "ms" => 1,
            "s" => 1_000,
            "m" => 60_000,
            "h" => 3_600_000,
            _ => {
                return Err(format!(
                    "invalid duration {raw:?}: unsupported unit {unit:?} (use ms, s, m, or h)"
                ))
            }
        };

        let part_ms = value
            .checked_mul(multiplier_ms)
            .ok_or_else(|| format!("invalid duration {raw:?}: overflow"))?;
        total_ms = total_ms
            .checked_add(part_ms)
            .ok_or_else(|| format!("invalid duration {raw:?}: overflow"))?;
    }

    let total_ms_u64 =
        u64::try_from(total_ms).map_err(|_| format!("invalid duration {raw:?}: overflow"))?;
    Ok(Duration::from_millis(total_ms_u64))
}

pub fn deserialize_duration<'de, D>(deserializer: D) -> Result<Duration, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = String::deserialize(deserializer)?;
    parse_duration(&raw).map_err(de::Error::custom)
}

pub fn deserialize_opt_duration<'de, D>(deserializer: D) -> Result<Option<Duration>, D::Error>
where
    D: Deserializer<'de>,
{
    let opt = Option::<String>::deserialize(deserializer)?;
    match opt {
        Some(raw) => parse_duration(&raw).map(Some).map_err(de::Error::custom),
        None => Ok(None),
    }
}
