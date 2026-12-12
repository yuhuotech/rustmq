use std::time::Duration;

use crate::error::{Result, RustMqError};

/// Parses a single positive RocketMQ delay level token such as `"500ms"`, `"1s"`, `"5m"`, `"2h"`, `"1d"`.
pub fn parse_delay_duration(raw: &str) -> Result<Duration> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(RustMqError::Config("delay duration cannot be empty".into()));
    }

    let split_idx = s
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(s.len());
    let (num_part, unit_part) = s.split_at(split_idx);
    if num_part.is_empty() || unit_part.is_empty() {
        return Err(RustMqError::Config(format!(
            "invalid delay duration '{raw}': expected <number><ms|s|m|h|d>"
        )));
    }

    let value: u64 = num_part.parse().map_err(|e| {
        RustMqError::Config(format!("invalid delay duration '{raw}': {e}"))
    })?;
    if value == 0 {
        return Err(RustMqError::Config(format!(
            "delay duration '{raw}' must be greater than zero"
        )));
    }

    let millis = match unit_part {
        "ms" => Some(value),
        "s" => value.checked_mul(1_000),
        "m" => value.checked_mul(60_000),
        "h" => value.checked_mul(3_600_000),
        "d" => value.checked_mul(86_400_000),
        _ => {
            return Err(RustMqError::Config(format!(
                "unsupported delay unit '{unit_part}' in '{raw}'"
            )));
        }
    }
    .ok_or_else(|| RustMqError::Config(format!("delay duration '{raw}' overflows u64 ms")))?;

    Ok(Duration::from_millis(millis))
}

/// Parses a whitespace-separated list of RocketMQ delay levels (1-indexed in protocol).
pub fn parse_delay_levels(raw: &str) -> Result<Vec<Duration>> {
    let tokens: Vec<&str> = raw.split_whitespace().collect();
    if tokens.is_empty() {
        return Err(RustMqError::Config(
            "rocketmq.delay_levels must contain at least one level".into(),
        ));
    }
    tokens.into_iter().map(parse_delay_duration).collect()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{parse_delay_duration, parse_delay_levels};

    #[test]
    fn parses_standard_rocketmq_delay_levels() {
        let levels = parse_delay_levels(
            "1s 5s 10s 30s 1m 2m 3m 4m 5m 6m 7m 8m 9m 10m 20m 30m 1h 2h",
        )
        .unwrap();
        assert_eq!(levels.len(), 18);
        assert_eq!(levels[0], Duration::from_secs(1));
        assert_eq!(levels[17], Duration::from_secs(7200));
        assert_eq!(parse_delay_duration("250ms").unwrap(), Duration::from_millis(250));
    }

    #[test]
    fn rejects_invalid_delay_levels() {
        assert!(parse_delay_levels("").is_err());
        assert!(parse_delay_duration("0s").is_err());
        assert!(parse_delay_duration("10").is_err());
        assert!(parse_delay_duration("10w").is_err());
    }
}
