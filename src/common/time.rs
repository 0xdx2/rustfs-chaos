use chrono::{DateTime, Utc};
use std::time::Duration;

#[allow(dead_code)]
pub fn now_utc() -> DateTime<Utc> {
    Utc::now()
}

#[allow(dead_code)]
pub fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

/// Wall-clock seconds between two timestamps.
#[allow(dead_code)]
pub fn elapsed_secs(start: &DateTime<Utc>, end: &DateTime<Utc>) -> f64 {
    (end.timestamp_millis() - start.timestamp_millis()) as f64 / 1000.0
}

/// Parse a human-readable duration string (e.g. "10m", "2h", "30s").
/// Uses the `humantime` crate format.
pub fn parse_duration(s: &str) -> anyhow::Result<Duration> {
    humantime::parse_duration(s).map_err(|e| anyhow::anyhow!("bad duration '{}': {}", s, e))
}

/// Format a `Duration` back to a compact string.
#[allow(dead_code)]
pub fn format_duration(d: Duration) -> String {
    humantime::format_duration(d).to_string()
}
