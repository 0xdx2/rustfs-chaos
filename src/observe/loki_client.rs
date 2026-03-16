use anyhow::{Context, Result};
use reqwest::Client;
use serde::Deserialize;
use std::collections::HashMap;
use tracing::debug;

use crate::common::types::LokiLogEntry;

// ─── Loki HTTP API types ──────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct LokiResponse {
    status: String,
    data: LokiData,
}

#[derive(Debug, Deserialize)]
struct LokiData {
    result: Vec<LokiStream>,
}

#[derive(Debug, Deserialize)]
struct LokiStream {
    stream: HashMap<String, String>,
    /// Each element is `[<nanosecond-timestamp-string>, <log-line>]`.
    values: Vec<(String, String)>,
}

// ─── LokiClient ──────────────────────────────────────────────────────────────

/// Thin wrapper around the Loki HTTP query API.
///
/// Configure the endpoint in the YAML config:
/// ```yaml
/// suite:
///   observability:
///     loki: http://loki:3100
/// ```
///
/// The default LogQL query targets RustFS pods and filters for error/fatal
/// log levels.  Override it entirely at run-time with the
/// `RUSTFS_LOKI_QUERY` environment variable.
pub struct LokiClient {
    base_url: String,
    client: Client,
}

impl LokiClient {
    pub fn new(url: &str) -> Self {
        let client = Client::builder()
            .timeout(std::time::Duration::from_secs(15))
            .build()
            .expect("reqwest::Client build should not fail");

        Self {
            base_url: url.trim_end_matches('/').to_string(),
            client,
        }
    }

    /// Query Loki for error-level logs in `[start_ms, end_ms]` (ms since epoch).
    #[allow(dead_code)]
    pub async fn query_errors(
        &self,
        start_ms: i64,
        end_ms: i64,
        limit: usize,
    ) -> Result<Vec<LokiLogEntry>> {
        self.query_errors_with(start_ms, end_ms, limit, None).await
    }

    /// Same as `query_errors` but accepts an explicit LogQL query override.
    pub async fn query_errors_with(
        &self,
        start_ms: i64,
        end_ms: i64,
        limit: usize,
        query_override: Option<&str>,
    ) -> Result<Vec<LokiLogEntry>> {
        let query = if let Some(q) = query_override {
            q.to_string()
        } else {
            std::env::var("RUSTFS_LOKI_QUERY").unwrap_or_else(|_| {
                std::env::var("RUSTFS_LOKI_APP_SELECTOR")
                    .map(|sel| format!(r#"{{{}}} | json | level =~ "(?i)(error|fatal)""#, sel))
                    .unwrap_or_else(|_| {
                        r#"{app=~"rustfs.*"} | json | level =~ "(?i)(error|fatal)""#.to_string()
                    })
            })
        };

        // Loki expects nanosecond timestamps as strings.
        let start_ns = (start_ms * 1_000_000).to_string();
        let end_ns = (end_ms * 1_000_000).to_string();
        let limit_str = limit.to_string();

        let url = format!("{}/loki/api/v1/query_range", self.base_url);

        let resp = self
            .client
            .get(&url)
            .query(&[
                ("query", query.as_str()),
                ("start", start_ns.as_str()),
                ("end", end_ns.as_str()),
                ("limit", limit_str.as_str()),
                ("direction", "forward"),
            ])
            .send()
            .await
            .context("sending Loki query_range request")?;

        // Surface HTTP-level errors before trying to deserialise.
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            anyhow::bail!("Loki HTTP {}: {}", status, body);
        }

        let loki_resp: LokiResponse = resp
            .json()
            .await
            .context("deserialising Loki response")?;

        if loki_resp.status != "success" {
            anyhow::bail!(
                "Loki query returned non-success status: {}",
                loki_resp.status
            );
        }

        let mut entries: Vec<LokiLogEntry> = Vec::new();

        for stream in loki_resp.data.result {
            // Prefer the "level" label from Loki stream labels; fall back to
            // "error" since the query already filters for error/fatal lines.
            let level = stream
                .stream
                .get("level")
                .or_else(|| stream.stream.get("severity"))
                .cloned()
                .unwrap_or_else(|| "error".to_string());

            for (ts_nano_str, line) in stream.values {
                let ts_ns: i64 = ts_nano_str.parse().unwrap_or(0);
                entries.push(LokiLogEntry {
                    timestamp_ms: ts_ns / 1_000_000,
                    level: level.clone(),
                    labels: stream.stream.clone(),
                    message: line,
                });
            }
        }

        // Ensure chronological order regardless of Loki stream interleaving.
        entries.sort_by_key(|e| e.timestamp_ms);

        debug!(
            start_ms,
            end_ms,
            returned = entries.len(),
            query,
            "Loki error-log query complete"
        );

        Ok(entries)
    }
}
