use anyhow::{Context, Result};
use chrono::Utc;
use reqwest::Client;
use serde::Deserialize;
use tracing::debug;

use crate::common::types::SloSample;

const DEFAULT_QUERY_5XX: &str = r#"sum(rate(http_requests_total{status=~"5.."}[10s])) / sum(rate(http_requests_total[10s]))"#;
const DEFAULT_QUERY_P99_READ: &str = r#"histogram_quantile(0.99, sum(rate(http_request_duration_seconds_bucket{method="GET"}[1m])) by (le)) * 1000"#;
const DEFAULT_QUERY_P99_WRITE: &str = r#"histogram_quantile(0.99, sum(rate(http_request_duration_seconds_bucket{method="PUT"}[1m])) by (le)) * 1000"#;
const DEFAULT_QUERY_RPS: &str = r#"sum(rate(http_requests_total[10s]))"#;

const ENV_METRIC_5XX: &str = "RUSTFS_METRIC_5XX_RATE";
const ENV_METRIC_P99_READ: &str = "RUSTFS_METRIC_P99_READ";
const ENV_METRIC_P99_WRITE: &str = "RUSTFS_METRIC_P99_WRITE";
const ENV_METRIC_RPS: &str = "RUSTFS_METRIC_RPS";

// ─── Prometheus HTTP API types ────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct QueryResponse {
    status: String,
    data: QueryData,
}

#[derive(Debug, Deserialize)]
struct QueryData {
    result: Vec<VectorResult>,
}

#[derive(Debug, Deserialize)]
struct VectorResult {
    value: (f64, serde_json::Value),
}

// ─── Observer ─────────────────────────────────────────────────────────────────

pub struct PrometheusObserver {
    base_url: String,
    client: Client,
}

impl PrometheusObserver {
    pub fn new(url: &str) -> Self {
        let client = Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .expect("reqwest::Client build should not fail");

        Self {
            base_url: url.trim_end_matches('/').to_string(),
            client,
        }
    }

    /// Query the Prometheus instant API and return the first scalar result.
    async fn instant_query(&self, query: &str) -> Result<f64> {
        let url = format!("{}/api/v1/query", self.base_url);

        let resp: QueryResponse = self
            .client
            .get(&url)
            .query(&[("query", query)])
            .send()
            .await
            .with_context(|| format!("Prometheus query: {}", query))?
            .json()
            .await
            .context("parsing Prometheus response")?;

        if resp.status != "success" {
            anyhow::bail!("Prometheus query failed: status={}", resp.status);
        }

        let value = resp
            .data
            .result
            .first()
            .map(|r| r.value.1.as_str().unwrap_or("0").parse::<f64>().unwrap_or(0.0))
            .unwrap_or(0.0);

        debug!(query, value, "Prometheus instant query");
        Ok(value)
    }

    pub async fn sample(&self) -> Result<SloSample> {
        let q_error_rate = std::env::var(ENV_METRIC_5XX).unwrap_or_else(|_| DEFAULT_QUERY_5XX.to_string());
        let q_p99_read   = std::env::var(ENV_METRIC_P99_READ).unwrap_or_else(|_| DEFAULT_QUERY_P99_READ.to_string());
        let q_p99_write  = std::env::var(ENV_METRIC_P99_WRITE).unwrap_or_else(|_| DEFAULT_QUERY_P99_WRITE.to_string());
        let q_rps        = std::env::var(ENV_METRIC_RPS).unwrap_or_else(|_| DEFAULT_QUERY_RPS.to_string());

        let (rate_5xx, p99_read, p99_write, rps) = tokio::try_join!(
            self.instant_query(&q_error_rate),
            self.instant_query(&q_p99_read),
            self.instant_query(&q_p99_write),
            self.instant_query(&q_rps),
        )?;

        Ok(SloSample {
            timestamp_ms: Utc::now().timestamp_millis(),
            rate_5xx: rate_5xx.clamp(0.0, 1.0),
            p99_read_ms: p99_read.max(0.0),
            p99_write_ms: p99_write.max(0.0),
            throughput_rps: rps.max(0.0),
        })
    }
}
