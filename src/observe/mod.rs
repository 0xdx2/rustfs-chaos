use anyhow::Result;

use crate::common::types::{LokiLogEntry, SloSample};
use crate::config::schema::SuiteConfig;

pub mod loki_client;
pub mod prometheus;
pub mod k8s_events;
pub mod log_collector;

pub use prometheus::PrometheusObserver;
pub use k8s_events::{K8sEventsCollector, K8sEvent};
pub use log_collector::LogCollector;

// ─── ObserverSet ──────────────────────────────────────────────────────────────

/// Aggregates all observability probes and provides a single sample call.
pub struct ObserverSet {
    pub prometheus: Option<PrometheusObserver>,
    #[allow(dead_code)]
    pub events: Option<K8sEventsCollector>,
    /// Log collector backed by Loki.  `is_configured()` returns true when a
    /// Loki endpoint was provided; otherwise all calls are no-ops.
    pub logs: LogCollector,
}

impl ObserverSet {
    pub async fn new(cfg: &SuiteConfig) -> Result<Self> {
        let obs = cfg.suite.observability.as_ref();

        let prometheus = obs
            .and_then(|o| o.prometheus.as_deref())
            .map(PrometheusObserver::new);

        let events = Some(
            K8sEventsCollector::new(
                cfg.suite.target.kubeconfig.as_deref(),
                &cfg.suite.target.namespace,
            )
            .await?,
        );

        let logs = LogCollector::new(
            obs.and_then(|o| o.loki.as_deref()),
            obs.and_then(|o| o.loki_query.clone()),
            obs.and_then(|o| o.loki_error_limit),
        );

        Ok(Self {
            prometheus,
            events,
            logs,
        })
    }

    /// Collect a single SLO sample from Prometheus.
    ///
    /// Returns a zeroed sample when Prometheus is not configured so the
    /// orchestrator can still ingest and store partial data.
    pub async fn sample_slo(&self) -> Result<SloSample> {
        match &self.prometheus {
            Some(p) => p.sample().await,
            None => Ok(SloSample {
                timestamp_ms: chrono::Utc::now().timestamp_millis(),
                rate_5xx: 0.0,
                p99_read_ms: 0.0,
                p99_write_ms: 0.0,
                throughput_rps: 0.0,
            }),
        }
    }

    /// Collect recent K8s warning events (best-effort).
    #[allow(dead_code)]
    pub async fn collect_events(&self) -> Vec<K8sEvent> {
        match &self.events {
            Some(e) => e.recent_warnings().await.unwrap_or_default(),
            None => vec![],
        }
    }

    /// Collect error-level log entries from Loki since `start_ms`.
    ///
    /// Returns an empty `Vec` when Loki is not configured.  Never returns an
    /// error — query failures are logged as warnings and silently swallowed so
    /// a Loki outage cannot abort a chaos run.
    pub async fn collect_error_logs(&self, start_ms: i64) -> Vec<LokiLogEntry> {
        self.logs.collect(start_ms).await
    }
}
