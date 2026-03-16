use chrono::Utc;
use tracing::{debug, warn};

use crate::common::types::LokiLogEntry;
use crate::observe::loki_client::LokiClient;

/// Default maximum number of error-log entries fetched per run.
const DEFAULT_ERROR_LIMIT: usize = 500;

/// Collects error-level log entries from Loki for the duration of a run.
/// Activate by setting `observability.loki` in the suite YAML.
/// A no-op when Loki is not configured.
pub struct LogCollector {
    client: Option<LokiClient>,
    query_override: Option<String>,
    error_limit: usize,
}

impl LogCollector {
    pub fn new(
        loki_url: Option<&str>,
        query_override: Option<String>,
        error_limit: Option<usize>,
    ) -> Self {
        Self {
            client: loki_url.map(LokiClient::new),
            query_override,
            error_limit: error_limit.unwrap_or(DEFAULT_ERROR_LIMIT),
        }
    }

    pub async fn collect(&self, start_ms: i64) -> Vec<LokiLogEntry> {
        let client = match &self.client {
            Some(c) => c,
            None => {
                debug!("Loki not configured — skipping log collection");
                return vec![];
            }
        };

        let end_ms = Utc::now().timestamp_millis();
        let query_override = self.query_override.as_deref();

        match client.query_errors_with(start_ms, end_ms, self.error_limit, query_override).await {
            Ok(entries) => entries,
            Err(e) => {
                warn!(%e, "Loki log collection failed — continuing without logs");
                vec![]
            }
        }
    }

    /// Returns `true` when a Loki endpoint has been configured.
    #[allow(dead_code)]
    pub fn is_configured(&self) -> bool {
        self.client.is_some()
    }
}

impl Default for LogCollector {
    fn default() -> Self {
        Self::new(None, None, None)
    }
}
