use anyhow::{Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};

use crate::common::types::AttackHandle;
use super::{AttackStatus, ChaosAdapter};

// ─── Chaosd REST API types ────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(dead_code)]
pub struct ChaosdAttackRequest {
    /// Attack type, e.g. "process", "network", "stress", "clock", "disk", "file"
    #[serde(rename = "kind")]
    pub kind: String,
    /// Duration in seconds; 0 means permanent until explicit recovery.
    #[serde(rename = "duration")]
    pub duration_secs: u64,
    /// Type-specific parameters (passed through verbatim from the config spec).
    #[serde(flatten)]
    pub spec: serde_json::Value,
}

/// Minimal response from `POST /api/attack/<type>`
#[derive(Debug, Deserialize)]
struct ChaosdCreateResponse {
    uid: String,
}

/// Minimal response from `GET /api/attack/<uid>`
#[derive(Debug, Deserialize)]
struct ChaosdAttackDetail {
    uid: String,
    status: String, // "Running" | "Recovered" | "Finished" | "Error"
}

// ─── Adapter ─────────────────────────────────────────────────────────────────

pub struct ChaosdAdapter {
    base_url: String,
    client: Client,
}

impl ChaosdAdapter {
    pub fn new(host: &str, port: u16) -> Self {
        let client = Client::builder()
            .timeout(std::time::Duration::from_secs(15))
            .build()
            .expect("reqwest::Client build should never fail");

        Self {
            base_url: format!("http://{}:{}", host, port),
            client,
        }
    }

    fn attack_url(&self, attack_type: &str) -> String {
        format!("{}/api/attack/{}", self.base_url, attack_type.to_lowercase())
    }

    fn recover_url(&self, uid: &str) -> String {
        format!("{}/api/attack/{}/recover", self.base_url, uid)
    }

    fn status_url(&self, uid: &str) -> String {
        format!("{}/api/attack/{}", self.base_url, uid)
    }
}

#[async_trait]
impl ChaosAdapter for ChaosdAdapter {
    async fn inject(
        &self,
        step_name: &str,
        kind: &str,
        _namespace: &str,
        spec: &serde_json::Value,
        duration_secs: Option<u64>,
    ) -> Result<AttackHandle> {
        let mut body = spec.clone();
        if let Some(dur) = duration_secs {
            body["duration"] = serde_json::Value::String(format!("{}s", dur));
        }

        let resp = self
            .client
            .post(&self.attack_url(kind))
            .json(&body)
            .send()
            .await
            .with_context(|| format!("chaosd inject '{}' → {}", step_name, self.attack_url(kind)))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            anyhow::bail!(
                "chaosd returned {} for '{}': {}",
                status, step_name, text
            );
        }

        let created: ChaosdCreateResponse = resp
            .json()
            .await
            .context("parsing chaosd create response")?;

        let handle = AttackHandle {
            id: created.uid.clone(),
            kind: kind.to_string(),
            namespace: None, // physical machine — no K8s namespace
            injected_at: Utc::now(),
        };

        info!(
            step = step_name,
            kind, uid = %created.uid,
            host = %self.base_url,
            "chaosd attack started"
        );

        Ok(handle)
    }

    async fn recover(&self, handle: &AttackHandle) -> Result<()> {
        let resp = self
            .client
            .put(&self.recover_url(&handle.id))
            .send()
            .await
            .with_context(|| format!("chaosd recover '{}'", handle.id))?;

        if !resp.status().is_success() {
            let st = resp.status();
            // 404 means attack already expired/recovered — treat as success
            if st.as_u16() == 404 {
                debug!(uid = %handle.id, "chaosd attack already gone during recover");
                return Ok(());
            }
            let text = resp.text().await.unwrap_or_default();
            anyhow::bail!("chaosd recover {} returned {}: {}", handle.id, st, text);
        }

        info!(uid = %handle.id, "chaosd attack recovered");
        Ok(())
    }

    async fn status(&self, handle: &AttackHandle) -> Result<AttackStatus> {
        let resp = self
            .client
            .get(&self.status_url(&handle.id))
            .send()
            .await
            .with_context(|| format!("chaosd status '{}'", handle.id))?;

        if resp.status().as_u16() == 404 {
            return Ok(AttackStatus::Recovered);
        }

        if !resp.status().is_success() {
            warn!(uid = %handle.id, status = ?resp.status(), "chaosd status call failed");
            return Ok(AttackStatus::Failed(format!(
                "HTTP {}",
                resp.status()
            )));
        }

        let detail: ChaosdAttackDetail = resp
            .json()
            .await
            .context("parsing chaosd status response")?;

        match detail.status.as_str() {
            "Running" => Ok(AttackStatus::Running),
            "Recovered" | "Finished" => Ok(AttackStatus::Recovered),
            "Error" => Ok(AttackStatus::Failed("chaosd Error state".to_string())),
            other => {
                warn!(uid = %detail.uid, status = other, "unknown chaosd status");
                Ok(AttackStatus::Pending)
            }
        }
    }

    async fn cleanup_all(&self, _namespace: &str) -> Result<()> {
        // Chaosd doesn't have a "list all" API in service mode.
        // Cleanup is per-UID; the orchestrator always tracks handles explicitly.
        // Log a warning so the caller knows not to depend on this.
        warn!(
            host = %self.base_url,
            "ChaosdAdapter::cleanup_all is a no-op — recover handles individually"
        );
        Ok(())
    }
}
