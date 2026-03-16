use anyhow::Result;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::common::types::AttackHandle;

// ─── Public trait ─────────────────────────────────────────────────────────────

/// Abstraction over Chaos Mesh K8s CRDs and Chaosd service-mode attacks.
#[async_trait]
pub trait ChaosAdapter: Send + Sync {
    /// Create a chaos resource and return a handle the caller must retain.
    async fn inject(
        &self,
        step_name: &str,
        kind: &str,
        namespace: &str,
        spec: &serde_json::Value,
        duration_secs: Option<u64>,
    ) -> Result<AttackHandle>;

    /// Delete or cancel the attack identified by `handle`.
    async fn recover(&self, handle: &AttackHandle) -> Result<()>;

    /// Query whether the attack is still active.
    async fn status(&self, handle: &AttackHandle) -> Result<AttackStatus>;

    /// Emergency cleanup: delete every chaos CR in the namespace.
    async fn cleanup_all(&self, namespace: &str) -> Result<()>;
}

// ─── Status ───────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AttackStatus {
    /// Chaos is active (AllInjected = true, AllRecovered = false).
    Running,
    /// Chaos has fully recovered (AllRecovered = true).
    Recovered,
    /// Unknown / CRD not found yet (still propagating).
    Pending,
    /// Something went wrong.
    Failed(String),
}

// ─── Factory ─────────────────────────────────────────────────────────────────

pub mod k8s_chaosmesh;
pub mod chaosd_client;
pub mod workflow;
pub mod manual_adapter;

pub use k8s_chaosmesh::K8sChaosAdapter;
pub use chaosd_client::ChaosdAdapter;
pub use manual_adapter::ManualChaosAdapter;

use crate::common::types::TargetMode;
use crate::config::schema::SuiteConfig;

/// Build the concrete adapter that matches the configured target mode.
pub async fn create_adapter(cfg: &SuiteConfig) -> Result<Box<dyn ChaosAdapter>> {
    match cfg.suite.target.mode {
        TargetMode::K8s | TargetMode::K3s => {
            let adapter =
                K8sChaosAdapter::new(cfg.suite.target.kubeconfig.as_deref()).await?;
            Ok(Box::new(adapter) as Box<dyn ChaosAdapter>)
        }
        TargetMode::Physical => {
            let use_manual = cfg.suite.target.manual_chaos.unwrap_or_else(|| {
                cfg.suite.target.chaosd_nodes.is_empty()
            });

            if use_manual {
                Ok(Box::new(ManualChaosAdapter::new()) as Box<dyn ChaosAdapter>)
            } else {
                let node = cfg
                    .suite
                    .target
                    .chaosd_nodes
                    .first()
                    .ok_or_else(|| anyhow::anyhow!(
                        "manual_chaos=false but no chaosd_nodes configured; \
                         set manual_chaos: true or add at least one chaosd_nodes entry"
                    ))?;
                let adapter = ChaosdAdapter::new(&node.host, node.port);
                Ok(Box::new(adapter) as Box<dyn ChaosAdapter>)
            }
        }
        TargetMode::Hybrid => {
            // For Hybrid, return the K8s adapter as primary.
            // The orchestrator can instantiate ChaosdAdapter per-node separately.
            let adapter =
                K8sChaosAdapter::new(cfg.suite.target.kubeconfig.as_deref()).await?;
            Ok(Box::new(adapter) as Box<dyn ChaosAdapter>)
        }
    }
}
