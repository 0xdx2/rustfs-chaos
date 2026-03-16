use anyhow::Result;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::common::types::{LedgerStore, WorkloadPhase};

pub mod s3_profile;
pub mod rate_controller;
pub mod pod_launcher;

pub use s3_profile::S3WorkloadEngine;
pub use rate_controller::RateController;

// ─── WorkloadStats ────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkloadStats {
    pub total_puts: u64,
    pub total_gets: u64,
    pub failed_puts: u64,
    pub failed_gets: u64,
    pub bytes_written: u64,
    pub duration_secs: f64,
    #[serde(default)]
    pub workload_driver: Option<String>,
    #[serde(default)]
    pub external_runs: u64,
    #[serde(default)]
    pub external_failures: u64,
    #[serde(default)]
    pub execution_notes: Vec<String>,
}

// ─── WorkloadEngine trait ─────────────────────────────────────────────────────

/// Abstraction over the way workload is generated against the RustFS cluster.
///
/// Calling sequence: `start()` → `set_phase()` (multiple) → `stop()`.
#[async_trait]
pub trait WorkloadEngine: Send + Sync {
    /// Start background I/O; returns a handle that can be stopped later.
    async fn start(&self) -> Result<WorkloadHandle>;

    /// Change the operating rate / behaviour for the current orchestration phase.
    async fn set_phase(&self, handle: &WorkloadHandle, phase: WorkloadPhase) -> Result<()>;

    /// Stop the workload gracefully and return accumulated statistics.
    async fn stop(&self, handle: WorkloadHandle) -> Result<WorkloadStats>;
}

// ─── WorkloadHandle ───────────────────────────────────────────────────────────

/// Opaque handle returned by [`WorkloadEngine::start`].
///
/// Contains a shutdown signal and a reference to the shared ledger so the
/// orchestrator can hand it off to the validator after workload stops.
pub struct WorkloadHandle {
    /// Trigger graceful shutdown of the background task.
    pub stop_tx: tokio::sync::oneshot::Sender<()>,
    /// Phase change channel (WorkloadPhase announcements).
    pub phase_tx: tokio::sync::watch::Sender<WorkloadPhase>,
    /// Shared ledger of all successfully written objects.
    pub ledger: LedgerStore,
    /// Joined to wait for the background task to finish.
    pub join: tokio::task::JoinHandle<WorkloadStats>,
}
