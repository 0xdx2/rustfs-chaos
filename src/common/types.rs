use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use tokio::sync::RwLock;

// ─── Target mode ──────────────────────────────────────────────────────────────

/// Deployment topology where chaos will be injected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TargetMode {
    K8s,
    K3s,
    Physical,
    Hybrid,
}

impl fmt::Display for TargetMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TargetMode::K8s => write!(f, "k8s"),
            TargetMode::K3s => write!(f, "k3s"),
            TargetMode::Physical => write!(f, "physical"),
            TargetMode::Hybrid => write!(f, "hybrid"),
        }
    }
}

// ─── State machine phases ─────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Init,
    Baseline,
    Warmup,
    Inject,
    Observe,
    Recover,
    Validate,
    Report,
    Done,
}

impl fmt::Display for Phase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PhaseRecord {
    pub phase: Phase,
    pub started_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
    pub notes: Option<String>,
}

impl PhaseRecord {
    pub fn start(phase: Phase) -> Self {
        Self {
            phase,
            started_at: Utc::now(),
            ended_at: None,
            notes: None,
        }
    }

    pub fn finish(&mut self) {
        self.ended_at = Some(Utc::now());
    }

    pub fn duration_secs(&self) -> Option<f64> {
        self.ended_at.map(|e| {
            (e.timestamp_millis() - self.started_at.timestamp_millis()) as f64 / 1000.0
        })
    }
}

// ─── Chaos attack handle ──────────────────────────────────────────────────────

/// Opaque handle to an active chaos injection.
/// Held by the orchestrator so it can recover or query status later.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttackHandle {
    /// CR name (K8s) or attack UID returned by Chaosd service mode.
    pub id: String,
    /// Chaos Mesh resource kind ("PodChaos", "NetworkChaos", …) or
    /// Chaosd attack type ("process", "network", "stress", "clock", "disk").
    pub kind: String,
    /// Kubernetes namespace; None for physical-machine attacks.
    pub namespace: Option<String>,
    pub injected_at: DateTime<Utc>,
}

// ─── Object write ledger ──────────────────────────────────────────────────────

/// One row in the write ledger: persisted for every successful PUT so the
/// validator can recheck the object later.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LedgerEntry {
    pub key: String,
    pub version: Option<String>,
    /// Hex SHA-256 digest of the raw object body at write time.
    pub sha256: String,
    pub size: u64,
    pub written_at: DateTime<Utc>,
}

/// Thread-safe store for ledger entries.
#[derive(Clone)]
pub struct LedgerStore {
    inner: Arc<RwLock<Vec<LedgerEntry>>>,
}

impl LedgerStore {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(Vec::new())),
        }
    }

    pub async fn append(&self, entry: LedgerEntry) {
        self.inner.write().await.push(entry);
    }

    pub async fn snapshot(&self) -> Vec<LedgerEntry> {
        self.inner.read().await.clone()
    }

    #[allow(dead_code)]
    pub async fn len(&self) -> usize {
        self.inner.read().await.len()
    }
}

impl Default for LedgerStore {
    fn default() -> Self {
        Self::new()
    }
}

// ─── Loki log entry ──────────────────────────────────────────────────────────

/// A single log line returned from Loki, captured during the chaos run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LokiLogEntry {
    /// Milliseconds since Unix epoch (parsed from Loki's nanosecond timestamp).
    pub timestamp_ms: i64,
    /// Log level extracted from stream labels or structured JSON (e.g. "error").
    pub level: String,
    /// Full set of Loki stream labels for this log stream.
    pub labels: HashMap<String, String>,
    /// Raw log line.
    pub message: String,
}

// ─── SLO sampling ────────────────────────────────────────────────────────────

/// One point-in-time SLO measurement collected every sample interval.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SloSample {
    pub timestamp_ms: i64,
    /// Fraction of HTTP 5xx responses in the trailing 10 s window (0.0–1.0).
    pub rate_5xx: f64,
    pub p99_read_ms: f64,
    pub p99_write_ms: f64,
    pub throughput_rps: f64,
}

// ─── Validation summary ───────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidationSummary {
    pub object_checks: u64,
    pub object_failures: u64,
    pub metadata_ok: bool,
    /// None means the replica check was skipped (e.g. physical-only run).
    pub replica_ok: Option<bool>,
    pub finished_at: DateTime<Utc>,
}

impl ValidationSummary {
    pub fn passed(&self) -> bool {
        self.object_failures == 0 && self.metadata_ok && self.replica_ok.unwrap_or(true)
    }
}

// ─── Verdict ─────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", content = "detail", rename_all = "snake_case")]
pub enum Verdict {
    Pass,
    Fail { reason: String },
    Aborted { reason: String },
}

impl Verdict {
    #[allow(dead_code)]
    pub fn is_pass(&self) -> bool {
        matches!(self, Verdict::Pass)
    }
}

impl fmt::Display for Verdict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Verdict::Pass => write!(f, "PASS"),
            Verdict::Fail { reason } => write!(f, "FAIL — {}", reason),
            Verdict::Aborted { reason } => write!(f, "ABORTED — {}", reason),
        }
    }
}

// ─── Full run record ──────────────────────────────────────────────────────────

/// Complete record of a scenario execution; persisted to checkpoint.json and
/// included verbatim in the final report.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScenarioRun {
    pub run_id: String,
    pub scenario_name: String,
    pub seed: Option<u64>,
    pub target_mode: TargetMode,
    #[serde(default)]
    pub replay_hint: Option<ReplayHint>,
    pub phases: Vec<PhaseRecord>,
    pub attack_handles: Vec<AttackHandle>,
    pub slo_samples: Vec<SloSample>,
    /// Error-level log entries collected from Loki for this run.
    /// Empty when Loki is not configured.
    #[serde(default)]
    pub log_entries: Vec<LokiLogEntry>,
    pub validation: Option<ValidationSummary>,
    pub verdict: Verdict,
    pub started_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
}

impl ScenarioRun {
    pub fn new(
        run_id: String,
        scenario_name: String,
        target_mode: TargetMode,
        seed: Option<u64>,
    ) -> Self {
        Self {
            run_id,
            scenario_name,
            seed,
            target_mode,
            replay_hint: None,
            phases: Vec::new(),
            attack_handles: Vec::new(),
            slo_samples: Vec::new(),
            log_entries: Vec::new(),
            validation: None,
            verdict: Verdict::Aborted {
                reason: "run did not complete".to_string(),
            },
            started_at: Utc::now(),
            ended_at: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ReplayHint {
    #[serde(default)]
    pub workload_driver: Option<String>,
    #[serde(default)]
    pub s3_endpoints: Vec<String>,
    #[serde(default)]
    pub matrix_profiles: Vec<String>,
    #[serde(default)]
    pub lifecycle_actions: Vec<String>,
    #[serde(default)]
    pub notes: Vec<String>,
}

// ─── Workload operating phase ─────────────────────────────────────────────────

/// Communicated to the RateController so it can throttle workload appropriately
/// during each orchestration phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkloadPhase {
    Baseline,
    Warmup,
    Inject,   // maintain ≥80 % of target QPS; never stop load during fault
    Recover,
}

// ─── Stop reason ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct StopReason {
    pub reason: String,
    /// True when the stop is due to data corruption (zero-tolerance path).
    pub is_corruption: bool,
}
