use serde::{Deserialize, Serialize};

use crate::common::types::TargetMode;

// ─── Top-level config ─────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SuiteConfig {
    pub suite: SuiteMetadata,
    pub workload: WorkloadConfig,
    pub chaos: ChaosConfig,
    pub validation: ValidationConfig,
}

// ─── Suite metadata ───────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SuiteMetadata {
    pub name: String,
    pub target: TargetConfig,
    pub observability: Option<ObservabilityConfig>,
    pub stop_conditions: StopConditions,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TargetConfig {
    pub mode: TargetMode,
    /// K8s namespace where RustFS and Chaos Mesh are deployed.
    #[serde(default = "default_namespace")]
    pub namespace: String,
    /// Path to kubeconfig; None → use in-cluster config or KUBECONFIG env var.
    #[serde(default)]
    pub kubeconfig: Option<String>,
    /// One entry per physical node that has chaosd running in service mode.
    #[serde(default)]
    pub chaosd_nodes: Vec<ChaosdNodeConfig>,
    pub manual_chaos: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChaosdNodeConfig {
    pub host: String,
    #[serde(default = "default_chaosd_port")]
    pub port: u16,
}

fn default_namespace() -> String {
    "rustfs".to_string()
}
fn default_chaosd_port() -> u16 {
    31767
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObservabilityConfig {
    /// Prometheus base URL, e.g. `http://prometheus:9090`.
    #[serde(default)]
    pub prometheus: Option<String>,
    /// Loki base URL, e.g. `http://loki:3100`.
    /// When set, error-level logs are collected for the full run duration and
    /// included in the final report to aid post-mortem analysis.
    #[serde(default)]
    pub loki: Option<String>,
    /// Custom LogQL query used to filter error logs from Loki.
    /// Defaults to: `{app=~"rustfs.*"} | json | level =~ "(?i)(error|fatal)"`
    /// Can also be overridden at runtime via the `RUSTFS_LOKI_QUERY` env var.
    #[serde(default)]
    pub loki_query: Option<String>,
    pub loki_error_limit: Option<usize>,
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            prometheus: None,
            loki: None,
            loki_query: None,
            loki_error_limit: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StopConditions {
    #[serde(default = "default_max_5xx_rate")]
    pub max_5xx_rate: f64,
    #[serde(default = "default_unrecovered_minutes")]
    pub unrecovered_minutes: u32,
    /// Abort immediately if any object sha256 mismatch is detected.
    #[serde(default)]
    pub abort_on_corruption: bool,
}

impl Default for StopConditions {
    fn default() -> Self {
        Self {
            max_5xx_rate: default_max_5xx_rate(),
            unrecovered_minutes: default_unrecovered_minutes(),
            abort_on_corruption: true,
        }
    }
}

fn default_max_5xx_rate() -> f64 {
    0.20
}
fn default_unrecovered_minutes() -> u32 {
    30
}

// ─── Workload config ──────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkloadConfig {
    /// Number of concurrent S3 client goroutines / tasks.
    #[serde(default = "default_clients")]
    pub clients: u32,
    /// Workload generator backend.
    #[serde(default)]
    pub driver: WorkloadDriver,
    /// Total workload duration (also the max inject+observe window), e.g. "2h".
    pub duration: String,
    pub s3: S3Config,
    /// Object sizes to round-robin through during PUT operations.
    #[serde(default = "default_object_sizes")]
    pub object_sizes_bytes: Vec<u64>,
    /// Configuration for minio/warp based pressure testing.
    /// When driver=minio_warp and this section is omitted, sensible defaults are used.
    #[serde(default)]
    pub warp: Option<WarpConfig>,
    /// Matrix profiles for campaign-style chaos tests.
    #[serde(default)]
    pub scenario_matrix: ScenarioMatrixConfig,
    /// Lifecycle operations such as scale-out / scale-in / retire.
    #[serde(default)]
    pub lifecycle_actions: Vec<LifecycleActionConfig>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WorkloadDriver {
    S3SdkWorkers,
    #[default]
    MinioWarp,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct S3Config {
    /// Primary endpoint used by validators and default workload path.
    pub endpoint: String,
    /// Optional endpoint list for multi-node binary deployments.
    #[serde(default)]
    pub endpoints: Vec<String>,
    pub access_key: String,
    pub secret_key: String,
    pub bucket: String,
    #[serde(default = "default_region")]
    pub region: String,
    /// Force path-style addressing (required for MinIO / RustFS).
    #[serde(default = "default_true")]
    pub force_path_style: bool,
}

fn default_clients() -> u32 {
    500
}

fn default_warp_binary() -> String {
    "warp".to_string()
}

fn default_warp_operation() -> String {
    "mixed".to_string()
}

fn default_warp_burst_secs() -> u64 {
    30
}

fn default_region() -> String {
    "us-east-1".to_string()
}
fn default_true() -> bool {
    true
}
fn default_object_sizes() -> Vec<u64> {
    // 1 KB, 4 KB, 64 KB, 1 MB, 8 MB, 64 MB
    vec![1_024, 4_096, 65_536, 1_048_576, 8_388_608, 67_108_864]
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WarpConfig {
    /// Warp executable path.
    #[serde(default = "default_warp_binary")]
    pub binary: String,
    /// Operation kind: put/get/mixed/stat/list/delete/retention/multipart.
    #[serde(default = "default_warp_operation")]
    pub operation: String,
    /// Optional full argument override.  Supports placeholders:
    /// {hosts} {bucket} {access_key} {secret_key} {clients} {duration} {operation}.
    /// Note: use {hosts} (plural) — it expands to the comma-joined host list.
    #[serde(default)]
    pub args: Vec<String>,
    /// Extra passthrough args appended after generated args (e.g. "--autoterm").
    #[serde(default)]
    pub extra_args: Vec<String>,
    /// Optional hosts override; if empty, resolved from s3.endpoints / s3.endpoint.
    /// All hosts are combined into a single --host=h1,h2,... argument so that
    /// warp distributes load across them natively.
    #[serde(default)]
    pub hosts: Vec<String>,
    /// Per-burst execution window in seconds; warp is re-invoked each burst so
    /// that the concurrent count can be adjusted with the workload phase.
    #[serde(default = "default_warp_burst_secs")]
    pub burst_secs: u64,
    /// Pass --noclear so warp does NOT wipe the benchmark bucket before/after
    /// each burst run.  This is critical for chaos testing where the bucket
    /// holds in-flight objects.  Default: true.
    #[serde(default = "default_true")]
    pub no_clear: bool,
    /// Object size passed as --obj.size (e.g. "1MiB", "512KiB", "64KiB").
    /// Falls back to warp's built-in default (1MiB for most operations) when unset.
    #[serde(default)]
    pub obj_size: Option<String>,
}

impl Default for WarpConfig {
    fn default() -> Self {
        Self {
            binary: default_warp_binary(),
            operation: default_warp_operation(),
            args: Vec::new(),
            extra_args: Vec::new(),
            hosts: Vec::new(),
            burst_secs: default_warp_burst_secs(),
            no_clear: true,
            obj_size: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ScenarioMatrixConfig {
    /// Deployment modes to execute in the campaign.
    #[serde(default)]
    pub target_modes: Vec<TargetMode>,
    /// Combined test profiles (topology + load style + chaos style).
    #[serde(default)]
    pub profiles: Vec<MatrixProfile>,
    /// Whether to force performance metric collection in each profile.
    #[serde(default)]
    pub collect_perf_metrics: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MatrixProfile {
    Topology4x4AllChaos,
    Topology16x1AllChaos,
    Threads128AllChaos,
    ScaleRetireStress,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LifecycleActionConfig {
    pub name: String,
    pub action: LifecycleAction,
    #[serde(default)]
    pub trigger: LifecycleTrigger,
    /// StatefulSet name for k8s/k3s scale actions.
    #[serde(default)]
    pub statefulset: Option<String>,
    /// Target replicas for scale-out / scale-in / retire actions.
    #[serde(default)]
    pub replicas: Option<i32>,
    /// Node identifier for physical retirement records.
    #[serde(default)]
    pub node: Option<String>,
    /// Post-action observation window, e.g. "5m".
    #[serde(default)]
    pub collect_for: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleAction {
    ScaleOut,
    ScaleIn,
    Retire,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleTrigger {
    #[default]
    BeforeChaos,
    DuringChaos,
    AfterChaos,
}

// ─── Chaos config ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChaosConfig {
    pub strategy: ChaosStrategy,
    /// Random seed; required when strategy == Random or Storm so runs are
    /// reproducible via `replay --seed`.
    #[serde(default)]
    pub seed: Option<u64>,
    /// Ordered list of chaos steps for Deterministic strategy.
    #[serde(default)]
    pub steps: Vec<ChaosStep>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChaosStrategy {
    Deterministic,
    Random,
    Storm,
}

/// One atomic fault injection step.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChaosStep {
    pub name: String,
    /// Chaos Mesh kind ("PodChaos", "NetworkChaos", "IOChaos", …) or
    /// Chaosd type ("process", "network", "stress", "clock", "disk").
    pub kind: String,
    /// How long to hold the fault before recovery (e.g. "60s", "10m").
    #[serde(default)]
    pub duration: Option<String>,
    /// Raw spec embedded verbatim into the Chaos Mesh CR or Chaosd request.
    pub spec: serde_json::Value,
    #[serde(default)]
    pub risk_level: RiskLevel,
    /// Override the suite-level `manual_chaos` flag for this step only.
    /// When `true`, the orchestrator always pauses and prompts the operator
    /// for this step, regardless of the adapter used.
    /// When `false`, this step is automated even in manual-chaos mode.
    #[serde(default)]
    pub manual: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum RiskLevel {
    #[default]
    Low,
    Medium,
    /// Requires interactive confirmation at runtime (KernelChaos, host shutdown).
    High,
}

// ─── Validation config ────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidationConfig {
    #[serde(default = "default_true")]
    pub object_hash: bool,
    #[serde(default = "default_true")]
    pub metadata: bool,
    #[serde(default)]
    pub replica: bool,
    /// How many ledger entries to spot-check per validation pass.
    #[serde(default = "default_sample_size")]
    pub sample_size: usize,
}

impl Default for ValidationConfig {
    fn default() -> Self {
        Self {
            object_hash: true,
            metadata: true,
            replica: false,
            sample_size: default_sample_size(),
        }
    }
}

fn default_sample_size() -> usize {
    500
}
