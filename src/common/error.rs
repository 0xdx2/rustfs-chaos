use thiserror::Error;

#[derive(Debug, Error)]
#[allow(dead_code)]
pub enum ChaosError {
    #[error("configuration error: {0}")]
    Config(String),

    #[error("kubernetes API error: {0}")]
    Kubernetes(#[from] kube::Error),

    #[error("HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("YAML parse error: {0}")]
    Yaml(#[from] serde_yaml::Error),

    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    /// Raised when a stop condition threshold is crossed. The orchestrator
    /// catches this variant specifically to trigger emergency cleanup.
    #[error("stop condition triggered — {reason}")]
    StopCondition { reason: String },

    /// Raised if sha256 verification fails on any object.  Zero tolerance.
    #[error("data corruption detected: {detail}")]
    DataCorruption { detail: String },

    #[error("chaos injection failed: {0}")]
    ChaosInject(String),

    #[error("operation timed out: {0}")]
    Timeout(String),

    #[error("S3 operation failed: {0}")]
    S3(String),

    #[error("{0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, ChaosError>;

// Allow use of ? on anyhow::Error inside functions returning our Result.
impl From<anyhow::Error> for ChaosError {
    fn from(e: anyhow::Error) -> Self {
        ChaosError::Other(e.to_string())
    }
}
