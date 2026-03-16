use anyhow::Result;
use chrono::Utc;

use crate::common::types::{LedgerStore, ValidationSummary};
use crate::config::schema::{SuiteConfig, ValidationConfig};

pub mod object_consistency;
pub mod metadata_consistency;
pub mod replica_consistency;

pub use object_consistency::ObjectConsistencyChecker;
pub use metadata_consistency::MetadataChecker;
pub use replica_consistency::ReplicaChecker;

// ─── Validator ────────────────────────────────────────────────────────────────

/// Runs all enabled consistency checks and returns a consolidated summary.
pub struct Validator {
    object_checker: Option<ObjectConsistencyChecker>,
    metadata_checker: Option<MetadataChecker>,
    replica_checker: Option<ReplicaChecker>,
    sample_size: usize,
}

impl Validator {
    pub async fn new(cfg: &SuiteConfig) -> Result<Self> {
        let vcfg: &ValidationConfig = &cfg.validation;

        let object_checker = if vcfg.object_hash {
            Some(ObjectConsistencyChecker::new(&cfg.workload.s3))
        } else {
            None
        };

        let metadata_checker = if vcfg.metadata {
            Some(MetadataChecker::new(&cfg.workload.s3))
        } else {
            None
        };

        let replica_checker = if vcfg.replica {
            Some(ReplicaChecker::new(
                cfg.suite.target.kubeconfig.as_deref(),
                &cfg.suite.target.namespace,
            ).await?)
        } else {
            None
        };

        Ok(Self {
            object_checker,
            metadata_checker,
            replica_checker,
            sample_size: vcfg.sample_size,
        })
    }

    /// Run all enabled checks and aggregate results.
    pub async fn run_all(&self, ledger: &LedgerStore) -> Result<ValidationSummary> {
        let mut object_checks = 0u64;
        let mut object_failures = 0u64;
        let mut metadata_ok = true;
        let mut replica_ok: Option<bool> = None;

        // ── object hash checks ────────────────────────────────────────────────
        if let Some(checker) = &self.object_checker {
            let snapshot = ledger.snapshot().await;
            // Sample at most `sample_size` random entries
            let sampled = sample_entries(&snapshot, self.sample_size);
            for entry in &sampled {
                object_checks += 1;
                match checker.verify(entry).await {
                    Ok(true) => {}
                    Ok(false) => {
                        tracing::error!(key = %entry.key, expected = %entry.sha256, "object hash mismatch");
                        object_failures += 1;
                    }
                    Err(e) => {
                        tracing::warn!(key = %entry.key, %e, "object check error — counting as failure");
                        object_failures += 1;
                    }
                }
            }
        }

        // ── metadata / list consistency ───────────────────────────────────────
        if let Some(checker) = &self.metadata_checker {
            let snapshot = ledger.snapshot().await;
            match checker.check(&snapshot).await {
                Ok(ok) => metadata_ok = ok,
                Err(e) => {
                    tracing::error!(%e, "metadata check failed");
                    metadata_ok = false;
                }
            }
        }

        // ── replica distribution ──────────────────────────────────────────────
        if let Some(checker) = &self.replica_checker {
            match checker.check().await {
                Ok(ok) => replica_ok = Some(ok),
                Err(e) => {
                    tracing::warn!(%e, "replica check failed — treating as unknown");
                    replica_ok = None;
                }
            }
        }

        Ok(ValidationSummary {
            object_checks,
            object_failures,
            metadata_ok,
            replica_ok,
            finished_at: Utc::now(),
        })
    }
}

// ─── helpers ─────────────────────────────────────────────────────────────────

fn sample_entries(
    entries: &[crate::common::types::LedgerEntry],
    n: usize,
) -> Vec<crate::common::types::LedgerEntry> {
    if entries.len() <= n {
        return entries.to_vec();
    }
    use rand::seq::SliceRandom;
    let mut rng = rand::thread_rng();
    let mut shuffled: Vec<_> = entries.to_vec();
    shuffled.shuffle(&mut rng);
    shuffled.truncate(n);
    shuffled
}
