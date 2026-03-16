use std::path::Path;

use crate::common::error::{ChaosError, Result};
use crate::common::types::TargetMode;
use crate::config::schema::{
    ChaosStrategy, LifecycleAction, MatrixProfile, RiskLevel, SuiteConfig,
};

/// Load and validate a `SuiteConfig` from a YAML file.
pub fn load_config(path: &Path) -> Result<SuiteConfig> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| ChaosError::Config(format!("cannot read {:?}: {}", path, e)))?;

    let cfg: SuiteConfig = serde_yaml::from_str(&raw)?;
    validate_config(&cfg)?;
    Ok(cfg)
}

/// Validate semantic constraints that can't be expressed by the type system.
pub fn validate_config(cfg: &SuiteConfig) -> Result<()> {
    // ── target ────────────────────────────────────────────────────────────────
    let mode = cfg.suite.target.mode;
    if matches!(mode, TargetMode::Physical | TargetMode::Hybrid)
        && cfg.suite.target.manual_chaos.unwrap_or(false) == false
        && cfg.suite.target.chaosd_nodes.is_empty()
    {
        return Err(ChaosError::Config(
            "target.mode is physical/hybrid but no chaosd_nodes configured".to_string(),
        ));
    }

    // ── workload ──────────────────────────────────────────────────────────────
    crate::common::time::parse_duration(&cfg.workload.duration)
        .map_err(|e| ChaosError::Config(format!("workload.duration invalid: {}", e)))?;

    if cfg.workload.clients == 0 {
        return Err(ChaosError::Config("workload.clients must be > 0".to_string()));
    }

    if cfg.workload.s3.endpoint.trim().is_empty() {
        return Err(ChaosError::Config(
            "workload.s3.endpoint must not be empty".to_string(),
        ));
    }

    {
        let default_warp = Default::default();
        let warp = cfg.workload.warp.as_ref().unwrap_or(&default_warp);
        if warp.binary.trim().is_empty() {
            return Err(ChaosError::Config(
                "workload.warp.binary must not be empty".to_string(),
            ));
        }
        if warp.burst_secs == 0 {
            return Err(ChaosError::Config(
                "workload.warp.burst_secs must be > 0".to_string(),
            ));
        }
    }

    for profile in &cfg.workload.scenario_matrix.profiles {
        if matches!(profile, MatrixProfile::Threads128AllChaos) && cfg.workload.clients < 128 {
            tracing::warn!(
                clients = cfg.workload.clients,
                "matrix profile threads_128_all_chaos is enabled but workload.clients < 128"
            );
        }
    }

    for action in &cfg.workload.lifecycle_actions {
        if let Some(window) = &action.collect_for {
            crate::common::time::parse_duration(window).map_err(|e| {
                ChaosError::Config(format!(
                    "lifecycle action '{}' collect_for invalid: {}",
                    action.name, e
                ))
            })?;
        }

        match action.action {
            LifecycleAction::ScaleOut | LifecycleAction::ScaleIn => {
                if action.statefulset.is_none() && matches!(mode, TargetMode::K8s | TargetMode::K3s | TargetMode::Hybrid) {
                    return Err(ChaosError::Config(format!(
                        "lifecycle action '{}' requires statefulset in k8s/k3s/hybrid mode",
                        action.name
                    )));
                }
                if action.replicas.is_none() {
                    return Err(ChaosError::Config(format!(
                        "lifecycle action '{}' requires replicas",
                        action.name
                    )));
                }
            }
            LifecycleAction::Retire => {
                if matches!(mode, TargetMode::Physical | TargetMode::Hybrid) && action.node.is_none() {
                    tracing::warn!(
                        action = %action.name,
                        "retire action in physical/hybrid mode has no node hint"
                    );
                }
            }
        }
    }

    // ── chaos ─────────────────────────────────────────────────────────────────
    if cfg.chaos.strategy == ChaosStrategy::Deterministic && cfg.chaos.steps.is_empty() {
        return Err(ChaosError::Config(
            "chaos.strategy is deterministic but chaos.steps is empty".to_string(),
        ));
    }

    if matches!(cfg.chaos.strategy, ChaosStrategy::Random | ChaosStrategy::Storm)
        && cfg.chaos.seed.is_none()
    {
        // Warn but don't fail — we'll auto-generate a seed at runtime.
        tracing::warn!("chaos.seed not set; a random seed will be generated and logged");
    }

    // Chaos Mesh Schedule name length validation (§4.1 of design doc):
    // name ≤ 57 chars for Schedule; ≤ 51 if it spawns a Workflow.
    for step in &cfg.chaos.steps {
        if step.name.len() > 57 {
            return Err(ChaosError::Config(format!(
                "chaos step '{}' name exceeds 57 characters (Chaos Mesh Schedule limit)",
                step.name
            )));
        }
        // Require interactive confirmation for high-risk steps at runtime, not
        // here.  Just make sure the field is present.
        let _ = step.risk_level;

        if step.risk_level == RiskLevel::High {
            tracing::warn!(
                step = %step.name,
                "high-risk chaos step detected; operator confirmation will be required at runtime"
            );
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    fn minimal_yaml() -> &'static str {
        r#"
suite:
  name: test-suite
  target:
    mode: k8s
    namespace: rustfs
  observability: {}
  stop_conditions:
    max_5xx_rate: 0.2
    unrecovered_minutes: 30
workload:
  clients: 100
  duration: 10m
  s3:
    endpoint: http://localhost:9000
    access_key: minioadmin
    secret_key: minioadmin
    bucket: test-bucket
chaos:
  strategy: deterministic
  steps:
    - name: osd-podkill
      kind: PodChaos
      duration: 60s
      spec:
        action: pod-kill
        mode: one
        selector:
          namespaces: [rustfs]
          labelSelectors:
            app.kubernetes.io/component: osd
validation:
  object_hash: true
  metadata: true
"#
    }

    #[test]
    fn parses_minimal_config() {
        let mut f = NamedTempFile::new().unwrap();
        f.write_all(minimal_yaml().as_bytes()).unwrap();
        let cfg = load_config(f.path()).unwrap();
        assert_eq!(cfg.suite.name, "test-suite");
        assert_eq!(cfg.workload.clients, 100);
    }
}
