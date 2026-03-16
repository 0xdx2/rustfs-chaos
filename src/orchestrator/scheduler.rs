use rand::{Rng, SeedableRng};
use rand::rngs::StdRng;

use crate::config::schema::{ChaosConfig, ChaosStep, ChaosStrategy};

// ─── Scheduler ────────────────────────────────────────────────────────────────

/// Resolves the ordered list of [`ChaosStep`]s to execute for a run.
///
/// - **Deterministic**: returns `cfg.steps` in declaration order.
/// - **Random**: shuffles steps using the configured (or generated) seed.
/// - **Storm**: groups all steps for parallel launch via a Chaos Mesh Workflow.
pub struct Scheduler {
    steps: Vec<ChaosStep>,
    strategy: ChaosStrategy,
    seed: u64,
}

impl Scheduler {
    pub fn new(cfg: &ChaosConfig) -> Self {
        let seed = cfg.seed.unwrap_or_else(|| {
            rand::thread_rng().gen::<u64>()
        });

        tracing::info!(strategy = ?cfg.strategy, seed, "chaos scheduler initialised");

        Self {
            steps: cfg.steps.clone(),
            strategy: cfg.strategy.clone(),
            seed,
        }
    }

    /// Returns the actual seed used (useful when seed was auto-generated).
    pub fn seed(&self) -> u64 {
        self.seed
    }

    pub fn resolve(&self) -> Vec<ChaosStep> {
        match &self.strategy {
            ChaosStrategy::Deterministic => self.steps.clone(),
            ChaosStrategy::Random => {
                let mut rng = StdRng::seed_from_u64(self.seed);
                let mut shuffled = self.steps.clone();
                // Fisher-Yates via rand
                for i in (1..shuffled.len()).rev() {
                    let j = rng.gen_range(0..=i);
                    shuffled.swap(i, j);
                }
                shuffled
            }
            ChaosStrategy::Storm => {
                self.steps.clone()
            }
        }
    }

    #[allow(dead_code)]
    pub fn is_storm(&self) -> bool {
        matches!(self.strategy, ChaosStrategy::Storm)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::schema::{ChaosConfig, ChaosStep, RiskLevel};
    use serde_json::json;

    fn make_step(name: &str) -> ChaosStep {
        ChaosStep {
            name: name.to_string(),
            kind: "PodChaos".to_string(),
            duration: Some("30s".to_string()),
            spec: json!({}),
            risk_level: RiskLevel::Low,
        }
    }

    fn cfg_det(steps: Vec<ChaosStep>) -> ChaosConfig {
        ChaosConfig {
            strategy: ChaosStrategy::Deterministic,
            seed: Some(42),
            steps,
        }
    }

    #[test]
    fn deterministic_preserves_order() {
        let steps: Vec<_> = ["a", "b", "c"].iter().map(|n| make_step(n)).collect();
        let cfg = cfg_det(steps.clone());
        let scheduler = Scheduler::new(&cfg);
        let resolved = scheduler.resolve();
        let names: Vec<_> = resolved.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, vec!["a", "b", "c"]);
    }

    #[test]
    fn random_produces_same_result_with_same_seed() {
        let steps: Vec<_> = (0..10).map(|i| make_step(&format!("step-{}", i))).collect();
        let cfg = ChaosConfig {
            strategy: ChaosStrategy::Random,
            seed: Some(777),
            steps,
        };

        let r1: Vec<_> = Scheduler::new(&cfg).resolve().into_iter().map(|s| s.name).collect();
        let r2: Vec<_> = Scheduler::new(&cfg).resolve().into_iter().map(|s| s.name).collect();
        assert_eq!(r1, r2);
    }
}
