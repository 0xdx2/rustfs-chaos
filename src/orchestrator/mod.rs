use anyhow::Result;
use std::path::PathBuf;

use crate::common::types::ScenarioRun;
use crate::config::schema::SuiteConfig;

pub mod runner;
pub mod scheduler;
pub mod stop_conditions;

pub use runner::ScenarioRunner;
pub use scheduler::Scheduler;

// ─── Re-export the main entry point ──────────────────────────────────────────

/// Convenience wrapper: load config, create runner, execute.
///
/// Used by the CLI `run` subcommand.
pub async fn run_scenario(
    cfg: SuiteConfig,
    output_dir: impl Into<PathBuf>,
) -> Result<ScenarioRun> {
    let runner = ScenarioRunner::new(cfg, output_dir);
    runner.run().await
}
