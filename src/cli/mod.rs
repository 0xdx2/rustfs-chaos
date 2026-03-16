use std::path::PathBuf;

use clap::{Parser, Subcommand};

pub mod commands;

pub use commands::dispatch;

// ─── Top-level CLI ────────────────────────────────────────────────────────────

#[derive(Debug, Parser)]
#[command(
    name = "test",
    about = "RustFS chaos engineering test suite — automated fault injection & consistency validation",
    version,
    propagate_version = true
)]
pub struct Cli {
    /// Path to the YAML scenario configuration file.
    #[arg(short = 'c', long, global = true, default_value = "scenario.yaml")]
    pub config: PathBuf,

    /// Directory where reports and checkpoints are written.
    #[arg(short = 'o', long, global = true, default_value = "chaos-reports")]
    pub output_dir: PathBuf,

    /// Enable verbose JSON logging (uses tracing-subscriber JSON format).
    #[arg(long, global = true, default_value = "false")]
    pub json_logs: bool,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Validate the scenario YAML configuration and print a summary.
    Plan {
        /// Print the resolved chaos step order to stdout.
        #[arg(long, default_value = "false")]
        show_steps: bool,
    },

    /// Execute a full chaos scenario run.
    Run {
        /// Skip the interactive high-risk step confirmation prompt.
        #[arg(long, default_value = "false")]
        no_confirm: bool,

        /// Override the random seed (useful for replay).
        #[arg(long)]
        seed: Option<u64>,
    },

    /// Resume a previously interrupted run from its latest checkpoint file.
    Resume {
        /// Path to the checkpoint JSON file (e.g. `chaos-reports/checkpoint_abc12345.json`).
        checkpoint: PathBuf,
    },

    /// Re-generate the report from an existing run_summary.json without re-running anything.
    Report {
        /// Path to a `run_summary.json` produced by a previous run.
        summary: PathBuf,
    },

    /// Delete all Chaos Mesh CRs in the target namespace (emergency cleanup).
    Cleanup,
}
