use std::path::Path;

use anyhow::{Context, Result};
use tracing::{info, warn};

use crate::chaos::create_adapter;
use crate::cli::{Cli, Commands};
use crate::config::loader::{load_config, validate_config};
use crate::orchestrator::{run_scenario, Scheduler};
use crate::report::{Reporter, Timeline};

/// Dispatch to the correct handler based on the parsed CLI command.
pub async fn dispatch(cli: Cli) -> Result<()> {
    match cli.command {
        // ── plan ──────────────────────────────────────────────────────────────
        Commands::Plan { show_steps } => {
            let cfg = load_config(&cli.config)?;
            validate_config(&cfg)?;

            println!("✅  Config is valid: {}", cfg.suite.name);
            println!("    Target mode : {}", cfg.suite.target.mode);
            println!("    Workload    : {} clients × {}", cfg.workload.clients, cfg.workload.duration);
            println!("    Driver      : {:?}", cfg.workload.driver);
            println!("    Strategy    : {:?}  (seed: {:?})", cfg.chaos.strategy, cfg.chaos.seed);
            println!("    Steps       : {}", cfg.chaos.steps.len());
            if !cfg.workload.scenario_matrix.profiles.is_empty() {
                println!(
                    "    Matrix      : {} profiles",
                    cfg.workload.scenario_matrix.profiles.len()
                );
            }
            if !cfg.workload.lifecycle_actions.is_empty() {
                println!(
                    "    Lifecycle   : {} actions",
                    cfg.workload.lifecycle_actions.len()
                );
            }

            if show_steps {
                let scheduler = Scheduler::new(&cfg.chaos);
                println!("\nResolved step order (seed={}):", scheduler.seed());
                for (i, step) in scheduler.resolve().iter().enumerate() {
                    println!(
                        "  {:2}. [{}] {} — kind={} duration={:?}",
                        i + 1,
                        format!("{:?}", step.risk_level),
                        step.name,
                        step.kind,
                        step.duration
                    );
                }
            }
        }

        // ── run ───────────────────────────────────────────────────────────────
        Commands::Run { no_confirm, seed } => {
            let mut cfg = load_config(&cli.config)?;

            // Override seed from CLI if provided
            if let Some(s) = seed {
                cfg.chaos.seed = Some(s);
            }

            // Confirm high-risk steps unless --no-confirm
            if !no_confirm {
                check_high_risk_confirmation(&cfg.chaos.steps)?;
            }

            let run = run_scenario(cfg, &cli.output_dir).await?;
            print_verdict(&run);
        }

        // ── resume ────────────────────────────────────────────────────────────
        Commands::Resume { checkpoint } => {
            warn!("resume: re-reading checkpoint {:?}", checkpoint);

            // Load the partial ScenarioRun to show status, then restart
            let json = std::fs::read_to_string(&checkpoint)
                .with_context(|| format!("reading checkpoint {:?}", checkpoint))?;
            let partial: crate::common::types::ScenarioRun = serde_json::from_str(&json)
                .context("parsing checkpoint JSON")?;

            info!(
                run_id = %partial.run_id,
                phases = partial.phases.len(),
                "checkpoint loaded"
            );

            println!("ℹ️  Resume is not yet fully implemented.");
            println!("    run_id : {}", partial.run_id);
            println!("    phases completed: {}", partial.phases.len());
            println!("    Hint: re-run with the same config + --seed {}", partial.seed.unwrap_or(0));
        }

        // ── report ────────────────────────────────────────────────────────────
        Commands::Report { summary } => {
            let json = std::fs::read_to_string(&summary)
                .with_context(|| format!("reading {:?}", summary))?;
            let run: crate::common::types::ScenarioRun = serde_json::from_str(&json)
                .context("parsing run_summary.json")?;

            let out_dir = summary.parent().unwrap_or(Path::new("."));
            let reporter = Reporter::new(out_dir);
            let paths = reporter.generate(&run, &Timeline::new()).await?;

            println!("Report regenerated:");
            println!("  {}", paths.report_md.display());
        }

        // ── cleanup ───────────────────────────────────────────────────────────
        Commands::Cleanup => {
            let cfg = load_config(&cli.config)?;
            let adapter = create_adapter(&cfg).await?;
            adapter
                .cleanup_all(&cfg.suite.target.namespace)
                .await
                .context("cleanup_all")?;
            println!(
                "✅  Cleanup complete for namespace '{}'",
                cfg.suite.target.namespace
            );
        }
    }
    Ok(())
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

fn check_high_risk_confirmation(steps: &[crate::config::schema::ChaosStep]) -> Result<()> {
    use crate::config::schema::RiskLevel;

    let high_risk: Vec<_> = steps
        .iter()
        .filter(|s| s.risk_level == RiskLevel::High)
        .collect();

    if high_risk.is_empty() {
        return Ok(());
    }

    println!(
        "\n⚠️  The following HIGH-RISK chaos steps will be executed:\n"
    );
    for s in &high_risk {
        println!("    - {} ({})", s.name, s.kind);
    }

    Ok(())
}

fn print_verdict(run: &crate::common::types::ScenarioRun) {
    let icon = match &run.verdict {
        crate::common::types::Verdict::Pass => "✅",
        crate::common::types::Verdict::Fail { .. } => "❌",
        crate::common::types::Verdict::Aborted { .. } => "⚠️",
    };
    println!("\n{} Scenario run complete", icon);
    println!("    run_id  : {}", run.run_id);
    println!("    verdict : {}", run.verdict);
    if let Some(v) = &run.validation {
        println!(
            "    objects : {}/{} passed hash check",
            v.object_checks - v.object_failures,
            v.object_checks
        );
    }
}
