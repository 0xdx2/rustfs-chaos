use anyhow::Result;
use std::path::Path;

use crate::common::types::ScenarioRun;
use crate::report::timeline::Timeline;

/// Write a structured JSON report bundle for a completed scenario run.
///
/// Output files written into `out_dir/`:
/// - `run_summary.json` — the full [`ScenarioRun`] (phases, verdict, SLO samples).
/// - `timeline.json`    — ordered list of [`TimelineEvent`]s.
pub async fn write_json_report(
    run: &ScenarioRun,
    timeline: &Timeline,
    out_dir: &Path,
) -> Result<()> {
    tokio::fs::create_dir_all(out_dir).await?;

    // ── run_summary.json ──────────────────────────────────────────────────────
    let summary_path = out_dir.join("run_summary.json");
    let summary_json = serde_json::to_string_pretty(run)?;
    tokio::fs::write(&summary_path, summary_json).await?;

    // ── timeline.json ─────────────────────────────────────────────────────────
    let timeline_path = out_dir.join("timeline.json");
    let timeline_json = timeline.to_json()?;
    tokio::fs::write(&timeline_path, timeline_json).await?;

    tracing::info!(
        run_id = %run.run_id,
        dir = %out_dir.display(),
        "JSON report written"
    );

    Ok(())
}
