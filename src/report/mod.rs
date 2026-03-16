use anyhow::Result;
use std::path::PathBuf;

use crate::common::types::ScenarioRun;

pub mod timeline;
pub mod json_report;
pub mod md_report;

pub use timeline::{Timeline, TimelineEvent};

// ─── Reporter ─────────────────────────────────────────────────────────────────

/// Paths of generated report artifacts.
#[allow(dead_code)]
pub struct ReportPaths {
    pub dir: PathBuf,
    pub summary_json: PathBuf,
    pub timeline_json: PathBuf,
    pub report_md: PathBuf,
}

/// Generates the complete report bundle for a finished scenario run.
pub struct Reporter {
    output_root: PathBuf,
}

impl Reporter {
    pub fn new(output_root: impl Into<PathBuf>) -> Self {
        Self {
            output_root: output_root.into(),
        }
    }

    /// Write JSON + Markdown report files into a timestamped subdirectory.
    pub async fn generate(
        &self,
        run: &ScenarioRun,
        timeline: &Timeline,
    ) -> Result<ReportPaths> {
        let dir = self
            .output_root
            .join(format!("{}_{}", run.scenario_name.replace('/', "_"), &run.run_id[..8]));

        json_report::write_json_report(run, timeline, &dir).await?;
        md_report::write_md_report(run, timeline, &dir).await?;

        tracing::info!(
            run_id = %run.run_id,
            dir = %dir.display(),
            verdict = %run.verdict,
            "report bundle written"
        );

        Ok(ReportPaths {
            summary_json: dir.join("run_summary.json"),
            timeline_json: dir.join("timeline.json"),
            report_md: dir.join("REPORT.md"),
            dir,
        })
    }
}
