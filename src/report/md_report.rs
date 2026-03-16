use anyhow::Result;
use std::fmt::Write;
use std::path::Path;

use crate::common::types::{ScenarioRun, Verdict};
use crate::report::timeline::Timeline;

/// Generate a human-readable Markdown report and write it to `out_dir/REPORT.md`.
pub async fn write_md_report(
    run: &ScenarioRun,
    timeline: &Timeline,
    out_dir: &Path,
) -> Result<()> {
    let md = render(run, timeline)?;
    let path = out_dir.join("REPORT.md");
    tokio::fs::write(&path, md).await?;
    tracing::info!(run_id = %run.run_id, path = %path.display(), "Markdown report written");
    Ok(())
}

fn render(run: &ScenarioRun, timeline: &Timeline) -> Result<String> {
    let mut out = String::new();

    // ── Header ────────────────────────────────────────────────────────────────
    writeln!(out, "# RustFS Chaos Run: `{}`", run.run_id)?;
    writeln!(out)?;
    writeln!(out, "| Field | Value |")?;
    writeln!(out, "|---|---|")?;
    writeln!(out, "| Scenario | `{}` |", run.scenario_name)?;
    writeln!(out, "| Target | `{}` |", run.target_mode)?;
    writeln!(out, "| Seed | `{}` |", run.seed.map(|s| s.to_string()).unwrap_or_else(|| "—".to_string()))?;
    writeln!(out, "| Started | `{}` |", run.started_at.format("%Y-%m-%d %H:%M:%S UTC"))?;
    if let Some(ended) = run.ended_at {
        let dur_secs = (ended - run.started_at).num_seconds();
        writeln!(out, "| Duration | `{} s` |", dur_secs)?;
    }
    writeln!(out)?;

    // ── Verdict ───────────────────────────────────────────────────────────────
    let verdict_icon = match &run.verdict {
        Verdict::Pass => "✅",
        Verdict::Fail { .. } => "❌",
        Verdict::Aborted { .. } => "⚠️",
    };
    writeln!(out, "## {} Verdict: {}", verdict_icon, run.verdict)?;
    writeln!(out)?;

    // ── Phase Timeline ────────────────────────────────────────────────────────
    writeln!(out, "## Phase Timeline")?;
    writeln!(out)?;
    writeln!(out, "| Phase | Start | Duration |")?;
    writeln!(out, "|---|---|---|")?;
    for p in &run.phases {
        let dur = p
            .duration_secs()
            .map(|d| format!("{:.1} s", d))
            .unwrap_or_else(|| "—".to_string());
        writeln!(
            out,
            "| `{}` | `{}` | {} |",
            p.phase,
            p.started_at.format("%H:%M:%S"),
            dur
        )?;
    }
    writeln!(out)?;

    // ── Attack Summary ────────────────────────────────────────────────────────
    if !run.attack_handles.is_empty() {
        writeln!(out, "## Chaos Injections")?;
        writeln!(out)?;
        writeln!(out, "| Kind | ID | Injected At |")?;
        writeln!(out, "|---|---|---|")?;
        for h in &run.attack_handles {
            writeln!(
                out,
                "| `{}` | `{}` | `{}` |",
                h.kind,
                h.id,
                h.injected_at.format("%H:%M:%S")
            )?;
        }
        writeln!(out)?;
    }

    // ── SLO Summary ───────────────────────────────────────────────────────────
    if !run.slo_samples.is_empty() {
        writeln!(out, "## SLO Samples ({} points)", run.slo_samples.len())?;
        writeln!(out)?;

        let max_5xx = run
            .slo_samples
            .iter()
            .map(|s| s.rate_5xx)
            .fold(f64::NAN, f64::max);
        let max_p99r = run
            .slo_samples
            .iter()
            .map(|s| s.p99_read_ms)
            .fold(f64::NAN, f64::max);
        let max_p99w = run
            .slo_samples
            .iter()
            .map(|s| s.p99_write_ms)
            .fold(f64::NAN, f64::max);

        writeln!(out, "| Metric | Peak |")?;
        writeln!(out, "|---|---|")?;
        writeln!(out, "| max 5xx rate | `{:.2}%` |", max_5xx * 100.0)?;
        writeln!(out, "| max P99 GET latency | `{:.1} ms` |", max_p99r)?;
        writeln!(out, "| max P99 PUT latency | `{:.1} ms` |", max_p99w)?;
        writeln!(out)?;
    }

    // ── Validation ────────────────────────────────────────────────────────────
    if let Some(v) = &run.validation {
        writeln!(out, "## Consistency Validation")?;
        writeln!(out)?;
        writeln!(out, "| Check | Result |")?;
        writeln!(out, "|---|---|")?;
        writeln!(
            out,
            "| Object hash ({}/{}) | {} |",
            v.object_checks - v.object_failures,
            v.object_checks,
            if v.object_failures == 0 { "✅ PASS" } else { "❌ FAIL" }
        )?;
        writeln!(
            out,
            "| Metadata listing | {} |",
            if v.metadata_ok { "✅ PASS" } else { "❌ FAIL" }
        )?;
        if let Some(rep) = v.replica_ok {
            writeln!(
                out,
                "| Replica distribution | {} |",
                if rep { "✅ PASS" } else { "❌ FAIL" }
            )?;
        }
        writeln!(out)?;
    }

    // ── Error Logs (Loki) ─────────────────────────────────────────────────────
    if !run.log_entries.is_empty() {
        // Cap the Markdown table to the most recent 50 entries to keep the
        // report readable.  The full list lives in run_summary.json.
        const MD_LOG_LIMIT: usize = 50;
        let total = run.log_entries.len();
        let display: &[_] = if total > MD_LOG_LIMIT {
            &run.log_entries[total - MD_LOG_LIMIT..]
        } else {
            &run.log_entries
        };

        writeln!(
            out,
            "## Error Logs — Loki ({} entries{})",
            total,
            if total > MD_LOG_LIMIT {
                format!(", showing last {}", MD_LOG_LIMIT)
            } else {
                String::new()
            }
        )?;
        writeln!(out)?;
        writeln!(out, "| Time (UTC) | Level | Source | Message |")?;
        writeln!(out, "|---|---|---|---|")?;

        for entry in display {
            // Derive a short "source" label from stream labels.
            let source = entry
                .labels
                .get("pod")
                .or_else(|| entry.labels.get("container"))
                .or_else(|| entry.labels.get("app"))
                .or_else(|| entry.labels.get("job"))
                .cloned()
                .unwrap_or_else(|| "—".to_string());

            // Truncate very long lines so the table stays readable.
            let msg = if entry.message.len() > 200 {
                format!("{}…", &entry.message[..200])
            } else {
                entry.message.clone()
            };
            // Escape pipe characters that would break the Markdown table.
            let msg = msg.replace('|', "\\|");

            // Convert millisecond timestamp to human-readable time.
            let ts = chrono::DateTime::from_timestamp_millis(entry.timestamp_ms)
                .map(|dt| dt.format("%H:%M:%S%.3f").to_string())
                .unwrap_or_else(|| entry.timestamp_ms.to_string());

            writeln!(
                out,
                "| `{}` | `{}` | `{}` | {} |",
                ts, entry.level, source, msg
            )?;
        }
        writeln!(out)?;

        if total > MD_LOG_LIMIT {
            writeln!(
                out,
                "> Full log list ({} entries) available in `run_summary.json` → `log_entries`.",
                total
            )?;
            writeln!(out)?;
        }
    }

    // ── Replay hints ──────────────────────────────────────────────────────────
    if let Some(replay) = &run.replay_hint {
        writeln!(out, "## Replay Hints")?;
        writeln!(out)?;
        writeln!(out, "| Item | Value |")?;
        writeln!(out, "|---|---|")?;
        writeln!(
            out,
            "| Workload driver | `{}` |",
            replay
                .workload_driver
                .as_deref()
                .unwrap_or("<unknown>")
        )?;
        writeln!(
            out,
            "| S3 endpoints | `{}` |",
            if replay.s3_endpoints.is_empty() {
                "<none>".to_string()
            } else {
                replay.s3_endpoints.join(", ")
            }
        )?;
        writeln!(
            out,
            "| Matrix profiles | `{}` |",
            if replay.matrix_profiles.is_empty() {
                "<none>".to_string()
            } else {
                replay.matrix_profiles.join(", ")
            }
        )?;
        writeln!(
            out,
            "| Lifecycle actions | `{}` |",
            if replay.lifecycle_actions.is_empty() {
                "<none>".to_string()
            } else {
                replay.lifecycle_actions.join(", ")
            }
        )?;
        writeln!(out)?;

        if !replay.notes.is_empty() {
            writeln!(out, "Replay notes:")?;
            for n in &replay.notes {
                writeln!(out, "- {}", n)?;
            }
            writeln!(out)?;
        }
    }

    // ── Key Timeline Events ───────────────────────────────────────────────────
    let events = timeline.events();
    if !events.is_empty() {
        writeln!(out, "## Key Events")?;
        writeln!(out)?;
        writeln!(out, "| Time | Event |")?;
        writeln!(out, "|---|---|")?;
        for ev in events {
            writeln!(
                out,
                "| `{}` | {} |",
                ev.timestamp().format("%H:%M:%S"),
                event_label(ev)
            )?;
        }
        writeln!(out)?;
    }

    Ok(out)
}

fn event_label(ev: &crate::report::timeline::TimelineEvent) -> String {
    use crate::report::timeline::TimelineEvent::*;
    match ev {
        PhaseStart { phase, .. } => format!("▶ Phase **{}** started", phase),
        PhaseEnd { phase, duration_secs, .. } => {
            format!("■ Phase **{}** ended ({:.1} s)", phase, duration_secs)
        }
        ChaosInjected { step, kind, cr_name, .. } => {
            format!("💥 `{}` ({}) injected → `{}`", step, kind, cr_name)
        }
        ChaosRecovered { step, cr_name, .. } => {
            format!("✓ `{}` recovered (`{}`)", step, cr_name)
        }
        StopConditionHit { reason, .. } => format!("🛑 Stop condition: {}", reason),
        WorkloadPhaseChange { phase, .. } => format!("⚙ Workload phase → **{}**", phase),
        SloViolation { metric, value, threshold, .. } => {
            format!("⚠ SLO violation: {} = {:.2} (threshold {:.2})", metric, value, threshold)
        }
        Custom { label, detail, .. } => {
            if let Some(d) = detail {
                format!("{}: {}", label, d)
            } else {
                label.clone()
            }
        }
    }
}
