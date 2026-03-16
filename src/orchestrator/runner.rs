use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::Utc;
use k8s_openapi::api::apps::v1::StatefulSet;
use kube::api::{Patch, PatchParams};
use kube::Api;
use serde_json::json;
use tokio::time::sleep;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::chaos::{create_adapter, AttackStatus, ChaosAdapter};
use crate::common::time::parse_duration;
use crate::common::types::{AttackHandle, Phase, PhaseRecord, ReplayHint, ScenarioRun, SloSample, TargetMode, Verdict, WorkloadPhase};
use crate::config::schema::{LifecycleAction, LifecycleTrigger, SuiteConfig};
use crate::observe::ObserverSet;
use crate::orchestrator::{
    scheduler::Scheduler,
    stop_conditions::StopConditionChecker,
};
use crate::report::{Reporter, Timeline, TimelineEvent};
use crate::validate::Validator;
use crate::workload::{s3_profile::{get_global_s3_client, init_global_s3_client}, S3WorkloadEngine, WorkloadEngine};

/// Sampling interval for SLO metrics.
const SAMPLE_INTERVAL_SECS: u64 = 10;
/// How long to wait between polling Chaos Mesh CR status.
const STATUS_POLL_SECS: u64 = 5;

// ─── ScenarioRunner ───────────────────────────────────────────────────────────

pub struct ScenarioRunner {
    cfg: SuiteConfig,
    output_dir: PathBuf,
}

impl ScenarioRunner {
    pub fn new(cfg: SuiteConfig, output_dir: impl Into<PathBuf>) -> Self {
        Self {
            cfg,
            output_dir: output_dir.into(),
        }
    }

    /// Execute the full scenario: Init → Baseline → Warmup → [Inject → Observe
    /// → Recover] × N → Validate → Report → Done.
    pub async fn run(&self) -> Result<ScenarioRun> {
        let run_id = Uuid::new_v4().to_string();
        let scheduler = Scheduler::new(&self.cfg.chaos);
        let seed = scheduler.seed();

        let mut run = ScenarioRun::new(
            run_id.clone(),
            self.cfg.suite.name.clone(),
            self.cfg.suite.target.mode,
            Some(seed),
        );

        let mut endpoints = self.cfg.workload.s3.endpoints.clone();
        if endpoints.is_empty() {
            endpoints.push(self.cfg.workload.s3.endpoint.clone());
        }

        run.replay_hint = Some(ReplayHint {
            workload_driver: Some(format!("{:?}", self.cfg.workload.driver)),
            s3_endpoints: endpoints,
            matrix_profiles: self
                .cfg
                .workload
                .scenario_matrix
                .profiles
                .iter()
                .map(|p| format!("{:?}", p))
                .collect(),
            lifecycle_actions: self
                .cfg
                .workload
                .lifecycle_actions
                .iter()
                .map(|a| format!("{}:{:?}:{:?}", a.name, a.action, a.trigger))
                .collect(),
            notes: vec![
                "Use same scenario config + seed to replay deterministic/random order".to_string(),
                "For minio_warp, ensure warp binary and args are identical".to_string(),
            ],
        });

        info!(run_id, scenario = %self.cfg.suite.name, seed, "scenario run starting");

        // Write an initial checkpoint so the operator knows the run started.
        let checkpoint_path = self.output_dir.join(format!("checkpoint_{}.json", &run_id[..8]));
        self.write_checkpoint(&run, &checkpoint_path).await.ok();

        let mut timeline = Timeline::new();

        let result: Result<()> = self
            .execute_phases(&mut run, &mut timeline, &scheduler, &checkpoint_path)
            .await;

        if let Err(e) = result {
            warn!(run_id, %e, "scenario terminated with error");
            run.verdict = match e.downcast_ref::<crate::common::error::ChaosError>() {
                Some(crate::common::error::ChaosError::DataCorruption { detail }) => {
                    Verdict::Aborted {
                        reason: format!("data corruption: {}", detail),
                    }
                }
                Some(crate::common::error::ChaosError::StopCondition { reason }) => {
                    Verdict::Aborted { reason: reason.clone() }
                }
                _ => Verdict::Aborted {
                    reason: e.to_string(),
                },
            };
        }

        run.ended_at = Some(Utc::now());

        // ── Final report ───────────────────────────────────────────────────────
        let reporter = Reporter::new(&self.output_dir);
        match reporter.generate(&run, &timeline).await {
            Ok(paths) => info!(run_id, report = %paths.report_md.display(), "report written"),
            Err(e) => error!(run_id, %e, "failed to write report"),
        }

        // Clean up checkpoint
        tokio::fs::remove_file(&checkpoint_path).await.ok();

        info!(run_id, verdict = %run.verdict, "scenario run complete");
        Ok(run)
    }

    async fn execute_phases(
        &self,
        run: &mut ScenarioRun,
        timeline: &mut Timeline,
        scheduler: &Scheduler,
        checkpoint_path: &Path,
    ) -> Result<()> {
        let cfg = &self.cfg;

        // ── Init ───────────────────────────────────────────────────────────────
        self.enter_phase(run, timeline, Phase::Init);
        init_global_s3_client(&cfg.workload.s3);
        let chaos_adapter = create_adapter(cfg)
            .await
            .context("creating chaos adapter")?;
        let observer = ObserverSet::new(cfg).await.context("creating observer set")?;
        let validator = Validator::new(cfg).await.context("creating validator")?;
        let workload_engine = S3WorkloadEngine::new(cfg.workload.clone());
        let mut stop_checker = StopConditionChecker::new(cfg.suite.stop_conditions.clone());
        let total_duration = parse_duration(&cfg.workload.duration)
            .context("parsing workload.duration")?;
        let phase_duration = estimate_phase_duration(total_duration);
        self.finish_phase(run, timeline, Phase::Init);
        self.write_checkpoint(run, checkpoint_path).await.ok();

        // ── Baseline ───────────────────────────────────────────────────────────
        self.enter_phase(run, timeline, Phase::Baseline);
        let workload_handle = workload_engine.start().await.context("starting workload")?;
        workload_engine
            .set_phase(&workload_handle, WorkloadPhase::Baseline)
            .await?;
        timeline.record(TimelineEvent::WorkloadPhaseChange {
            phase: "Baseline".to_string(),
            ts: Utc::now(),
        });
        self.observe_and_check(
            run,
            timeline,
            &observer,
            &mut stop_checker,
            phase_duration.baseline,
            false,
        )
        .await?;
        self.finish_phase(run, timeline, Phase::Baseline);

        // ── Warmup ────────────────────────────────────────────────────────────
        self.enter_phase(run, timeline, Phase::Warmup);
        workload_engine
            .set_phase(&workload_handle, WorkloadPhase::Warmup)
            .await?;
        timeline.record(TimelineEvent::WorkloadPhaseChange {
            phase: "Warmup".to_string(),
            ts: Utc::now(),
        });
        self.observe_and_check(
            run,
            timeline,
            &observer,
            &mut stop_checker,
            phase_duration.warmup,
            false,
        )
        .await?;
        self.finish_phase(run, timeline, Phase::Warmup);

        self
            .run_lifecycle_actions(
                run,
                timeline,
                &observer,
                &mut stop_checker,
                LifecycleTrigger::BeforeChaos,
            )
            .await?;

            // ── Inject / Observe / Recover loop
        let steps = scheduler.resolve();
        for step in &steps {
            let namespace = &cfg.suite.target.namespace;

            // Parse optional duration
            let dur_secs = step
                .duration
                .as_deref()
                .and_then(|d| parse_duration(d).ok())
                .map(|d| d.as_secs());

            // Inject
            self.enter_phase(run, timeline, Phase::Inject);
            workload_engine
                .set_phase(&workload_handle, WorkloadPhase::Inject)
                .await?;

            self
                .run_lifecycle_actions(
                    run,
                    timeline,
                    &observer,
                    &mut stop_checker,
                    LifecycleTrigger::DuringChaos,
                )
                .await?;

            let handle: AttackHandle = chaos_adapter
                .inject(&step.name, &step.kind, namespace, &step.spec, dur_secs)
                .await
                .with_context(|| format!("injecting chaos step '{}'", step.name))?;

            run.attack_handles.push(handle.clone());
            timeline.record(TimelineEvent::ChaosInjected {
                step: step.name.clone(),
                kind: step.kind.clone(),
                cr_name: handle.id.clone(),
                ts: Utc::now(),
            });
            self.finish_phase(run, timeline, Phase::Inject);
            self.write_checkpoint(run, checkpoint_path).await.ok();

            // Wait for injection to propagate
            wait_for_status(&*chaos_adapter, &handle, AttackStatus::Running, 60).await;

            // Observe
            self.enter_phase(run, timeline, Phase::Observe);
            let observe_dur = dur_secs
                .map(Duration::from_secs)
                .unwrap_or(phase_duration.observe);
            self.observe_and_check(
                run,
                timeline,
                &observer,
                &mut stop_checker,
                observe_dur,
                true, // recovering = true while attack is active
            )
            .await?;
            self.finish_phase(run, timeline, Phase::Observe);

            // Recover
            self.enter_phase(run, timeline, Phase::Recover);
            workload_engine
                .set_phase(&workload_handle, WorkloadPhase::Recover)
                .await?;

            chaos_adapter
                .recover(&handle)
                .await
                .with_context(|| format!("recovering chaos step '{}'", step.name))?;

            timeline.record(TimelineEvent::ChaosRecovered {
                step: step.name.clone(),
                cr_name: handle.id.clone(),
                ts: Utc::now(),
            });

            // Continue observing post-recovery
            self.observe_and_check(
                run,
                timeline,
                &observer,
                &mut stop_checker,
                phase_duration.post_recover,
                false,
            )
            .await?;
            self.finish_phase(run, timeline, Phase::Recover);
            self.write_checkpoint(run, checkpoint_path).await.ok();
        }

        self
            .run_lifecycle_actions(
                run,
                timeline,
                &observer,
                &mut stop_checker,
                LifecycleTrigger::AfterChaos,
            )
            .await?;

        // ── Stop workload ──────────────────────────────────────────────────────
        let ledger = workload_handle.ledger.clone();
        let stats = workload_engine.stop(workload_handle).await?;

        info!(
            total_puts = stats.total_puts,
            failed_puts = stats.failed_puts,
            "workload stopped"
        );

        // ── Validate ───────────────────────────────────────────────────────────
        self.enter_phase(run, timeline, Phase::Validate);
        let validation = validator.run_all(&ledger).await?;

        if validation.object_failures > 0 || !validation.metadata_ok {
            let detail = format!(
                "{} hash failures, metadata_ok={}",
                validation.object_failures, validation.metadata_ok
            );
            stop_checker.flag_corruption();
            // Record but don't panic — let verdict handling decide
            timeline.record(TimelineEvent::Custom {
                label: "DataCorruption".to_string(),
                detail: Some(detail.clone()),
                ts: Utc::now(),
            });
        }

        run.validation = Some(validation.clone());
        self.finish_phase(run, timeline, Phase::Validate);

        let log_entries = observer.collect_error_logs(run.started_at.timestamp_millis()).await;
        if !log_entries.is_empty() {
            info!(
                run_id = %run.run_id,
                count = log_entries.len(),
                "Loki error logs collected"
            );
        }
        run.log_entries = log_entries;

        // ── Set verdict ────────────────────────────────────────────────────────
        run.verdict = if validation.passed() {
            Verdict::Pass
        } else {
            Verdict::Fail {
                reason: format!(
                    "{} object hash failures, metadata_ok={}",
                    validation.object_failures, validation.metadata_ok
                ),
            }
        };

        // ── Report phase recorded in run() ─────────────────────────────────────
        self.enter_phase(run, timeline, Phase::Report);
        self.finish_phase(run, timeline, Phase::Report);

        Ok(())
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    fn enter_phase(&self, run: &mut ScenarioRun, timeline: &mut Timeline, phase: Phase) {
        let record = PhaseRecord::start(phase);
        timeline.record(TimelineEvent::PhaseStart {
            phase: format!("{:?}", phase),
            ts: record.started_at,
        });
        run.phases.push(record);
        info!(%phase, "phase started");
    }

    fn finish_phase(&self, run: &mut ScenarioRun, timeline: &mut Timeline, phase: Phase) {
        if let Some(rec) = run.phases.iter_mut().rev().find(|r| r.phase == phase) {
            rec.finish();
            let dur = rec.duration_secs().unwrap_or(0.0);
            timeline.record(TimelineEvent::PhaseEnd {
                phase: format!("{:?}", phase),
                ts: Utc::now(),
                duration_secs: dur,
            });
            info!(%phase, duration_secs = dur, "phase finished");
        }
    }

    async fn observe_and_check(
        &self,
        run: &mut ScenarioRun,
        timeline: &mut Timeline,
        observer: &ObserverSet,
        stop_checker: &mut StopConditionChecker,
        duration: Duration,
        recovering: bool,
    ) -> Result<()> {
        let end = tokio::time::Instant::now() + duration;
        let mode = self.cfg.suite.target.mode;

        let s3_probe = if mode == TargetMode::Physical {
            get_global_s3_client()
        } else {
            None
        };
        let probe_bucket = self.cfg.workload.s3.bucket.clone();

        loop {
            if observer.prometheus.is_some() {
                let sample = observer.sample_slo().await?;
                run.slo_samples.push(sample.clone());

                if let Some(stop_reason) = stop_checker.check(&sample, recovering) {
                    warn!(%stop_reason, "stop condition triggered");
                    timeline.record(TimelineEvent::StopConditionHit {
                        reason: stop_reason.clone(),
                        ts: Utc::now(),
                    });
                    return Err(crate::common::error::ChaosError::StopCondition {
                        reason: stop_reason,
                    }
                    .into());
                }
            }

            if let Some(ref client) = s3_probe {
                match client.head_bucket().bucket(&probe_bucket).send().await {
                    Ok(_) => {
                        tracing::debug!(bucket = %probe_bucket, "S3 probe: accessible");
                    }
                    Err(e) => {
                        let msg = format!("{}", e);
                        warn!(bucket = %probe_bucket, %msg, "S3 probe: unreachable");
                        timeline.record(TimelineEvent::Custom {
                            label: "S3ProbeFailure".to_string(),
                            detail: Some(msg),
                            ts: Utc::now(),
                        });
                        let synthetic = SloSample {
                            timestamp_ms: Utc::now().timestamp_millis(),
                            rate_5xx: 1.0,
                            p99_read_ms: 0.0,
                            p99_write_ms: 0.0,
                            throughput_rps: 0.0,
                        };
                        run.slo_samples.push(synthetic.clone());
                        if let Some(stop_reason) = stop_checker.check(&synthetic, recovering) {
                            warn!(%stop_reason, "stop condition triggered (physical S3 probe)");
                            timeline.record(TimelineEvent::StopConditionHit {
                                reason: stop_reason.clone(),
                                ts: Utc::now(),
                            });
                            return Err(crate::common::error::ChaosError::StopCondition {
                                reason: stop_reason,
                            }
                            .into());
                        }
                    }
                }
            }

            if tokio::time::Instant::now() >= end {
                break;
            }

            sleep(Duration::from_secs(SAMPLE_INTERVAL_SECS)).await;
        }
        Ok(())
    }

    async fn write_checkpoint(&self, run: &ScenarioRun, path: &Path) -> Result<()> {
        let json = serde_json::to_string_pretty(run)?;
        tokio::fs::create_dir_all(path.parent().unwrap_or(Path::new(".")))
            .await
            .ok();
        tokio::fs::write(path, json).await.ok();
        Ok(())
    }

    async fn run_lifecycle_actions(
        &self,
        run: &mut ScenarioRun,
        timeline: &mut Timeline,
        observer: &ObserverSet,
        stop_checker: &mut StopConditionChecker,
        trigger: LifecycleTrigger,
    ) -> Result<()> {
        for action in self
            .cfg
            .workload
            .lifecycle_actions
            .iter()
            .filter(|a| a.trigger == trigger)
        {
            timeline.record(TimelineEvent::Custom {
                label: "LifecycleActionStart".to_string(),
                detail: Some(format!("{} ({:?})", action.name, action.action)),
                ts: Utc::now(),
            });

            match self.cfg.suite.target.mode {
                TargetMode::K8s | TargetMode::K3s | TargetMode::Hybrid => {
                    self.execute_k8s_lifecycle_action(action).await?;
                }
                TargetMode::Physical => {
                    timeline.record(TimelineEvent::Custom {
                        label: "LifecycleActionPhysical".to_string(),
                        detail: Some(format!(
                            "{} {:?} node={}",
                            action.name,
                            action.action,
                            action.node.clone().unwrap_or_else(|| "<none>".to_string())
                        )),
                        ts: Utc::now(),
                    });
                    info!(
                        action = %action.name,
                        node = ?action.node,
                        "recorded physical lifecycle action (manual executor path)"
                    );
                }
            }

            timeline.record(TimelineEvent::Custom {
                label: "LifecycleActionDone".to_string(),
                detail: Some(format!("{} ({:?})", action.name, action.action)),
                ts: Utc::now(),
            });

            if let Some(window) = &action.collect_for {
                let collect_dur = parse_duration(window)
                    .with_context(|| format!("parsing collect_for for action '{}'", action.name))?;
                self.observe_and_check(run, timeline, observer, stop_checker, collect_dur, false)
                    .await?;
            }
        }

        Ok(())
    }

    async fn execute_k8s_lifecycle_action(
        &self,
        action: &crate::config::schema::LifecycleActionConfig,
    ) -> Result<()> {
        match action.action {
            LifecycleAction::ScaleOut | LifecycleAction::ScaleIn | LifecycleAction::Retire => {
                let sts = action
                    .statefulset
                    .as_deref()
                    .ok_or_else(|| anyhow::anyhow!("lifecycle action '{}' missing statefulset", action.name))?;
                let replicas = action
                    .replicas
                    .ok_or_else(|| anyhow::anyhow!("lifecycle action '{}' missing replicas", action.name))?;

                let client = if let Some(path) = self.cfg.suite.target.kubeconfig.as_deref() {
                    let kubeconfig = kube::config::Kubeconfig::read_from(path)?;
                    let kube_cfg = kube::Config::from_custom_kubeconfig(kubeconfig, &Default::default()).await?;
                    kube::Client::try_from(kube_cfg)?
                } else {
                    kube::Client::try_default().await?
                };

                let api: Api<StatefulSet> =
                    Api::namespaced(client, &self.cfg.suite.target.namespace);
                let patch = json!({ "spec": { "replicas": replicas } });
                api.patch(sts, &PatchParams::default(), &Patch::Merge(&patch))
                    .await
                    .with_context(|| {
                        format!(
                            "patch statefulset '{sts}' replicas={} for lifecycle action '{}'",
                            replicas, action.name
                        )
                    })?;

                info!(
                    action = %action.name,
                    statefulset = sts,
                    replicas,
                    "statefulset scale action applied"
                );
            }
        }

        Ok(())
    }
}

// ─── Phase duration estimates ─────────────────────────────────────────────────

struct PhaseDurations {
    baseline: Duration,
    warmup: Duration,
    observe: Duration,
    post_recover: Duration,
}

fn estimate_phase_duration(total: Duration) -> PhaseDurations {
    // Approximate distribution from the design doc timing table.
    // Total = baseline(10%) + warmup(20%) + per-step(inject+observe+recover)(60%) + validation(10%)
    PhaseDurations {
        baseline: total / 10,
        warmup: total / 5,
        observe: total / 6,       // per-step observe window
        post_recover: total / 20, // brief stabilisation window after recover
    }
}

// ─── Status polling ───────────────────────────────────────────────────────────

async fn wait_for_status(
    adapter: &dyn ChaosAdapter,
    handle: &AttackHandle,
    target: AttackStatus,
    timeout_secs: u64,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);
    loop {
        match adapter.status(handle).await {
            Ok(ref s) if s == &target => {
                info!(id = %handle.id, status = ?target, "chaos status reached");
                return;
            }
            Ok(AttackStatus::Failed(reason)) => {
                warn!(id = %handle.id, %reason, "chaos CR entered failed state");
                return;
            }
            Ok(s) => {
                tracing::debug!(id = %handle.id, current = ?s, expected = ?target, "waiting for status");
            }
            Err(e) => {
                warn!(id = %handle.id, %e, "error polling chaos status");
            }
        }

        if tokio::time::Instant::now() >= deadline {
            warn!(id = %handle.id, "timed out waiting for chaos status {:?}", target);
            return;
        }

        sleep(Duration::from_secs(STATUS_POLL_SECS)).await;
    }
}
