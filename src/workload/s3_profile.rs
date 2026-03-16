use std::sync::{Arc, OnceLock};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use aws_credential_types::Credentials;
use aws_sdk_s3::{
    config::{Builder as S3Builder, Region},
    primitives::ByteStream,
    Client as S3Client,
};
use bytes::Bytes;
use chrono::Utc;
use rand::{Rng, RngCore, SeedableRng};
use rand::rngs::StdRng;
use tokio_util::sync::CancellationToken;
use sha2::{Digest, Sha256};
use tokio::sync::{oneshot, watch};
use tokio::time::sleep;
use tokio::process::Command;
use tracing::{debug, error, info, warn};

use crate::common::types::{LedgerEntry, LedgerStore, WorkloadPhase};
use crate::config::schema::{S3Config, ScenarioMatrixConfig, WarpConfig, WorkloadConfig, WorkloadDriver};
use super::{RateController, WorkloadEngine, WorkloadHandle, WorkloadStats};

// ─── S3 client builder ────────────────────────────────────────────────────────

const S3_PROVIDER_NAME: &str = "rustfs-chaos";

pub(crate) fn build_s3_client(s3: &S3Config) -> S3Client {
    let creds = Credentials::new(
        &s3.access_key,
        &s3.secret_key,
        None,
        None,
        S3_PROVIDER_NAME,
    );

    let cfg = S3Builder::new()
        .credentials_provider(creds)
        .endpoint_url(&s3.endpoint)
        .region(Region::new(s3.region.clone()))
        .force_path_style(true)
        .behavior_version_latest()
        .build();

    S3Client::from_conf(cfg)
}

// ─── Global S3 client singleton ───────────────────────────────────────────────

static GLOBAL_S3_CLIENT: OnceLock<S3Client> = OnceLock::new();
static S3_CLIENT_ALIVE: AtomicBool = AtomicBool::new(true);

pub(crate) fn init_global_s3_client(s3: &S3Config) {
    GLOBAL_S3_CLIENT.get_or_init(|| build_s3_client(s3));
}

pub(crate) fn get_global_s3_client() -> Option<S3Client> {
    if S3_CLIENT_ALIVE.load(Ordering::Acquire) {
        GLOBAL_S3_CLIENT.get().cloned()
    } else {
        None
    }
}

/// Signal graceful shutdown.  After this `get_global_s3_client()` returns
/// `None`; the underlying connection pool is released when the last in-flight
/// clone is dropped.
pub(crate) fn shutdown_global_s3_client() {
    S3_CLIENT_ALIVE.store(false, Ordering::Release);
    tracing::info!("global S3 client shut down");
}

// ─── Engine ──────────────────────────────────────────────────────────────────

pub struct S3WorkloadEngine {
    workload_cfg: WorkloadConfig,
    object_sizes: Vec<u64>,
    rate_ctrl: Arc<RateController>,
}

impl S3WorkloadEngine {
    pub fn new(workload_cfg: WorkloadConfig) -> Self {
        // Parse object_sizes from config or use sensible defaults.
        let raw_sizes = workload_cfg.object_sizes_bytes.clone();
        let object_sizes = if raw_sizes.is_empty() {
            // 4 KB, 64 KB, 1 MB, 8 MB
            vec![4_096, 65_536, 1_048_576, 8_388_608]
        } else {
            raw_sizes
        };

        let rate_ctrl = Arc::new(RateController::from_client_count(workload_cfg.clients));

        Self {
            workload_cfg,
            object_sizes,
            rate_ctrl,
        }
    }
}

#[async_trait]
impl WorkloadEngine for S3WorkloadEngine {
    async fn start(&self) -> Result<WorkloadHandle> {
        match self.workload_cfg.driver {
            WorkloadDriver::S3SdkWorkers => self.start_sdk_workers().await,
            WorkloadDriver::MinioWarp => self.start_warp_workload().await,
        }
    }

    async fn set_phase(&self, handle: &WorkloadHandle, phase: WorkloadPhase) -> Result<()> {
        handle.phase_tx.send(phase).map_err(|_| {
            anyhow::anyhow!("workload engine already stopped — cannot set phase {:?}", phase)
        })?;
        info!(?phase, driver = ?self.workload_cfg.driver, "workload phase changed");
        Ok(())
    }

    async fn stop(&self, handle: WorkloadHandle) -> Result<WorkloadStats> {
        let _ = handle.stop_tx.send(());
        let stats = handle
            .join
            .await
            .context("workload background task panicked")?;
        info!(
            total_puts = stats.total_puts,
            failed_puts = stats.failed_puts,
            total_gets = stats.total_gets,
            bytes_written = stats.bytes_written,
            workload_driver = ?stats.workload_driver,
            external_runs = stats.external_runs,
            external_failures = stats.external_failures,
            "workload stopped"
        );
        Ok(stats)
    }
}

impl S3WorkloadEngine {
    async fn start_sdk_workers(&self) -> Result<WorkloadHandle> {
        let s3_cfg = self.workload_cfg.s3.clone();
        let concurrency = self.workload_cfg.clients as usize;
        let object_sizes = self.object_sizes.clone();
        let bucket = s3_cfg.bucket.clone();
        let rate_ctrl = Arc::clone(&self.rate_ctrl);

        let ledger = LedgerStore::new();
        let ledger_shared = ledger.clone();

        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let (phase_tx, phase_rx) = watch::channel(WorkloadPhase::Baseline);
        let cancel = CancellationToken::new();
        let cancel_outer = cancel.clone();

        let join = tokio::spawn(async move {
            let client = Arc::new(
                get_global_s3_client()
                    .expect("global S3 client not initialized — call init_global_s3_client first"),
            );
            let mut stats = WorkloadStats {
                workload_driver: Some("s3_sdk_workers".to_string()),
                ..WorkloadStats::default()
            };

            // Ensure bucket exists
            if let Err(e) = ensure_bucket(&client, &bucket).await {
                error!(%e, "S3 workload: failed to ensure bucket exists");
                return stats;
            }

            // Spawn concurrency worker tasks
            let mut handles = Vec::with_capacity(concurrency);
            for worker_id in 0..concurrency {
                let client = Arc::clone(&client);
                let bucket = bucket.clone();
                let sizes = object_sizes.clone();
                let ledger = ledger_shared.clone();
                let rate = Arc::clone(&rate_ctrl);
                let mut phase_watch = phase_rx.clone();
                let worker_cancel = cancel_outer.clone();

                handles.push(tokio::spawn(async move {
                    run_worker(worker_id, client, bucket, sizes, ledger, rate, &mut phase_watch, worker_cancel).await
                }));
            }

            // Wait for stop signal
            let _ = stop_rx.await;
            // Cancel all worker loops so they exit and return their stats
            cancel_outer.cancel();

            // Drain workers
            for h in handles {
                match h.await {
                    Ok(ws) => {
                        stats.total_puts += ws.total_puts;
                        stats.total_gets += ws.total_gets;
                        stats.failed_puts += ws.failed_puts;
                        stats.failed_gets += ws.failed_gets;
                        stats.bytes_written += ws.bytes_written;
                    }
                    Err(e) => warn!(%e, "workload worker panicked"),
                }
            }

            stats
        });

        Ok(WorkloadHandle {
            stop_tx,
            phase_tx,
            ledger,
            join,
        })
    }

    async fn start_warp_workload(&self) -> Result<WorkloadHandle> {
        let s3_cfg = self.workload_cfg.s3.clone();
        let workload_cfg = self.workload_cfg.clone();
        let warp_cfg = workload_cfg.warp.clone().unwrap_or_default();

        let bucket = s3_cfg.bucket.clone();
        let base_clients = workload_cfg.clients;
        let matrix = workload_cfg.scenario_matrix.clone();

        let ledger = LedgerStore::new();

        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let (phase_tx, phase_rx) = watch::channel(WorkloadPhase::Baseline);
        let cancel = CancellationToken::new();

        let join = tokio::spawn(async move {
            let mut stats = WorkloadStats {
                workload_driver: Some("minio_warp".to_string()),
                ..WorkloadStats::default()
            };

            let s3_client = Arc::new(
                get_global_s3_client()
                    .expect("global S3 client not initialized — call init_global_s3_client first"),
            );
            if let Err(e) = ensure_bucket(&s3_client, &bucket).await {
                error!(%e, "warp workload: failed to ensure bucket exists");
                stats.execution_notes.push(format!("ensure_bucket failed: {}", e));
                return stats;
            }

            // Combine all target hosts into one comma-separated string so that
            // a single warp process distributes load across all of them
            // natively (warp's --host=h1,h2,... syntax).
            let hosts = resolve_warp_hosts(&s3_cfg, &warp_cfg);
            let hosts_str = hosts.join(",");
            let mut handles = Vec::with_capacity(1);

            {
                let mut phase_watch = phase_rx.clone();
                let worker_cancel = cancel.clone();
                let worker_warp = warp_cfg.clone();
                let worker_s3 = s3_cfg.clone();
                let worker_matrix = matrix.clone();

                handles.push(tokio::spawn(async move {
                    run_warp_worker(
                        0,
                        hosts_str,
                        &worker_s3,
                        worker_warp,
                        base_clients,
                        worker_matrix,
                        &mut phase_watch,
                        worker_cancel,
                    )
                    .await
                }));
            }

            let _ = stop_rx.await;
            cancel.cancel();

            for h in handles {
                match h.await {
                    Ok(ws) => {
                        stats.total_puts += ws.total_puts;
                        stats.total_gets += ws.total_gets;
                        stats.failed_puts += ws.failed_puts;
                        stats.failed_gets += ws.failed_gets;
                        stats.bytes_written += ws.bytes_written;
                        stats.external_runs += ws.external_runs;
                        stats.external_failures += ws.external_failures;
                        stats.execution_notes.extend(ws.execution_notes);
                    }
                    Err(e) => {
                        warn!(%e, "warp workload worker panicked");
                        stats.external_failures += 1;
                    }
                }
            }

            stats
        });

        Ok(WorkloadHandle {
            stop_tx,
            phase_tx,
            ledger,
            join,
        })
    }
}

// ─── Per-worker loop ──────────────────────────────────────────────────────────

async fn run_worker(
    worker_id: usize,
    client: Arc<S3Client>,
    bucket: String,
    object_sizes: Vec<u64>,
    ledger: LedgerStore,
    rate_ctrl: Arc<RateController>,
    phase_watch: &mut watch::Receiver<WorkloadPhase>,
    cancel: CancellationToken,
) -> WorkloadStats {
    let mut rng = StdRng::from_entropy();
    let mut stats = WorkloadStats::default();

    loop {
        // Graceful shutdown
        if cancel.is_cancelled() {
            break;
        }

        // Check for phase change (non-blocking)
        let phase = *phase_watch.borrow();

        // Respect rate limit
        if let Some(delay) = rate_ctrl.inter_request_delay(phase) {
            sleep(delay).await;
        } else {
            // Phase is paused — spin slowly and wait for change
            sleep(Duration::from_millis(200)).await;
            continue;
        }

        // Pick random size from config
        let size = object_sizes[rng.gen_range(0..object_sizes.len())];
        let key = format!(
            "chaos-test{:04}/w{:04}/{:016x}",
            size,
            worker_id,
            rng.next_u64()
        );

        // Generate object body
        let body = random_bytes(&mut rng, size as usize);
        let sha = hex::encode(Sha256::digest(&body));

        // PUT
        let put_result = client
            .put_object()
            .bucket(&bucket)
            .key(&key)
            .body(ByteStream::from(Bytes::from(body.clone())))
            .send()
            .await;

        match put_result {
            Ok(resp) => {
                stats.total_puts += 1;
                stats.bytes_written += size;
                let version = resp.version_id().map(|s| s.to_string());

                ledger
                    .append(LedgerEntry {
                        key: key.clone(),
                        version,
                        sha256: sha,
                        size,
                        written_at: Utc::now(),
                    })
                    .await;

                debug!(worker_id, key, size, "PUT ok");

                // Immediately re-read a fraction of objects to stress the GET path
                if rng.gen_bool(0.3) {
                    match client.get_object().bucket(&bucket).key(&key).send().await {
                        Ok(_) => stats.total_gets += 1,
                        Err(e) => {
                            warn!(worker_id, key, %e, "GET failed");
                            stats.failed_gets += 1;
                        }
                    }
                }
            }
            Err(e) => {
                warn!(worker_id, key, %e, "PUT failed");
                stats.failed_puts += 1;
            }
        }
    }

    stats
}

async fn run_warp_worker(
    worker_id: usize,
    hosts: String,
    s3_cfg: &S3Config,
    warp_cfg: WarpConfig,
    base_clients: u32,
    matrix: ScenarioMatrixConfig,
    phase_watch: &mut watch::Receiver<WorkloadPhase>,
    cancel: CancellationToken,
) -> WorkloadStats {
    let mut stats = WorkloadStats {
        workload_driver: Some("minio_warp".to_string()),
        ..WorkloadStats::default()
    };

    // Resolve the actual warp binary once before entering the burst loop.
    let resolved_binary = resolve_warp_binary(&warp_cfg.binary).await;

    loop {
        if cancel.is_cancelled() {
            break;
        }

        let phase = *phase_watch.borrow();
        let clients = phase_clients(base_clients, phase, &matrix);
        let burst_secs = warp_cfg.burst_secs.max(1);
        let duration = format!("{}s", burst_secs);

        let args = build_warp_args(
            &warp_cfg,
            &hosts,
            &s3_cfg.bucket,
            &s3_cfg.access_key,
            &s3_cfg.secret_key,
            clients,
            &duration,
        );

        let invocation = format!("{} {}", resolved_binary, args.join(" "));
        debug!(worker_id, hosts, phase = ?phase, clients, invocation, "executing warp burst");

        match Command::new(&resolved_binary)
            .args(&args)
            .output()
            .await
        {
            Ok(output) => {
                stats.external_runs += 1;
                if output.status.success() {
                    stats.execution_notes.push(format!(
                        "worker#{worker_id} hosts={hosts} phase={phase:?} clients={clients} ok"
                    ));
                } else {
                    stats.external_failures += 1;
                    stats.failed_puts += 1;
                    let stderr = String::from_utf8_lossy(&output.stderr);
                    warn!(worker_id, hosts, status = ?output.status.code(), "warp failed: {}", stderr.trim());
                    stats.execution_notes.push(format!(
                        "worker#{worker_id} hosts={hosts} phase={phase:?} clients={clients} failed: {}",
                        stderr.trim()
                    ));
                }
            }
            Err(e) => {
                stats.external_failures += 1;
                stats.failed_puts += 1;
                warn!(worker_id, hosts, %e, "failed to spawn warp process");
                stats.execution_notes.push(format!(
                    "worker#{worker_id} hosts={hosts} spawn failed: {e}"
                ));
                sleep(Duration::from_secs(1)).await;
            }
        }
    }

    stats
}

/// Resolve the warp binary path.
///
/// Resolution order:
/// 1. If `fallback` is already an absolute path that exists on disk → use it.
/// 2. `which <name>` — respects the current `$PATH`.
/// 3. Probe a list of well-known install locations (Homebrew, Go bin, ~/.local, …).
/// 4. Give up and return `fallback` as-is (will fail at spawn time with a clear error).
async fn resolve_warp_binary(fallback: &str) -> String {
    // Use the basename of the configured binary (in case it's already a path).
    let name = std::path::Path::new(fallback)
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(fallback);

    // 1. Absolute path that already exists — no lookup needed.
    {
        let p = std::path::Path::new(fallback);
        if p.is_absolute() && p.exists() {
            info!(path = %fallback, "warp binary resolved from configured absolute path");
            return fallback.to_string();
        }
    }

    // 2. Try `where` (honours $PATH).
    if let Ok(output) = Command::new("where").arg(name).output().await {
        if output.status.success() {
            let stdout = String::from_utf8_lossy(&output.stdout);
            if let Some(first) = stdout.lines().next().map(str::trim).filter(|s| !s.is_empty()) {
                let path = first.to_string();
                info!(resolved = %path, fallback = %fallback, "warp binary found via which");
                return path;
            }
        }
    }
    fallback.to_string()
}

fn resolve_warp_hosts(s3: &S3Config, warp: &WarpConfig) -> Vec<String> {
    let raw = if !warp.hosts.is_empty() {
        warp.hosts.clone()
    } else if !s3.endpoints.is_empty() {
        s3.endpoints.clone()
    } else {
        vec![s3.endpoint.clone()]
    };

    // warp --host expects bare "host:port" — strip any URL scheme.
    raw.into_iter()
        .map(|h| {
            h.trim_start_matches("https://")
                .trim_start_matches("http://")
                .to_string()
        })
        .collect()
}

fn phase_clients(base_clients: u32, phase: WorkloadPhase, matrix: &ScenarioMatrixConfig) -> u32 {
    let mut clients = match phase {
        WorkloadPhase::Baseline => ((base_clients as f64) * 0.30).ceil() as u32,
        WorkloadPhase::Warmup => ((base_clients as f64) * 0.80).ceil() as u32,
        WorkloadPhase::Inject => base_clients,
        WorkloadPhase::Recover => ((base_clients as f64) * 0.60).ceil() as u32,
    }
    .max(1);

    if matrix
        .profiles
        .iter()
        .any(|p| matches!(p, crate::config::schema::MatrixProfile::Threads128AllChaos))
        && matches!(phase, WorkloadPhase::Inject)
    {
        clients = clients.max(128);
    }

    clients
}

fn build_warp_args(
    cfg: &WarpConfig,
    hosts: &str,
    bucket: &str,
    access_key: &str,
    secret_key: &str,
    clients: u32,
    duration: &str,
) -> Vec<String> {
    let mut args = if cfg.args.is_empty() {
        // Build the canonical warp CLI invocation:
        //   warp <operation> --host=h1,h2,... --access-key=... --secret-key=...
        //        --bucket=... --concurrent=N --duration=Xs [--noclear] [--obj.size=...]
        let mut a = vec![
            cfg.operation.clone(),
            "--host".to_string(),
            hosts.to_string(),
            "--access-key".to_string(),
            access_key.to_string(),
            "--secret-key".to_string(),
            secret_key.to_string(),
            "--bucket".to_string(),
            bucket.to_string(),
            "--concurrent".to_string(),
            clients.to_string(),
            "--duration".to_string(),
            duration.to_string(),
        ];
        // Prevent warp from wiping the bucket before/after each burst —
        // critical when running inside a chaos loop.
        if cfg.no_clear {
            a.push("--noclear".to_string());
        }
        // Honor the operator-specified object size.
        if let Some(ref sz) = cfg.obj_size {
            a.push("--obj.size".to_string());
            a.push(sz.clone());
        }
        a
    } else {
        // Custom arg template — support {hosts} (and legacy {host}) substitution.
        cfg.args
            .iter()
            .map(|a| {
                a.replace("{hosts}", hosts)
                    .replace("{host}", hosts)   // backwards-compat alias
                    .replace("{bucket}", bucket)
                    .replace("{access_key}", access_key)
                    .replace("{secret_key}", secret_key)
                    .replace("{clients}", &clients.to_string())
                    .replace("{duration}", duration)
                    .replace("{operation}", &cfg.operation)
            })
            .collect::<Vec<_>>()
    };

    args.extend(cfg.extra_args.clone());
    args
}

fn random_bytes(rng: &mut impl RngCore, len: usize) -> Vec<u8> {
    let mut buf = vec![0u8; len];
    rng.fill_bytes(&mut buf);
    buf
}

// ─── Bucket helper ───────────────────────────────────────────────────────────

async fn ensure_bucket(client: &S3Client, bucket: &str) -> Result<()> {
    match client.head_bucket().bucket(bucket).send().await {
        Ok(_) => {
            debug!(bucket, "S3 bucket already exists");
            return Ok(());
        }
        Err(e) => {
            // Only treat HTTP 404 as "bucket does not exist".
            // Any other error (403 auth failure, connection refused, 5xx, …)
            // is a real problem — propagate it so the caller sees the root cause
            // instead of a confusing "failed to create bucket" message.
            let status = e
                .raw_response()
                .map(|r| r.status().as_u16());

            match status {
                Some(404) => {
                    info!(bucket, "S3 bucket not found, attempting to create");
                }
                Some(code) => {
                    return Err(anyhow::anyhow!(
                        "head_bucket '{}' returned HTTP {}: {}",
                        bucket, code, e
                    ));
                }
                None => {
                    // No HTTP response at all — connection error, DNS failure, etc.
                    return Err(anyhow::anyhow!(
                        "head_bucket '{}' failed (no HTTP response): {}",
                        bucket, e
                    ));
                }
            }
        }
    }

    client
        .create_bucket()
        .bucket(bucket)
        .send()
        .await
        .with_context(|| format!("creating S3 bucket '{}'", bucket))?;

    debug!(bucket, "S3 bucket created");
    Ok(())
}
