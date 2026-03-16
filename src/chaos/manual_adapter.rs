//! [`ChaosAdapter`] for physical-machine target mode. Each inject/recover step
//! prints bilingual (EN/ZH) operator instructions and waits for stdin confirmation.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use tokio::io::AsyncBufReadExt as _;
use tokio::sync::RwLock;
use tracing::info;
use uuid::Uuid;

use crate::common::types::AttackHandle;
use super::{AttackStatus, ChaosAdapter};

// ─── Internal record ──────────────────────────────────────────────────────────

#[derive(Clone)]
struct InjectedRecord {
    step_name: String,
    kind:      String,
    spec:      serde_json::Value,
}

// ─── Adapter ──────────────────────────────────────────────────────────────────

/// Chaos adapter that pauses the run and prompts the operator (bilingual
/// Chinese / English) to perform and then confirm each chaos step manually.
pub struct ManualChaosAdapter {
    /// Live tracking map: handle-id → (step-name, kind, spec).
    /// Used so `recover()` can show context-aware recovery instructions.
    injected: Arc<RwLock<HashMap<String, InjectedRecord>>>,
}

impl ManualChaosAdapter {
    pub fn new() -> Self {
        Self {
            injected: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

// ─── ChaosAdapter impl ────────────────────────────────────────────────────────

#[async_trait]
impl ChaosAdapter for ManualChaosAdapter {
    async fn inject(
        &self,
        step_name: &str,
        kind: &str,
        _namespace: &str,
        spec: &serde_json::Value,
        duration_secs: Option<u64>,
    ) -> Result<AttackHandle> {
        let (en_msg, zh_msg) = inject_instruction(kind, step_name, spec, duration_secs);
        print_action_banner(&en_msg, &zh_msg);
        await_confirmation("injection / 注入").await?;

        let id = Uuid::new_v4().to_string();
        self.injected.write().await.insert(
            id.clone(),
            InjectedRecord {
                step_name: step_name.to_string(),
                kind:      kind.to_string(),
                spec:      spec.clone(),
            },
        );

        info!(step = step_name, kind, id, "manual chaos injection confirmed by operator");

        Ok(AttackHandle {
            id,
            kind: kind.to_string(),
            namespace: None,
            injected_at: Utc::now(),
        })
    }

    async fn recover(&self, handle: &AttackHandle) -> Result<()> {
        let record = self.injected.read().await.get(&handle.id).cloned();
        if let Some(rec) = record {
            let (en_msg, zh_msg) = recover_instruction(&rec.kind, &rec.step_name, &rec.spec);
            print_recovery_banner(&en_msg, &zh_msg);
            await_confirmation("recovery / 恢复").await?;
            info!(id = %handle.id, step = %rec.step_name, "manual chaos recovery confirmed by operator");
        } else {
            print_recovery_banner(
                &format!("RECOVERY: Restore any active chaos injections for handle {}", handle.id),
                &format!("恢复: 请恢复与 handle {} 相关的所有混沌注入", handle.id),
            );
            await_confirmation("recovery / 恢复").await?;
        }

        self.injected.write().await.remove(&handle.id);
        Ok(())
    }

    async fn status(&self, handle: &AttackHandle) -> Result<AttackStatus> {
        // Operator confirmed inject → Running; after recover() entry is gone → Recovered.
        let alive = self.injected.read().await.contains_key(&handle.id);
        Ok(if alive { AttackStatus::Running } else { AttackStatus::Recovered })
    }

    async fn cleanup_all(&self, _namespace: &str) -> Result<()> {
        let pending: Vec<InjectedRecord> = self.injected.read().await.values().cloned().collect();
        if !pending.is_empty() {
            let names: Vec<&str> = pending.iter().map(|r| r.step_name.as_str()).collect();
            print_emergency_banner(names.len(), &names.join(", "));
            await_confirmation("emergency cleanup / 紧急清理").await?;
            self.injected.write().await.clear();
        }
        Ok(())
    }
}

// ─── Instruction templates ────────────────────────────────────────────────────

/// Returns (English message, Chinese message) describing what the operator
/// must do to **inject** this chaos step on a physical host.
fn inject_instruction(
    kind:     &str,
    step:     &str,
    spec:     &serde_json::Value,
    dur_secs: Option<u64>,
) -> (String, String) {
    let action  = spec.get("action").and_then(|v| v.as_str()).unwrap_or("unknown");
    let dur_str = dur_secs
        .map(|s| format!("{}s", s))
        .unwrap_or_else(|| "until recover".to_string());

    match (kind, action) {
        // ── Pod / Process ──────────────────────────────────────────────────
        ("PodChaos", "pod-kill") | ("PodChaos", "container-kill") => {
            let sel = selector_hint(spec);
            (
                format!(
                    "Step «{step}»  [{kind}/{action}]  duration: {dur_str}\n\
                     \n\
                     ACTION  Kill (stop) the target process on the physical node:\n\
                     {sel}\n\
                     \n\
                     Suggested commands:\n\
                     \tsystemctl stop <service-name>\n\
                     \t# or: kill -9 $(pgrep <process-name>)"
                ),
                format!(
                    "步骤 «{step}»  [{kind}/{action}]  持续时间: {dur_str}\n\
                     \n\
                     操作  在物理节点上停止/杀死目标进程:\n\
                     {sel}\n\
                     \n\
                     参考命令:\n\
                     \tsystemctl stop <服务名>\n\
                     \t# 或: kill -9 $(pgrep <进程名>)"
                ),
            )
        }

        // ── Network: packet loss ───────────────────────────────────────────
        ("NetworkChaos", "loss") => {
            let loss_pct = spec
                .get("loss").and_then(|v| v.get("loss")).and_then(|v| v.as_str())
                .unwrap_or("?");
            let corr = spec
                .get("loss").and_then(|v| v.get("correlation")).and_then(|v| v.as_str())
                .unwrap_or("0");
            (
                format!(
                    "Step «{step}»  [{kind}/{action}]  duration: {dur_str}\n\
                     \n\
                     ACTION  Inject {loss_pct}% packet loss (correlation {corr}%) on target node:\n\
                     {}\n\
                     \n\
                     Suggested command (replace <iface> with the real NIC, e.g. eth0):\n\
                     \ttc qdisc add dev <iface> root netem loss {loss_pct}% {corr}%\n\
                     \n\
                     To verify:\n\
                     \tping -c 20 <peer-ip>",
                    selector_hint(spec)
                ),
                format!(
                    "步骤 «{step}»  [{kind}/{action}]  持续时间: {dur_str}\n\
                     \n\
                     操作  在目标节点上注入 {loss_pct}% 丢包（相关性 {corr}%）:\n\
                     {}\n\
                     \n\
                     参考命令（将 <iface> 替换为实际网卡名，如 eth0）:\n\
                     \ttc qdisc add dev <iface> root netem loss {loss_pct}% {corr}%\n\
                     \n\
                     验证:\n\
                     \tping -c 20 <对端IP>",
                    selector_hint(spec)
                ),
            )
        }

        // ── Network: latency / delay ───────────────────────────────────────
        ("NetworkChaos", "delay") => {
            let latency = spec
                .get("delay").and_then(|v| v.get("latency")).and_then(|v| v.as_str())
                .unwrap_or("?ms");
            let jitter = spec
                .get("delay").and_then(|v| v.get("jitter")).and_then(|v| v.as_str())
                .unwrap_or("0ms");
            (
                format!(
                    "Step «{step}»  [{kind}/{action}]  duration: {dur_str}\n\
                     \n\
                     ACTION  Inject network latency {latency} ± {jitter} on target node:\n\
                     {}\n\
                     \n\
                     Suggested command:\n\
                     \ttc qdisc add dev <iface> root netem delay {latency} {jitter}",
                    selector_hint(spec)
                ),
                format!(
                    "步骤 «{step}»  [{kind}/{action}]  持续时间: {dur_str}\n\
                     \n\
                     操作  在目标节点上注入网络延迟 {latency} ± {jitter}:\n\
                     {}\n\
                     \n\
                     参考命令:\n\
                     \ttc qdisc add dev <iface> root netem delay {latency} {jitter}",
                    selector_hint(spec)
                ),
            )
        }

        // ── Network: packet corruption ─────────────────────────────────────
        ("NetworkChaos", "corrupt") => {
            let corrupt_pct = spec
                .get("corrupt").and_then(|v| v.get("corrupt")).and_then(|v| v.as_str())
                .unwrap_or("10");
            (
                format!(
                    "Step «{step}»  [{kind}/{action}]  duration: {dur_str}\n\
                     \n\
                     ACTION  Inject {corrupt_pct}% packet corruption on target node.\n\
                     \n\
                     Suggested command:\n\
                     \ttc qdisc add dev <iface> root netem corrupt {corrupt_pct}%"
                ),
                format!(
                    "步骤 «{step}»  [{kind}/{action}]  持续时间: {dur_str}\n\
                     \n\
                     操作  在目标节点上注入 {corrupt_pct}% 网络包损坏。\n\
                     \n\
                     参考命令:\n\
                     \ttc qdisc add dev <iface> root netem corrupt {corrupt_pct}%"
                ),
            )
        }

        // ── Network: partition ─────────────────────────────────────────────
        ("NetworkChaos", "partition") => (
            format!(
                "Step «{step}»  [{kind}/{action}]  duration: {dur_str}\n\
                 \n\
                 ACTION  Create a network partition for the target node:\n\
                 {}\n\
                 \n\
                 Suggested commands (replace <remote_ip> with the peer address):\n\
                 \tiptables -A INPUT  -s <remote_ip> -j DROP\n\
                 \tiptables -A OUTPUT -d <remote_ip> -j DROP",
                selector_hint(spec)
            ),
            format!(
                "步骤 «{step}»  [{kind}/{action}]  持续时间: {dur_str}\n\
                 \n\
                 操作  为目标节点创建网络分区:\n\
                 {}\n\
                 \n\
                 参考命令（将 <remote_ip> 替换为对端地址）:\n\
                 \tiptables -A INPUT  -s <remote_ip> -j DROP\n\
                 \tiptables -A OUTPUT -d <remote_ip> -j DROP",
                selector_hint(spec)
            ),
        ),

        // ── Network: bandwidth limit ───────────────────────────────────────
        ("NetworkChaos", "bandwidth") => {
            let rate = spec
                .get("bandwidth").and_then(|v| v.get("rate")).and_then(|v| v.as_str())
                .unwrap_or("?");
            (
                format!(
                    "Step «{step}»  [{kind}/{action}]  duration: {dur_str}\n\
                     \n\
                     ACTION  Throttle network bandwidth to {rate} on target node.\n\
                     \n\
                     Suggested command:\n\
                     \ttc qdisc add dev <iface> root tbf rate {rate} burst 32kbit latency 400ms"
                ),
                format!(
                    "步骤 «{step}»  [{kind}/{action}]  持续时间: {dur_str}\n\
                     \n\
                     操作  将目标节点网络带宽限制至 {rate}。\n\
                     \n\
                     参考命令:\n\
                     \ttc qdisc add dev <iface> root tbf rate {rate} burst 32kbit latency 400ms"
                ),
            )
        }

        // ── Stress ────────────────────────────────────────────────────────
        ("StressChaos", _) => {
            let stressors = serde_json::to_string_pretty(
                spec.get("stressors").unwrap_or(&serde_json::Value::Null),
            )
            .unwrap_or_default();
            (
                format!(
                    "Step «{step}»  [{kind}/{action}]  duration: {dur_str}\n\
                     \n\
                     ACTION  Run resource stress on the target node:\n\
                     Stressors: {stressors}\n\
                     \n\
                     Suggested commands:\n\
                     \t# CPU stress:\n\
                     \tstress-ng --cpu <N> --timeout {dur_str}\n\
                     \t# Memory stress:\n\
                     \tstress-ng --vm <N> --vm-bytes <size> --timeout {dur_str}"
                ),
                format!(
                    "步骤 «{step}»  [{kind}/{action}]  持续时间: {dur_str}\n\
                     \n\
                     操作  在目标节点上运行资源压测:\n\
                     压测参数: {stressors}\n\
                     \n\
                     参考命令:\n\
                     \t# CPU 压测:\n\
                     \tstress-ng --cpu <N> --timeout {dur_str}\n\
                     \t# 内存压测:\n\
                     \tstress-ng --vm <N> --vm-bytes <大小> --timeout {dur_str}"
                ),
            )
        }

        // ── IO Chaos ──────────────────────────────────────────────────────
        ("IOChaos", _) => {
            let path = spec.get("volumePath").and_then(|v| v.as_str()).unwrap_or("/data");
            (
                format!(
                    "Step «{step}»  [{kind}/{action}]  duration: {dur_str}\n\
                     \n\
                     ACTION  Inject I/O fault on target node at path: {path}\n\
                     \n\
                     Suggested method:\n\
                     \t# Fill disk to induce ENOSPC:\n\
                     \tdd if=/dev/urandom of={path}/_filler bs=1M count=<N>\n\
                     \t# Or use fault-inject kernel module for read/write errors."
                ),
                format!(
                    "步骤 «{step}»  [{kind}/{action}]  持续时间: {dur_str}\n\
                     \n\
                     操作  在目标节点路径 {path} 注入 I/O 故障\n\
                     \n\
                     参考方法:\n\
                     \t# 填满磁盘触发 ENOSPC:\n\
                     \tdd if=/dev/urandom of={path}/_filler bs=1M count=<N>\n\
                     \t# 或使用 fault-inject 内核模块注入读写错误。"
                ),
            )
        }

        // ── Fallback ──────────────────────────────────────────────────────
        _ => {
            let spec_str = serde_json::to_string_pretty(spec).unwrap_or_else(|_| spec.to_string());
            (
                format!(
                    "Step «{step}»  [{kind}/{action}]  duration: {dur_str}\n\
                     \n\
                     ACTION  Manually apply the following chaos fault on the target node:\n\
                     {spec_str}"
                ),
                format!(
                    "步骤 «{step}»  [{kind}/{action}]  持续时间: {dur_str}\n\
                     \n\
                     操作  在目标节点上手动应用以下混沌故障:\n\
                     {spec_str}"
                ),
            )
        }
    }
}

/// Returns (English message, Chinese message) describing what the operator
/// must do to **recover** this chaos step on a physical host.
fn recover_instruction(kind: &str, step: &str, spec: &serde_json::Value) -> (String, String) {
    let action = spec.get("action").and_then(|v| v.as_str()).unwrap_or("unknown");

    match (kind, action) {
        ("PodChaos", "pod-kill") | ("PodChaos", "container-kill") => (
            format!(
                "Step «{step}»  [{kind}/{action}]  RECOVERY\n\
                 \n\
                 ACTION  Restart the stopped process / service on the physical node.\n\
                 \n\
                 Suggested commands:\n\
                 \tsystemctl start <service-name>\n\
                 \t# or: <start-command>  (see your runbook)"
            ),
            format!(
                "步骤 «{step}»  [{kind}/{action}]  恢复\n\
                 \n\
                 操作  在物理节点上重启已停止的进程/服务。\n\
                 \n\
                 参考命令:\n\
                 \tsystemctl start <服务名>\n\
                 \t# 或按照运维手册执行启动命令"
            ),
        ),

        ("NetworkChaos", "loss")
        | ("NetworkChaos", "delay")
        | ("NetworkChaos", "corrupt")
        | ("NetworkChaos", "bandwidth") => (
            format!(
                "Step «{step}»  [{kind}/{action}]  RECOVERY\n\
                 \n\
                 ACTION  Remove the tc qdisc rule to restore normal network behaviour.\n\
                 \n\
                 Suggested command:\n\
                 \ttc qdisc del dev <iface> root\n\
                 \n\
                 Verify recovery:\n\
                 \tping -c 10 <peer-ip>"
            ),
            format!(
                "步骤 «{step}»  [{kind}/{action}]  恢复\n\
                 \n\
                 操作  删除 tc qdisc 规则以恢复正常网络。\n\
                 \n\
                 参考命令:\n\
                 \ttc qdisc del dev <iface> root\n\
                 \n\
                 验证恢复:\n\
                 \tping -c 10 <对端IP>"
            ),
        ),

        ("NetworkChaos", "partition") => (
            format!(
                "Step «{step}»  [{kind}/{action}]  RECOVERY\n\
                 \n\
                 ACTION  Remove the iptables DROP rules to restore connectivity.\n\
                 \n\
                 Suggested commands:\n\
                 \tiptables -D INPUT  -s <remote_ip> -j DROP\n\
                 \tiptables -D OUTPUT -d <remote_ip> -j DROP\n\
                 \t# or flush all rules (caution on live hosts):\n\
                 \tiptables -F"
            ),
            format!(
                "步骤 «{step}»  [{kind}/{action}]  恢复\n\
                 \n\
                 操作  移除 iptables DROP 规则以恢复网络连通性。\n\
                 \n\
                 参考命令:\n\
                 \tiptables -D INPUT  -s <远端IP> -j DROP\n\
                 \tiptables -D OUTPUT -d <远端IP> -j DROP\n\
                 \t# 或清除所有规则（在生产环境请谨慎）:\n\
                 \tiptables -F"
            ),
        ),

        ("StressChaos", _) => (
            format!(
                "Step «{step}»  [{kind}/{action}]  RECOVERY\n\
                 \n\
                 ACTION  Stop the stress tool on the target node.\n\
                 \n\
                 Suggested command:\n\
                 \tkillall stress-ng   # or: pkill stress-ng"
            ),
            format!(
                "步骤 «{step}»  [{kind}/{action}]  恢复\n\
                 \n\
                 操作  停止目标节点上的压测工具。\n\
                 \n\
                 参考命令:\n\
                 \tkillall stress-ng   # 或: pkill stress-ng"
            ),
        ),

        ("IOChaos", _) => (
            format!(
                "Step «{step}»  [{kind}/{action}]  RECOVERY\n\
                 \n\
                 ACTION  Remove the injected I/O fault and free any filler files.\n\
                 \n\
                 Suggested commands:\n\
                 \trm -f <path>/_filler\n\
                 \t# Unload fault-inject module if loaded:\n\
                 \trmmod fault-inject"
            ),
            format!(
                "步骤 «{step}»  [{kind}/{action}]  恢复\n\
                 \n\
                 操作  移除注入的 I/O 故障并清理填充文件。\n\
                 \n\
                 参考命令:\n\
                 \trm -f <路径>/_filler\n\
                 \t# 如已加载 fault-inject 内核模块，请卸载:\n\
                 \trmmod fault-inject"
            ),
        ),

        _ => (
            format!(
                "Step «{step}»  [{kind}/{action}]  RECOVERY\n\
                 \n\
                 ACTION  Manually restore the system from this chaos fault."
            ),
            format!(
                "步骤 «{step}»  [{kind}/{action}]  恢复\n\
                 \n\
                 操作  手动从此混沌故障中恢复系统。"
            ),
        ),
    }
}

// ─── Helper: extract selector hint ───────────────────────────────────────────

fn selector_hint(spec: &serde_json::Value) -> String {
    // Pull out relevant targeting fields for the banner
    let mut parts = Vec::new();

    if let Some(sel) = spec.get("selector") {
        if let Some(ns) = sel.get("namespaces") {
            parts.push(format!("  namespaces : {}", ns));
        }
        if let Some(labels) = sel.get("labelSelectors") {
            if let Ok(s) = serde_json::to_string(labels) {
                parts.push(format!("  labels     : {}", s));
            }
        }
        if let Some(nodes) = sel.get("nodes") {
            parts.push(format!("  nodes      : {}", nodes));
        }
        if let Some(pods) = sel.get("pods") {
            if let Ok(s) = serde_json::to_string(pods) {
                parts.push(format!("  pods       : {}", s));
            }
        }
    }

    if parts.is_empty() {
        "  (no selector — applies to all)".to_string()
    } else {
        parts.join("\n")
    }
}

// ─── Banner / prompt helpers ─────────────────────────────────────────────────

const SEP: &str = "══════════════════════════════════════════════════════════════════";

fn print_action_banner(en_msg: &str, zh_msg: &str) {
    eprintln!("\n\x1b[1;33m{SEP}\x1b[0m");
    eprintln!("\x1b[1;33m  ⚠  MANUAL ACTION REQUIRED  /  需要手动操作  ⚠\x1b[0m");
    eprintln!("\x1b[1;33m{SEP}\x1b[0m");
    for line in en_msg.lines() {
        eprintln!("  {line}");
    }
    eprintln!("\x1b[90m{SEP}\x1b[0m");
    for line in zh_msg.lines() {
        eprintln!("  {line}");
    }
    eprintln!("\x1b[1;33m{SEP}\x1b[0m");
}

fn print_recovery_banner(en_msg: &str, zh_msg: &str) {
    eprintln!("\n\x1b[1;32m{SEP}\x1b[0m");
    eprintln!("\x1b[1;32m  ✔  RECOVERY REQUIRED  /  需要执行恢复  ✔\x1b[0m");
    eprintln!("\x1b[1;32m{SEP}\x1b[0m");
    for line in en_msg.lines() {
        eprintln!("  {line}");
    }
    eprintln!("\x1b[90m{SEP}\x1b[0m");
    for line in zh_msg.lines() {
        eprintln!("  {line}");
    }
    eprintln!("\x1b[1;32m{SEP}\x1b[0m");
}

fn print_emergency_banner(pending: usize, names: &str) {
    eprintln!("\n\x1b[1;31m{SEP}\x1b[0m");
    eprintln!(
        "\x1b[1;31m  🚨 EMERGENCY CLEANUP — {pending} pending fault(s)  /  紧急清理 — {pending} 项故障待恢复  🚨\x1b[0m"
    );
    eprintln!("\x1b[1;31m  Steps: {names}\x1b[0m");
    eprintln!("\x1b[1;31m  步骤: {names}\x1b[0m");
    eprintln!("\x1b[1;31m{SEP}\x1b[0m");
    eprintln!("  Manually restore ALL active chaos injections listed above, then press [Enter].");
    eprintln!("  手动恢复上述所有活跃的混沌注入，完成后按 [Enter] 继续。");
    eprintln!("\x1b[1;31m{SEP}\x1b[0m");
}

/// Block the async task until the operator presses [Enter] (or EOF).
///
/// Prints a bilingual prompt to *stderr* so it remains visible even when
/// stdout is being piped/redirected.
async fn await_confirmation(phase: &str) -> Result<()> {
    eprintln!(
        "\n  \x1b[1mPress [Enter] after completing the {phase} step above\x1b[0m\
         \x1b[2m  (Ctrl+C aborts the run)\x1b[0m"
    );
    eprintln!(
        "  \x1b[1m完成上述 {phase} 操作后按 [Enter] 继续\x1b[0m\
         \x1b[2m（Ctrl+C 终止整个运行）\x1b[0m\n"
    );

    let stdin = tokio::io::stdin();
    let mut reader = tokio::io::BufReader::new(stdin);
    let mut buf = String::new();
    reader
        .read_line(&mut buf)
        .await
        .context("reading operator confirmation from stdin")?;

    Ok(())
}
