# RustFS Chaos 自动化测试套件设计文档（Rust）

> 目标：设计一个 Rust 编写的、可在 **K8s / K3s / Helm / Chaos Mesh 已安装环境**中直接运行的系统级混沌测试套件，并覆盖物理机 Chaosd 场景。

## 1. 设计目标

1. 统一编排：同一套配置驱动 K8s/K3s/物理机场景
2. 全链路自动化：部署检查 → 负载 → 注入 → 观测 → 一致性 → 报告
3. 可重放：随机场景可通过 seed 重放
4. 安全可控：支持 dry-run、熔断、自动清理
5. CI 友好：输出标准 JSON + Markdown 报告

## 3. 核心模块设计

### 3.1 CLI 层

命令建议：

- `plan`：解析并展示执行计划（不执行）
- `run`：执行场景
- `resume`：从中断点恢复
- `replay --seed`：按随机种子重放
- `report`：从 artifacts 重建报告
- `cleanup`：清理残留 chaos 与 workload

### 3.2 配置模型（强类型）

建议使用 `serde + schemars`：

```yaml
suite:
  name: rustfs-chaos-v1
  target:
    mode: k8s|k3s|physical|hybrid
    namespace: rustfs
  observability:
    prometheus: http://prometheus:9090
  stop_conditions:
    max_5xx_rate: 0.2
    unrecovered_minutes: 30
workload:
  profile: s3-mixed
  clients: 500
  duration: 2h
chaos:
  strategy: deterministic|random|storm
  seed: 20260310
  steps: []
validation:
  object_hash: true
  metadata: true
  replica: true
```

### 3.3 Orchestrator

状态机：

`Init -> Baseline -> Warmup -> Inject -> Observe -> Recover -> Validate -> Report -> Done`

每个状态写入 `checkpoint.json`，支持断点恢复。

### 3.4 Chaos 适配层

#### K8s/K3s 路径
- 通过 `kube` / `k8s-openapi` 直接操作 Chaos Mesh CRD（Apply/Delete/Watch status）
- 支持的资源类型：`PodChaos` / `NetworkChaos` / `IOChaos` / `StressChaos` / `TimeChaos` / `Schedule` / `Workflow`
- Schedule 名称在创建前需内置长度校验：`name.len() ≤ 57`；若包含 Workflow 则 `≤ 51`

#### 物理机路径（`src/chaos/chaosd_client.rs`）

Chaosd 服务模式监听默认端口 `31767`，统一接口：`POST /api/attack/{type}` / `DELETE /api/attack/{uid}`。

```rust
/// 通用请求体（字段按需填写，unused 设为 None）
#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "kebab-case")]
pub struct ChaosdAttackRequest {
    // --- process ---
    pub process: Option<String>,   // 进程名或 PID
    pub signal:  Option<i32>,      // 默认 SIGKILL(9)

    // --- network ---
    pub device:      Option<String>,  // 网卡，如 "eth0"
    pub latency:     Option<String>,  // 如 "200ms"
    pub jitter:      Option<String>,  // 如 "10ms"
    pub correlation: Option<String>,  // 抖动相关性 0~100
    pub loss:        Option<String>,  // 丢包率，如 "30"
    pub duplicate:   Option<String>,
    pub corrupt:     Option<String>,
    pub bandwidth:   Option<String>,  // 如 "10mbps"

    // --- stress ---
    pub load:    Option<u32>,     // cpu 占用率 0~100
    pub workers: Option<u32>,     // 压测线程数
    pub size:    Option<String>,  // 内存大小，如 "4G"

    // --- clock ---
    #[serde(rename = "time-offset")]
    pub time_offset: Option<String>,  // 如 "+10m" / "-30s"
    pub pid:         Option<u32>,     // 目标进程 PID（0 = 系统级）
    pub clock_ids:   Option<Vec<String>>, // 如 ["CLOCK_REALTIME"]

    // --- disk/fill ---
    pub path:         Option<String>,  // 目标路径
    pub percent:      Option<String>,  // 磁盘填充目标百分比
    #[serde(rename = "fill-by-fallocate")]
    pub fill_by_fallocate: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub struct ChaosdAttackResponse {
    pub status:  u32,
    pub message: String,
    pub uid:     String,
}

pub struct ChaosdClient {
    base_url: String,
    client:   reqwest::Client,
}

impl ChaosdClient {
    pub async fn attack(
        &self,
        attack_type: &str,        // "process" | "network" | "stress" | "clock" | "disk"
        req: &ChaosdAttackRequest,
    ) -> anyhow::Result<String> { // returns uid
        let resp = self.client
            .post(format!("{}/api/attack/{}", self.base_url, attack_type))
            .json(req)
            .send().await?
            .error_for_status()?
            .json::<ChaosdAttackResponse>().await?;
        Ok(resp.uid)
    }

    pub async fn recover(&self, uid: &str) -> anyhow::Result<()> {
        self.client
            .delete(format!("{}/api/attack/{}", self.base_url, uid))
            .send().await?
            .error_for_status()?;
        Ok(())
    }
}
```

> **重要**：`host shutdown` 仅支持 CLI 模式（`chaosd attack host shutdown`），没有对应的服务模式 HTTP 接口，不能通过上述 API 触发。该场景需要在自动化套件中特殊处理（标记为 `ManualOnly`，或通过 SSH 执行 CLI 命令）。

### 3.5 Workload Engine

负载器的职责是：持续产生 S3 请求，同时维护一份对账账本供后续一致性校验使用。

实现方案：在 K8s 环境下以 Job 方式启动负载 Pod（镜像封装 warp 或自定义 S3 client）；在物理机环境下直接 spawn 本地进程。核心数据流：

```rust
// src/workload/s3_profile.rs
pub struct S3WorkloadEngine {
    endpoint:   String,
    bucket:     String,
    ledger_tx:  mpsc::Sender<LedgerEntry>,  // 发给对账账本记录器
    rate_ctl:   RateController,
}

/// 每条成功 PUT 的记录
#[derive(Serialize)]
pub struct LedgerEntry {
    pub key:       String,
    pub version:   Option<String>,
    pub sha256:    String,     // hex
    pub size:      u64,
    pub written_at: DateTime<Utc>,
}
```

调速策略：`RateController` 根据当前故障阶段（Warmup / Inject / Recover）动态调整目标 RPS，注入阶段维持目标 QPS 的 80%，不停负载。

### 3.6 验证器

- 对象一致性：从账本取 `(key, sha256)`，重新 GET 并比较 `sha256(body)` — 不匹配即 data corruption，立即触发熔断
- 元数据一致性：LIST + HEAD 验证对象数量、大小聚合与账本一致
- 副本一致性：抽样目标 OSD（通过 admin API 或内部接口），比较副本 hash

### 3.7 报告模块

输出：

- `report.json`：机器可读，包含所有 SLO 样本与 verdict
- `report.md`：人可读，含场景描述、影响面、恢复耗时、一致性结果、根因建议
- `timeline.json`：以 Unix ms 时间戳记录所有状态转换、chaos 事件、SLO 异常点
- `artifacts_index.json`：指向同目录下其他 artifacts 的索引

---

## 4. 与 Chaos Mesh 文档对齐的实现要点

1. `Schedule` 名称长度限制需内置校验（57/51）
2. 对 `concurrencyPolicy`、`historyLimit`、`startingDeadlineSeconds` 做显式配置
3. Workflow 里有 `deadline` 时，优先外层 `deadline` 控制
4. `StatusCheck` 节点用于自动终止失控实验（`abortWithStatusCheck=true`）
5. IOChaos/KernalChaos/Host shutdown 设置风险级别与强制确认
6. `chaosctl` 已弃用，不做新依赖

---

## 5. 关键数据结构（示意）

```rust
struct ScenarioRun {
    run_id: String,
    seed: Option<u64>,
    target_mode: TargetMode,
    phases: Vec<PhaseRecord>,
    chaos_events: Vec<ChaosEvent>,
    slo_samples: Vec<SloSample>,
    validation: ValidationSummary,
    verdict: Verdict,
}
```

```rust
enum Verdict {
    Pass,
    Fail { reason: String },
    Aborted { reason: String },
}
```

---

## 6. 手动 vs 自动化策略（简述）

详细决策矩阵见《暴力测试实施方案》第 14 节，这里只说核心原则：

**手动适合**：首次接入 RustFS 摸底、排查特定 bug、探索参数边界。缺点是结果不标准、无法回归。

**Rust 套件适合**：PR 门禁、版本间差异对比、72h 无人值守 soak、大规模 random/storm。套件的价值在于规模化执行与结果可比较，而不是替代手工探索。

**推荐节奏**：前 2 周手动走核心 8 场景沉淀参数 → 第 3~6 周将稳定场景固化进 deterministic 分组 → 第 6 周后 PR 走 deterministic，夜间跑 random，周末跑 storm/soak。
---

## 7. 实施里程碑

### M1（可用）

- `run` 单场景（Pod/Network/IO）
- 生成基础报告
- 支持 stop conditions

### M2（可回归）

- Workflow 串并行
- StatusCheck 终止
- 随机种子重放

### M3（工业级）

- 物理机 Chaosd 集成
- 72h soak + 24h storm
- CI 集成 + 趋势看板

---

## 8. 最小可行命令体验（目标）

```text
test plan -f scenarios/deterministic/osd-network-io.yaml
test run  -f scenarios/deterministic/osd-network-io.yaml
test replay --run-id 20260310-001 --seed 20260310
test report --run-id 20260310-001
test cleanup --run-id 20260310-001
```

---

## 9. 风险控制

- 默认 `dry-run=true`（首次）
- 高危动作二次确认：`host shutdown` / `kernel chaos`
- 全局超时与熔断
- 所有故障必须可清理（保留 uid 追踪）

---

## 10. 总结

这个套件的价值不在于一次性跑通場景，而在于：“下一个版本发布前，重跟上次的 20 个场景全部跑一遍，并且不需要人在旁边”。

前期开发成本是真实的，但一旦 M1 得到验证，每个后续场景的回归成本就趋近于零。