# RustFS 暴力测试综合文档

> 本文档覆盖 K8s（kind/Helm）、物理机（Chaosd）、混合三种环境，描述从环境搭建、场景编排、负载压测、故障注入、指标采集到报告生成的完整链路。

---

## 1. 项目概述

### 1.1 目标

用一套可复现、可回归的自动化测试套件验证 RustFS 在极端故障下的可用性、数据一致性与恢复能力，并将每次运行结果沉淀为可重放的报告。

### 1.2 三种测试场景

| 场景 | 拓扑 | 测试重点 |
|---|---|---|
| **场景一** | 16×1 / 4×4（直接操作） | 基本故障下的可用性 |
| **场景二** | 128 线程压测 + 各种故障 | 高并发下的性能指标与恢复能力 |
| **场景三** | 扩容 / 退役配合压测 | 动态伸缩期间的数据完整性 |

### 1.3 项目结构

```
rustfs-chaos/
├── src/
│   ├── main.rs                   # 入口，TLS 初始化 + 信号处理
│   ├── cli/                      # 命令行：plan/run/resume/report/cleanup
│   ├── config/                   # YAML 配置加载与强类型模型
│   ├── chaos/                    # ChaosAdapter trait + K8s/Chaosd/Manual 实现
│   ├── workload/                 # S3 压测引擎（原生 SDK worker + minio-warp）
│   ├── observe/                  # Prometheus/Loki/K8s-Events 观测集合
│   ├── orchestrator/             # 状态机调度、停止条件检测
│   ├── validate/                 # 对象哈希 / 元数据 / 副本一致性校验
│   └── report/                   # JSON + Markdown 报告生成
├── scenarios/
│   ├── matrix/                   # 预置场景配置文件
│   └── storm/                    # 并发风暴场景配置
└── docs/                         # 设计文档与测试文档
```

---

## 2. 环境准备

### 2.1 K8s 环境（kind + Helm）

**创建 kind 集群（4 节点，用于模拟 4×4 拓扑）：**

```bash
kind create cluster --config scenarios/kind-cluster.yaml
```

**安装 Chaos Mesh：**

```bash
helm repo add chaos-mesh https://charts.chaos-mesh.org && helm repo update
kubectl create ns chaos-testing

# 标准 K8s（containerd）
helm install chaos-mesh chaos-mesh/chaos-mesh \
  --namespace chaos-testing \
  --version 2.8.1 \
  --set chaosDaemon.runtime=containerd \
  --set chaosDaemon.socketPath=/run/containerd/containerd.sock

# K3s（socket 路径不同）
helm install chaos-mesh chaos-mesh/chaos-mesh \
  --namespace chaos-testing \
  --version 2.8.1 \
  --set chaosDaemon.runtime=containerd \
  --set chaosDaemon.socketPath=/run/k3s/containerd/containerd.sock
```

**部署 RustFS（StatefulSet 方式，4×4 示例）：**

```bash
helm install rustfs ./charts/rustfs \
  --namespace rustfs --create-namespace \
  --set osd.replicas=4 \
  --set gateway.replicas=4
```

### 2.2 物理机环境（Chaosd 服务模式）

```bash
# 每台物理节点执行
wget https://mirrors.chaos-mesh.org/chaosd-v1.3.3-linux-amd64.tar.gz
tar -xzf chaosd-v1.3.3-linux-amd64.tar.gz
cd chaosd-v1.3.3-linux-amd64
./chaosd server --port 31767 --log-level info &

# 验证
curl http://localhost:31767/api/attack
```

> 注意：`host shutdown` 仅在 Chaosd CLI 模式下可用，没有对应的 HTTP API，需通过 SSH 触发或在配置中标记为 `manual_chaos: true`。

### 2.3 可观测性组件

至少需要：
- **Prometheus**：采集 RustFS HTTP 指标（5xx 率、P99 延迟、RPS）
- **Loki**（可选）：收集 error/fatal 日志，配合报告的故障定位章节
- **统一 NTP**：时间线对齐必需

支持通过环境变量覆盖默认 PromQL 查询：

```bash
export RUSTFS_METRIC_5XX_RATE='sum(rate(...))'   # 5xx 错误率
export RUSTFS_METRIC_P99_READ='...'               # GET P99
export RUSTFS_METRIC_P99_WRITE='...'              # PUT P99
export RUSTFS_METRIC_RPS='...'                    # 请求吞吐
export RUSTFS_LOKI_QUERY='{namespace="rustfs"} | json | level="error"'
```

---

## 3. 配置文件说明

每个测试场景对应一个 YAML 文件，完整结构如下：

```yaml
suite:
  name: "场景名称"
  target:
    mode: k8s | physical | hybrid   # 运行模式
    namespace: rustfs
    kubeconfig: ~/.kube/config       # K8s 路径；物理机不需要
    chaosd_nodes:                    # 物理机 Chaosd 节点列表
      - host: 192.168.1.101
        port: 31767
    manual_chaos: true               # true = 人工确认每步；false = 全自动
  observability:
    prometheus: http://prometheus:9090
    loki: http://loki:3100
  stop_conditions:
    max_5xx_rate: 0.2                # 5xx 比例持续超此值 3 个采样点则中止
    unrecovered_minutes: 30          # 故障清除后超此时间未恢复则中止
    abort_on_corruption: true        # 发现数据损坏立即中止

workload:
  clients: 128                       # 并发客户端数
  driver: minio_warp                 # s3_sdk_workers | minio_warp
  duration: 2h
  s3:
    endpoint: http://10.0.20.11:9000
    access_key: rustfsadmin
    secret_key: rustfsadmin
    bucket: rustfs-chaos-bench
    region: us-east-1
  object_sizes_bytes: [1024, 4096, 65536, 1048576, 8388608]
  lifecycle_actions:                 # 扩容/退役操作
    - name: scale-out-osd
      action: scale_out
      trigger: during_chaos          # before_chaos | during_chaos | after_chaos
      statefulset: rustfs-osd
      replicas: 6
      collect_for: 5m

chaos:
  strategy: deterministic            # deterministic | random | storm
  seed: 20260313                     # 固定种子保证可重放
  steps:
    - name: osd-podkill-single
      kind: PodChaos
      duration: 60s
      risk_level: low                # low | medium | high
      spec:
        action: pod-kill
        mode: one
        selector:
          namespaces: [rustfs]
          labelSelectors:
            app.kubernetes.io/component: osd

validation:
  object_hash: true                  # SHA-256 校验
  metadata: true                     # LIST 与账本对比
  replica: true                      # 副本一致性（K8s 模式）
  sample_size: 1000
```

---

## 4. 运行命令

```bash
# 查看执行计划（不执行）
cargo run -- --config scenarios/matrix/kind-4x4-all-chaos.yaml plan --show-steps

# 执行场景
cargo run -- --config scenarios/matrix/kind-4x4-all-chaos.yaml run

# 跳过高风险确认
cargo run -- --config ... run --no-confirm

# 指定随机种子（用于重放）
cargo run -- --config ... run --seed 20260313

# 从已有 run_summary.json 重建报告
cargo run -- --config ... report --summary reports/xxx/run_summary.json

# 清理残余 chaos CR
cargo run -- --config ... cleanup
```

---

## 5. 状态机执行流程

每次运行经历以下阶段，任一阶段触发停止条件则跳至清理，不跳过验证：

```
Init → Baseline → Warmup → [Inject → Observe → Recover] × N → Validate → Report → Done
```

| 阶段 | 说明 | 占总时长比例 |
|---|---|---|
| Init | 初始化 S3 客户端、Chaos 适配器、观测集 | — |
| Baseline | 启动负载验证集群健康，30% RPS | ~10% |
| Warmup | 负载升至 80% RPS，建立数据集 | ~20% |
| Inject | 提交故障 CR，100% RPS | per-step |
| Observe | 保持故障，采集 SLO 指标（每 10s 一次） | per-step |
| Recover | 删除故障 CR，60% RPS，等待恢复 | per-step |
| Validate | SHA-256 对象校验 + 元数据 + 副本检查 | ~10% |
| Report | 输出 JSON + Markdown 报告 | — |

---

## 6. 工作负载模型

### 6.1 minio-warp（默认）

直接调用本地 `warp` 二进制，混合 PUT/GET/DELETE/LIST 操作，适合场景二（128 线程压测指标采集）。生成的操作和延迟数据通过 warp 自带报告反馈。

### 6.2 S3 SDK Workers

内置 Rust tokio 任务，每个 worker 循环执行 PUT → 记录账本 → 随机 GET 校验。账本记录 `(key, sha256, size, written_at)`，供 Validate 阶段重放校验。

### 6.3 对象分布

默认对象大小：1KB / 4KB / 64KB / 1MB / 8MB，循环投放，模拟大量小对象 + 少量大对象的真实分布。

### 6.4 负载调速

各阶段目标 RPS 基于客户端数自动计算：

| 阶段 | 倍率 |
|---|---|
| Baseline | 30% |
| Warmup | 80% |
| Inject | 100% |
| Recover | 60% |

---

## 7. 故障覆盖矩阵（全 20 项）

### 7.1 K8s / K3s 场景（Chaos Mesh CRD）

| # | 故障名 | 类型 | 参数 |
|---|---|---|---|
| 1 | 单 OSD PodKill（60s） | PodChaos | action: pod-kill, mode: one |
| 2 | 双 OSD PodKill（重叠 30s） | PodChaos | action: pod-kill, mode: fixed, value: "2" |
| 3 | MDS 重启风暴（每 3min，持续 30min） | Schedule + PodChaos | schedule: "@every 3m" |
| 4 | MON 单点失联 + 网络延迟 200ms | NetworkChaos | action: delay, latency: 200ms |
| 5 | OSD 网络丢包 30%（10min） | NetworkChaos | action: loss, loss: "30" |
| 6 | OSD ↔ OSD 分区（单向） | NetworkChaos | action: partition, direction: to |
| 7 | Gateway → OSD 带宽限制 10mbps | NetworkChaos | action: bandwidth, bandwidth: "10mbps" |
| 8 | IO 延迟 100ms（50% 命中） | IOChaos | action: latency, delay: 100ms, percent: 50 |
| 9 | IO 错误码 5（20% 命中） | IOChaos | action: fault, errno: 5, percent: 20 |
| 10 | 磁盘填充 85% | IOChaos / attrOverride | percent: 85 |
| 11 | CPU 压力 80%（4 workers） | StressChaos | cpu.workers: 4, cpu.load: 80 |
| 12 | 内存压力 70% | StressChaos | memory.size: "70%" |
| 13 | Time offset +10m（鉴权链路） | TimeChaos | offset: +10m |
| 14 | Time offset -10m（租约/TTL） | TimeChaos | offset: -10m |
| 15 | 随机故障每 5min（6h） | Schedule + Random | strategy: random, duration: 6h |
| 16 | Storm：网络分区+磁盘延迟+PodKill（1h） | Workflow（Parallel） | 见 storm-combined.yaml |

### 7.2 物理机场景（Chaosd 服务模式）

| # | 故障名 | Chaosd 类型 | 参数 |
|---|---|---|---|
| 17 | 物理机进程 kill（OSD 进程） | process | process: rustfs-osd, signal: 9 |
| 18 | 物理机网络 DNS 故障（上游解析） | network | action: dns, dns-domain: "*" |
| 19 | 物理机关机演练（单机） | process / SSH shutdown | 需 manual_chaos: true 或 SSH 触发 |
| 20 | 72h Soak（混合负载 + 低频随机故障） | 多类混合 | strategy: random, duration: 72h |

> 第 19 项（关机）在 Chaosd HTTP API 中没有对应节点，需要配置 `manual_chaos: true` 由运维人员手动执行，或通过 SSH 脚本触发。

---

## 8. 场景一：16×1  /  4×4  直接操作

**对应配置：**
- `scenarios/matrix/kind-4x4-all-chaos.yaml`（K8s 模式）
- `scenarios/matrix/multi-ip-16x1-chaos.yaml`（K8s 模式，16 节点）
- `scenarios/matrix/multi-ip-16x1-physical-chaos.yaml`（物理机模式）

**执行目标：** 在基础拓扑下跑完所有故障类型，确认每项故障注入后系统都能自动恢复，且数据无损坏。

该场景使用 `strategy: deterministic`，按配置文件顺序依次注入，复现性好，适合 CI 回归测试。每个故障步骤持续 60s，注入后继续观测一个窗口再触发下一个。

**关键参数：**

```yaml
workload:
  clients: 10
  duration: 10min
  driver: minio_warp
```

对于物理机模式，设置 `manual_chaos: true`，测试套件在每个步骤前暂停并打印中英文操作指引，等待运维人员按回车确认后继续。

---

## 9. 场景二：128 线程压测下的各种故障

**对应配置：** `scenarios/matrix/multi-ip-16x1-chaos.yaml`（clients: 128）

**执行目标：** 在高并发下采集性能指标（P99 读写延迟、RPS、5xx 率），量化每种故障对吞吐量的影响程度。

该场景需要配置 Prometheus 才能采集 SLO 数据：

```yaml
observability:
  prometheus: http://10.0.10.5:9090
```

启用 `scenario_matrix` 后，测试套件自动依次执行 `topology_16x1_all_chaos` 和 `threads_128_all_chaos` 两个矩阵维度，结果分别记录在报告的各章节。

**SLO 停止条件（建议值）：**

| 指标 | 阈值 |
|---|---|
| 5xx 错误率 | < 20%（故障窗口）、< 1%（非故障窗口） |
| Read P99 | < 200ms（故障窗口） |
| Write P99 | < 500ms（故障窗口） |
| 恢复时间 | 故障清除后 30min 内回到基线 |

---

## 10. 场景三：扩容与退役压测

**对应配置：** `scenarios/matrix/physical-scale-retire.yaml` 和 `scenarios/matrix/kind-4x4-all-chaos.yaml`（lifecycle_actions 部分）

**执行目标：** 在混沌注入**进行中**触发 StatefulSet 扩容（K8s）或节点退役（物理机），验证扩缩容期间数据完整性和系统可用性。

### 10.1 K8s 扩容流程

测试套件通过 kube 客户端直接 Patch StatefulSet：

```yaml
lifecycle_actions:
  - name: scale-out-osd
    action: scale_out
    trigger: during_chaos      # 在故障注入期间触发
    statefulset: rustfs-osd
    replicas: 6
    collect_for: 5m            # 扩容后继续采集 5 分钟
  - name: retire-osd
    action: retire
    trigger: after_chaos       # 故障结束后退役
    statefulset: rustfs-osd
    replicas: 4
    collect_for: 10m
```

### 10.2 物理机退役流程

物理机模式下，退役节点通过 `node` 字段指定，实际操作（停止服务、数据迁移）通过 `manual_chaos` 引导运维人员完成，或通过 SSH 脚本自动触发：

```yaml
lifecycle_actions:
  - name: retire-node-a
    action: retire
    trigger: during_chaos
    node: 192.168.31.101
    collect_for: 10m
```

---

## 11. Storm 场景：并发风暴（1h）

**对应配置：** `scenarios/storm/storm-combined.yaml`

Storm 场景将多个故障打包为 Chaos Mesh `Workflow`（Parallel 模式），同时注入，模拟真实灾难事故的多故障叠加：

| 并发故障 | 持续时间 |
|---|---|
| OSD PodKill（随机一个） | 180s |
| Gateway 网络延迟 80ms ± 30ms | 180s |
| 元数据盘 IO 延迟 30ms（40% 命中） | 180s |
| OSD CPU 压力 70%（2 workers） | 180s |

Storm 策略使用 `strategy: storm`，测试套件将所有步骤提交为一个 Workflow CR 而不是逐步注入。

```bash
rustfs-chaos-suite --config scenarios/storm/storm-combined.yaml run --no-confirm
```

**此场景 5xx 阈值适当放宽（0.35），因为多故障并发期间系统的整体降级幅度更大。**

---

## 12. 数据一致性验证

验证分三个层次，可在 YAML 中分别启用：

### 12.1 对象哈希校验（object_hash）

每次成功 PUT 都向内存账本写入 `(key, sha256)`，Validate 阶段从账本随机抽取 `sample_size` 条记录，重新 GET 并比对 SHA-256。任何不匹配立即触发 `DataCorruption` 错误并中止运行。

### 12.2 元数据一致性（metadata）

LIST bucket 获取全量对象列表，与账本中的 key 集合做差集检查，发现缺失对象则标记 `metadata_ok = false`。

### 12.3 副本一致性（replica）

通过 K8s 管理接口采样目标 OSD，校验副本数量是否满足配置要求（K8s 模式专用，物理机场景建议设为 `false`）。

---

## 13. 报告与场景重放

### 13.1 报告文件

每次运行在 `reports/<场景名>_<run_id_prefix>/` 下生成：

| 文件 | 内容 |
|---|---|
| `REPORT.md` | 人可读：运行摘要、SLO 数据、故障时间线、一致性结论、错误日志摘要 |
| `run_summary.json` | 机器可读：所有原始数据，含 SLO 样本序列 |
| `timeline.json` | 事件时间线：阶段切换、故障注入/恢复、SLO 告警点 |

### 13.2 场景重放

每次运行将 seed、workload 驱动参数、矩阵配置等写入 `run_summary.json` 的 `replay_hint` 字段，重放时使用相同配置 + `--seed` 即可复现：

```bash
# 查看上次运行的 seed
cat reports/.../run_summary.json | jq '.replay_hint'

# 重放
rustfs-chaos-suite --config scenarios/... run --seed 20260313
```

---

## 14. 故障覆盖对照检查

| 需求项 | 实现状态 | 配置位置 |
|---|---|---|
| 单 OSD PodKill | ✅ | kind-4x4-all-chaos.yaml#osd-podkill-single |
| 双 OSD PodKill（重叠） | 需增加步骤 | – 补充 PodChaos mode:fixed value:"2" |
| MDS 重启风暴 | 需增加 Schedule 步骤 | – 补充 Schedule CRD |
| MON 失联 + 延迟 | 需增加步骤 | – 补充 NetworkChaos on mon |
| OSD 丢包 30% | ✅ | kind-4x4-all-chaos.yaml#osd-network-loss-30pct |
| OSD↔OSD 分区 | 需增加步骤 | – 补充 NetworkChaos action:partition |
| Gateway 带宽限制 | ✅ | storm-combined.yaml（delay 形式） |
| IO 延迟 100ms 50% | ✅ | storm-combined.yaml#storm-meta-io-latency |
| IO 错误码 5 | 需增加步骤 | – 补充 IOChaos action:fault |
| 磁盘填充 85% | 需增加步骤 | – 补充 IOChaos attrOverride / fill |
| CPU 压力 80% | ✅ | storm-combined.yaml#storm-osd-cpu-stress |
| 内存压力 70% | 需增加步骤 | – 补充 StressChaos memory |
| Time offset +10m | 需增加步骤 | – 补充 TimeChaos |
| Time offset -10m | 需增加步骤 | – 补充 TimeChaos |
| 随机故障 6h | 需增加场景 | – strategy: random + duration: 6h |
| Storm 1h | ✅ | storm-combined.yaml |
| 物理机进程 kill | ✅ | physical-scale-retire.yaml#physical-process-kill |
| 物理机 DNS 故障 | 需增加步骤 | – 补充 Chaosd network action:dns |
| 物理机关机演练 | 需 SSH/手动 | manual_chaos: true |
| 72h Soak | 需增加场景 | – strategy: random + duration: 72h + duration |

> 上表中「需增加步骤」的项可直接在现有 YAML 配置的 `chaos.steps` 数组中追加，无需修改代码。

---

## 15. 常见问题排查

**运行中突然中止，报告 verdict = Aborted：**
查看 `timeline.json` 中 `StopConditionHit` 事件，确认是 5xx 超阈值还是恢复超时。如果是测试环境网络抖动导致，可临时调高 `max_5xx_rate`。

**验证阶段发现对象哈希不匹配：**
报告会同时给出 `key` 和 `expected_sha256`，可用 `aws s3api get-object` 手动复现。如果是稳定复现的不匹配，说明存在真实的数据损坏，需要分析对应的故障时间窗口日志。

**物理机模式下 Chaosd 返回 404：**
chaosd 服务可能未启动，或攻击已自然到期被自动清理，404 在 `recover` 路径下被视为成功处理。

**种子相同但结果不同：**
`strategy: random` 的随机顺序由入参 seed 决定，结果一致。如果与上次差异大，检查配置文件的 `steps` 数组是否有增删——顺序变了会导致打乱后结果不同。

**Loki 查询失败导致报告无日志：**
日志采集失败不会中止当前混沌运行，Loki 报错仅以 warn 级别记录。检查 Loki 地址配置和网络连通性，修复后重新跑一次即可。
