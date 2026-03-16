# RustFS 分布式 S3 存储暴力测试实施方案（K8s/K3s/物理机全覆盖）

> 目标：在 **Kubernetes / K3s / 物理机(Chaosd)** 三种环境下，以可复现、可审计、可回归的方式验证 RustFS 在极端故障下的可用性、一致性与恢复能力。

## 1. 文档依据与适用范围

### 1.1 依据文档（已通读并提炼）

- Chaos Mesh 中文文档入口与架构说明：`https://chaos-mesh.org/zh/docs/`

### 1.2 适用范围

- 系统级混沌测试（不包含单元测试）
- RustFS 服务角色（建议映射）：MON / MDS / OSD / Gateway(S3)
- 场景包含：
  - 单点故障
  - 相关联故障（网络+磁盘+进程）
  - 长稳（soak）与 chaos storm

---

## 2. 对 pre_points.md 的评审结论

### 2.1 合理且应保留的设计

`pre_points.md` 的总体框架是正确的，尤其以下点非常关键：

1. 控制面与验证面分离（Orchestrator/Chaos/Workload 与 Consistency Checker 分开）
2. 故障矩阵驱动测试（Node/Network/Disk/Metadata/Cluster）
3. 将一致性验证作为一等公民（对象哈希、元数据、副本一致性）
4. 以报告系统收敛结果，便于 CI Access Control
5. 引入 soak test 与 random chaos storm，符合工业级真实故障分布

### 2.2 需要补强的部分（本方案已补齐）

1. **准入门禁缺失**：需在每次注入前检查基线健康（副本数、写入成功率、延迟阈值）。
2. **停止条件缺失**：需定义强制停止条件（如错误率持续 > X、恢复超时）。
3. **观察窗口不足**：故障后需设固定恢复观察窗口，不可仅看注入期间。 
4. **物理机路径细化不足**：需明确 Chaosd 命令模式与服务模式的落地步骤。 
5. **可重复性不足**：随机场景需记录随机种子与事件序列（便于 replay）。
6. **风险分级不足**：KernelChaos/Host shutdown 必须分级并限制在隔离环境。

---

## 3. 测试目标与验收标准（SLO/SLA 视角）

### 3.1 核心目标

- 正确性：无 silent data corruption
- 可用性：故障期间业务可降级但不中断（允许部分 SLO 抖动）
- 恢复性：故障清除后系统自动恢复至 Healthy
- 可观测性：全链路指标、日志、事件可追溯

### 3.2 必达验收阈值（建议初始值，可按业务调参）

- 数据一致性：
  - 对象校验错误率 = 0
  - 元数据校验错误率 = 0
- 可用性：
  - 5xx 比例 < 1%（故障窗口内）
  - 非故障窗口 5xx 比例 < 0.1%
- 性能（P99）：
  - Read P99 < 200ms（故障窗口）
  - Write P99 < 500ms（故障窗口）
  - 恢复后 15 分钟内回归基线 ±20%
- 恢复：
  - 自动恢复开始时间 < 2 分钟
  - 集群恢复到 Healthy < 30 分钟

---

## 4. 环境与部署基线

### 4.1 三套环境

1. **K8s 标准集群**（推荐主测试环境）
2. **K3s 轻量集群**（边缘/轻量部署验证）
3. **物理机/VM 集群 + Chaosd**（主机级故障与系统资源层）

### 4.2 Chaos Mesh 安装规范

生产/正式测试使用 Helm 安装（不要用 quick install 脚本，它不支持精细配置）。

**K8s 标准集群（containerd）：**

```bash
helm repo add chaos-mesh https://charts.chaos-mesh.org
helm repo update
kubectl create ns chaos-testing

helm install chaos-mesh chaos-mesh/chaos-mesh \
  --namespace=chaos-testing \
  --version=2.8.1 \
  --set chaosDaemon.runtime=containerd \
  --set chaosDaemon.socketPath=/run/containerd/containerd.sock
```

**K3s 集群（socket 路径与标准 K8s 不同）：**

```bash
helm install chaos-mesh chaos-mesh/chaos-mesh \
  --namespace=chaos-testing \
  --version=2.8.1 \
  --set chaosDaemon.runtime=containerd \
  --set chaosDaemon.socketPath=/run/k3s/containerd/containerd.sock
```

**物理机 Chaosd（glibc ≥ 2.17，服务模式推荐）：**

```bash
# 下载并解压（以 v1.3.3 为例，与 Chaos Mesh 2.8.x 配套）
wget https://mirrors.chaos-mesh.org/chaosd-v1.3.3-linux-amd64.tar.gz
tar -xzf chaosd-v1.3.3-linux-amd64.tar.gz
cd chaosd-v1.3.3-linux-amd64

# 服务模式启动，默认监听 31767 端口
./chaosd server --port 31767 --log-level info &

# 验证
curl http://localhost:31767/api/attack  # 应返回 404 或空列表
```

注意：
- `chaos-controller-manager` 从 2.6.1 起默认启用 3 副本 leader-election，无需手动设 `replicaCount=1`。
- CentOS/RHEL 环境下 NetworkChaos 需确认内核模块 `kernel-modules-extra` 已安装（NET_SCH_NETEM）。
- KernelChaos 需要内核 ≥4.18、`CONFIG_BPF_KPROBE_OVERRIDE=y`，且 Helm 安装时加 `--set bpfki.create=true`；**默认不安装，按需启用**。
- `chaosctl` 已在 2.8.0 移除，不要作为新依赖引入。

### 4.3 可观测性最小集

- Prometheus：RustFS + K8s + Chaos 指标
- Loki/ELK：RustFS、Chaos Mesh、节点系统日志
- Tempo/Jaeger（可选）：关键路径追踪
- 统一时间源（NTP）：便于时间线对齐

---

## 5. 工作负载模型（必须同时运行）

### 5.1 对象负载（S3）

- 操作比：PUT 30% / GET 50% / DELETE 10% / LIST 5% / Multipart 5%
- 对象分布：1KB、4KB、64KB、1MB、8MB、64MB（二八原则：大量小对象 + 少量大对象）
- 并发档位：100 / 500 / 1000 clients

loadgen 工具建议用 s3bench（轻量）或 warp（结果更丰富）。启动示例：

```bash
# warp 混合负载（500 clients，2h）
warp mixed \
  --host s3.rustfs.local:9000 \
  --access-key minioadmin --secret-key minioadmin \
  --bucket rustfs-chaos-bench \
  --objects 100000 \
  --obj.size 64KiB \
  --concurrent 500 \
  --duration 2h \
  --json > workload-baseline.json
```

注意：每条 PUT 请求的 object key 与 sha256 需写入对账账本（`consistency_ledger.jsonl`），后续读回时校验。

### 5.2 元数据负载

- 高频目录与元数据操作：mkdir, stat, readdir, rename, chmod/chown（如支持）

### 5.3 混合模型

- 混合读写 + 元数据风暴 + 周期性大对象写入
- 故障注入期间保持持续负载，禁止“停负载注故障”的失真方式

---

## 6. 故障矩阵（覆盖清单）

| 类别 | K8s/K3s | 物理机(Chaosd) | 必测项 |
|---|---|---|---|
| Pod/进程 | PodChaos: pod-kill/pod-failure/container-kill | process kill/stop | OSD/MDS/MON/GW 逐角色 |
| 网络 | NetworkChaos: delay/loss/duplicate/corrupt/partition/bandwidth | network delay/loss/duplicate/corrupt/partition/dns/bandwidth/port | 单向与双向分区 |
| 磁盘 | IOChaos: latency/fault/attrOverride/mistake | disk read/write payload, fill | 磁盘打满+高延迟组合 |
| 资源压力 | StressChaos: cpu/memory | stress cpu/mem | 高负载下恢复能力 |
| 时间 | TimeChaos | clock offset | Token/签名/租约相关行为 |
| 主机 | （节点级可通过 Node 操作或 infra） | host shutdown | 多节点级联风险 |
| 内核（可选） | KernelChaos | N/A | 仅隔离环境 |

---

## 7. 执行流程（可直接照做）

### 7.1 单场景标准流程

每个场景必须走完下面 7 个阶段，任何阶段触发停止条件👇 就立即转入止损，**不得跳过恢复和验证阶段**：

1. **基线阶段（15～30min）**
   检查集群健康状态：副本数、写入成功率、指标延迟均在阈值内。任一项不达标则停止本轮实验。

2. **预热阶段（15min）**
   启动混合负载至目标 QPS 的 60%～80%，让系统进入稳定状态。

3. **注入阶段**
   用 `kubectl apply` 或 `chaosd attack` 注入场景 YAML，第一时间记录注入时刻到 `timeline.json`。

4. **运行阶段**
   保持全量并发序，每 10s 采集一次 SLO 样本，同时进行对象抽棄校验。

5. **恢复阶段**
   `kubectl delete` 或 `DELETE /api/attack/{uid}` 清除故障，记录清除时刻。

6. **验证阶段（至少 30min）**
   全量一致性校验 + 元数据校验 + 确认副本修复完成。

7. **归档阶段**
   欰存实验 CR、事件日志、指标快照、一致性报告，归入统一产物目录。

### 7.2 停止条件（硬性）

下列任一条达到，必须立即终止当前实验并执行止损流程（不是棚起来再试）：

- 数据校验错误 > 0（任何 silent corruption 零容忍）
- 故障清除后超过 30 分钟仍未恢复 Healthy
- 业务 5xx 比例连续 10 分钟超过 20%
- 控制面失联（无法清除故障）

---

## 8. 场景编排策略

### 8.1 Deterministic（回归必跑）

- 固定时间轴，固定参数，固定目标标签
- 用于 PR 门禁与版本对比

### 8.2 Random（日常巡检）

- 固定随机种子
- 每 5 分钟随机注入一类故障
- 记录 seed + event timeline

### 8.3 Storm（高压冲击）

- 同时注入 3~10 种故障
- 持续 1~4 小时
- 用于评估生存性与自动恢复上限

---

## 9. 关键场景包（首批 20 个）

1. 单 OSD PodKill（60s）
2. 双 OSD PodKill（重叠 30s）
3. MDS 重启风暴（每 3 分钟一次，持续 30 分钟）
4. MON 单点失联 + 网络延迟 200ms
5. OSD 网络丢包 30%（10min）
6. OSD <-> OSD 分区（单向 to）
7. Gateway 到 OSD 带宽限制 10mbps
8. IO 延迟 100ms（50% 命中）
9. IO 错误码 5（20% 命中）
10. 磁盘填充 85%
11. CPU 压力 80%（4 workers）
12. 内存压力 70%
13. Time offset +10m（鉴权链路验证）
14. Time offset -10m（租约/TTL 验证）
15. Random fault 每 5 分钟（6h）
16. Storm：网络分区+磁盘延迟+PodKill（1h）
17. 物理机进程 kill（OSD 进程）
18. 物理机网络 DNS 故障（上游解析）
19. 物理机关机演练（单机）
20. 72h Soak（混合负载 + 低频随机故障）

### 9.1 关键场景 YAML 示例

下面给出首批中 4 个最典型场景的可直接 apply 的 CR，其余场景按此格式扩展。

#### 场景 1：单 OSD PodKill

```yaml
apiVersion: chaos-mesh.org/v1alpha1
kind: PodChaos
metadata:
  name: osd-podkill-single
  namespace: chaos-testing
spec:
  action: pod-kill
  mode: one
  selector:
    namespaces:
      - rustfs
    labelSelectors:
      app.kubernetes.io/component: osd
  duration: 60s
```

#### 场景 5：OSD 网络丢包 30%（10min）

```yaml
apiVersion: chaos-mesh.org/v1alpha1
kind: NetworkChaos
metadata:
  name: osd-network-loss-30pct
  namespace: chaos-testing
spec:
  action: loss
  mode: all
  selector:
    namespaces:
      - rustfs
    labelSelectors:
      app.kubernetes.io/component: osd
  loss:
    loss: "30"
    correlation: "25"
  duration: 10m
```

#### 场景 8：IO 延迟 100ms（50% 命中）

```yaml
apiVersion: chaos-mesh.org/v1alpha1
kind: IOChaos
metadata:
  name: osd-io-latency-100ms
  namespace: chaos-testing
spec:
  action: latency
  mode: all
  selector:
    namespaces:
      - rustfs
    labelSelectors:
      app.kubernetes.io/component: osd
  volumePath: /data
  path: "**"
  delay: "100ms"
  percent: 50
  duration: 15m
```

#### 场景 16：Storm 组合（Workflow 并行：网络分区 + IO 延迟 + PodKill，持续 1h）

注意 Workflow 名称不超过 51 字符（含 namespace 前缀）。

```yaml
apiVersion: chaos-mesh.org/v1alpha1
kind: Workflow
metadata:
  name: rustfs-storm-v1
  namespace: chaos-testing
spec:
  entry: parallel-storm
  templates:
    - name: parallel-storm
      templateType: Parallel
      deadline: 1h
      children:
        - osd-net-partition
        - osd-io-delay
        - osd-pod-kill-loop

    - name: osd-net-partition
      templateType: NetworkChaos
      networkChaos:
        action: partition
        mode: all
        selector:
          namespaces: [rustfs]
          labelSelectors:
            app.kubernetes.io/component: osd
        direction: both
        duration: 1h

    - name: osd-io-delay
      templateType: IOChaos
      ioChaos:
        action: latency
        mode: all
        selector:
          namespaces: [rustfs]
          labelSelectors:
            app.kubernetes.io/component: osd
        volumePath: /data
        delay: "80ms"
        percent: 60
        duration: 1h

    - name: osd-pod-kill-loop
      templateType: Serial
      children:
        - osd-kill-once
        - wait-recover-5m

    - name: osd-kill-once
      templateType: PodChaos
      podChaos:
        action: pod-kill
        mode: one
        selector:
          namespaces: [rustfs]
          labelSelectors:
            app.kubernetes.io/component: osd
        duration: 30s

    - name: wait-recover-5m
      templateType: Suspend
      deadline: 5m
```

#### 场景 17：物理机 Chaosd 进程 Kill（服务模式）

```bash
# 注入（chaosd 已在目标节点以服务模式启动）
ATTACK_UID=$(curl -sX POST http://<node-ip>:31767/api/attack/process \
  -H "Content-Type: application/json" \
  -d '{"process":"rustfs-osd","signal":9}' | jq -r '.uid')

echo "attack uid: $ATTACK_UID"

# 等待观察窗口后手动恢复（或进程自动拉起后无需操作）
sleep 120
curl -sX DELETE http://<node-ip>:31767/api/attack/$ATTACK_UID
```

---

## 10. 一致性与数据完整性检查

每个场景的验证阶段必须运行下面三类校验。**对象级一定要定量校验，元数据和副本按汞抓报。**

### 10.1 对象级

写入时就记录账本，遇到 hash 不一致即确认为真实数据损坏（零容忍，触发熔断）。

- 写入记录：`object_id, version, sha256, size, written_at`（实时追加到 `consistency_ledger.jsonl`）
- 读回验证：`sha256(read_body) == expected_sha256`
- Multipart：分片哈希 + 合并后哈希双校验

### 10.2 元数据级

- 目录树遍历一致性
- 对象数量、大小聚合一致性
- rename/delete 后可见性与最终一致性窗口验证

### 10.3 副本级

- 抽样对比副本哈希
- 故障恢复后检查 re-replication 完成度

---

## 11. 报告与交付物规范

每次实验必须生成如下产物：

1. `scenario.yaml`（或 workflow yaml）
2. `timeline.json`（开始、注入、恢复、完成）
3. `k8s-events.log`
4. `chaos-events.log`
5. `metrics_snapshot/`（Prometheus 导出）
6. `consistency_report.json`
7. `final_report.md`

`final_report.md` 必含：

- 场景描述与参数
- 影响面
- 可用性/性能变化
- 恢复耗时
- 一致性结果
- 结论（PASS/FAIL）
- 根因与修复建议

---

## 12. 分阶段落地计划（建议）

### Phase 1（1~2 周）
- K8s + Helm + 8 个核心场景（Pod/Network/IO/Stress）
- 打通报告链路

### Phase 2（2~4 周）
- K3s 场景补齐
- Workflow 串并行 + StatusCheck
- 20 个场景全量跑通

### Phase 3（4~6 周）
- 物理机 Chaosd 全链路
- 72h soak + 24h storm
- 形成发布门禁（release blocker）

---

## 13. 风险与安全边界

几个必须说清楚的原则：

- KernelChaos、Host Shutdown 仅在隔离环境执行，不得直接在正式测试环境跑。
- 注入前确认故障 CR 有明确的 `duration` 或 `deadline`，永不注入没有完成时间的开放性故障。
- 每轮实验必须有对应的止损 Runbook，具体到人（无论手动还是自动化）。
- **Wind-down protocol**：Storm 场景压测期间，若系统已出现大面积异常，应先停止注入、等待已有故障清除并确认状态后，再决定是否继续，而不是继续堆加新故障。
- 所有 Chaosd `host shutdown` 执行前需确认目标机器可被远程恢复（如 IPMI / KVM 控制）。

---

## 14. 执行结论

`pre_points.md` 框架方向正确，具备工业级基础骨架。本方案在其基础上补齐了：准入门禁、停止条件（含定量阈值）、标准场景包（含可直接 apply 的 YAML）、Chaosd 操作路径，以及可观测性与报告规范。

三阶段落地节奏（见第 12 节）：先 K8s 打通 8 个核心场景，再 K3s + Workflow 补全 20 个，最后接入 Chaosd 并建立 CI 门禁。

执行模式方面，建议"手动探索 + Rust 自动化回归"并行推进。具体决策矩阵和 Rust 套件工程实现，见配套文档《RustFS Chaos 自动化测试套件设计文档（Rust）》。
