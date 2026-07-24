# Polymarket 重做 — SOL 调度交接（一页速览，可整段复制）

> 把项目交给 GPT-5.6 SOL 继续调度+执行时，复制本文件即可。详细背景见 `docs/PROJECT-STATUS.md`，详细协议见 `docs/ORCHESTRATION-HANDOFF.md`。

## 完整路径
- **仓库根**：`/Users/zhengmao/Documents/polymarket`
- **先读**：`docs/PROJECT-STATUS.md`（全局状态总账）→ `docs/ORCHESTRATION-HANDOFF.md`（工作协议）
- **任务卡**：`docs/tasks/T*.md`（每任务目标/验收/结果记录 = 溯源链）
- **分析报告**：`docs/hash-failure-analysis.md`、`docs/legacy-orderbook-audit.md`、`docs/marketdata-incident.md`、`docs/incident-regression-matrix.md`、`docs/redis-materialized-view-schema.md`
- **录制样本**：`data/recordings/smoke-20260724-crypto-hourly.jsonl`（gitignored，回归分析用）
- **VM soak**：`ssh zhengmao@192.168.50.110`，产物 `~/soak/`（`SOAK-VERDICT.txt` 滚动裁决 / `validation.jsonl` / `health-log.jsonl`）
- **AWS**：旧实例 `i-0fd812748598f001a`（eu-west-1）已 stopped；钱包私钥仅存该 EBS，terminate 前需确认备份。

## 当前状态一句话
里程碑 1 数据层：T1.3d 与 T3.1c 已分别提交为 `2992422` / `b7c38f3`；全仓 172 tests
全绿，录制回放 hash 失败保持 29。干净 soak v3 早期外部裁决口径
`non_resync_true_drift_count = 0`，但 T3.1b/T1.3d/T3.1c 尚未部署。原授权队列剩余：
24h soak → AWS 部署对比；低优先观测补全已定界为 T1.4b 并 defer 出 M1。

## 剩余任务队列（按序，一次一个）
1. **T3.2 干净 soak 跑满 24h** — 需先获准 SSH，迁移 VM split freshness，并从新切换点重开 24h 窗口。验收 `non_resync_true_drift_count == 0`。
2. **T3.4 AWS 部署 + 两地延迟对比** — 新 Terraform 重建实例，部署，对比 WS 延迟。

另卡但不自动插队：**T1.4b** causal live apply/resync journal（bug #4，低优先，已 defer）
与 **T1.3e** resync attempt ownership hardening；后者当前 singleton + per-asset dedupe 下
不可达。两者均需用户另行决定是否激活。

（已完成：T1.1d `1ce34ed`、T1.1e `f40d6db`、T1.3c `3a25978`、T3.1b `b339808`、
T1.3d `2992422`、T3.1c `b7c38f3`。）

## 铁律
- 所有 cargo 命令加 `--offline`（sandbox 无 crates.io，依赖已预取）。
- 每个改代码任务验收全绿才提交：`cargo build/test/clippy --all-targets -- -D warnings` + `cargo fmt --check`。
- 一任务一 commit；更新对应任务卡「结果记录」。
- 每个修复用 `crates/pm-orderbook/examples/analyze_hash_failures.rs` 回放录制做**前后数字对比**。
- 价格/数量禁用 f64，用 pm-core 定点类型（hash 依赖原始小数拼写）。
- `price_change[].hash` 是 `(market,timestamp)` batch 末态完整 summary hash，非每事件中间态（见 T1.3b）。
- Redis 只做物化视图永不进热路径；消费者按 schema fail-closed 读。
- SSH 生产机 / 密钥 / Redis FLUSHALL / terminate 实例 → 先问用户。
- 发现超范围真 bug → 只报告另开卡，不顺手扩大改动。

---

## 交给 SOL 的提示词（在仓库根 `codex --model gpt-5.6-sol` 启动后整段粘贴）

```
你接手 Polymarket 市场数据重做项目（里程碑 1 数据层收尾）的调度与执行。

第一步：完整阅读 docs/PROJECT-STATUS.md 和 docs/ORCHESTRATION-HANDOFF.md，
掌握架构、已完成任务台账、剩余队列、工作协议与环境约束。

然后按 ORCHESTRATION-HANDOFF.md 的「剩余任务队列」逐个推进（一次一个，做完提交再下一个）：
1. T3.2 干净 24h soak（SSH/重启前先向用户申请许可）
2. T3.4 AWS 部署与两地延迟对比（生产机操作前先向用户申请许可）
（T1.1d/T1.1e/T1.3c/T3.1b/T1.3d/T3.1c 已提交，无需再做；T1.3e 是另卡
hardening；bug #4 已定界为 T1.4b 并 defer。两者不自动扩入本轮。）

铁律：
- 所有 cargo 命令加 --offline（sandbox 无 crates.io，依赖已预取）。
- 每个改代码任务验收全绿才提交：cargo build/test/clippy --all-targets -- -D warnings + cargo fmt --check。
- 一任务一 commit，更新对应任务卡的「结果记录」。
- 每个修复用 crates/pm-orderbook/examples/analyze_hash_failures.rs 回放
  data/recordings/smoke-20260724-crypto-hourly.jsonl 做前后数字对比。
- SSH 生产机、密钥、Redis FLUSHALL、terminate 实例等敏感操作先问用户。
- 发现超范围的真 bug 只报告另开卡，不顺手扩大改动。

验收总标准：24h soak 的 non_resync_true_drift_count == 0（VM 自监控在 ~/soak/SOAK-VERDICT.txt）。
先告诉我你读完后对当前状态的理解和你打算先做哪个任务，再动手。
```
