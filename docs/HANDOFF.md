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
里程碑 1 数据层：24 任务已完成提交（每任务一 commit，HEAD=`953d347`，working tree 干净），干净 soak v3 早期 `non_resync_true_drift_count = 0`（验收核心指标），回放 hash 失败已从 893 压到 67。剩余：T1.3c（resync buffer）→ 校验器分类夹缝小改 → 24h soak 跑满 → AWS 部署对比。

## 剩余任务队列（按序，一次一个）
1. **T1.3c** — resync 期间 delta buffer + watermark（bug #2）。卡 `docs/tasks/T1.3c-resync-delta-buffer.md`。**下一个该做的。** 回放残余 67 失败主要在此领域。
2. **校验器 [5s,8s] 分类夹缝**（小改，未建卡）— validator freshness 设 = race-window，或让 `[race,freshness]` 带内容差异归 VIEW_STALE 而非 DRIFT。目标：原始 DRIFT 也归 0。见 PROJECT-STATUS §7.1。
3. **bug #4 观测缺口**（低优先，可延后）— JSONL v1 加 live apply/resync journal。
4. **T3.2 干净 soak 跑满 24h** — VM 自监控中。验收 `non_resync_true_drift_count == 0`。
5. **T3.4 AWS 部署 + 两地延迟对比** — 新 Terraform 重建实例，部署，对比 WS 延迟。

（T1.1d 已完成，commit 1ce34ed：last_trade_price，回放失败 190→67、ws_book 109→0。）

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
1. T1.3c（resync delta buffer + watermark）— 下一个该做的
2. 校验器 [5s,8s] 分类夹缝清理
3. bug #4 观测缺口（低优先，可延后）
（T1.1d 已完成 commit 1ce34ed，无需再做。）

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
