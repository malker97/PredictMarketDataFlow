# Polymarket 重做 — SOL 调度交接（一页速览，可整段复制）

> 把项目交给 GPT-5.6 SOL 继续调度+执行时，复制本文件即可。详细背景见 `docs/PROJECT-STATUS.md`，详细协议见 `docs/ORCHESTRATION-HANDOFF.md`。

## 完整路径
- **仓库根**：`/Users/zhengmao/Documents/polymarket`
- **先读**：`docs/PROJECT-STATUS.md`（全局状态总账）→ `docs/ORCHESTRATION-HANDOFF.md`（工作协议）
- **任务卡**：`docs/tasks/T*.md`（每任务目标/验收/结果记录 = 溯源链）
- **分析报告**：`docs/hash-failure-analysis.md`、`docs/legacy-orderbook-audit.md`、`docs/marketdata-incident.md`、`docs/incident-regression-matrix.md`、`docs/redis-materialized-view-schema.md`
- **录制样本**：`data/recordings/smoke-20260724-crypto-hourly.jsonl`（gitignored，回归分析用）
- **VM soak**：`ssh zhengmao@192.168.50.110`，产物 `~/soak/`（`SOAK-VERDICT.txt` / `SOAK-MARKETDATA-PROOF.json` / `validation.jsonl` / `health-log.jsonl`）
- **AWS**：旧 `i-0fd812748598f001a` 已 terminated；钱包恢复副本在 completed encrypted snapshot
  `snap-001bc9e882e38e58d`。新 mirror 为 `i-09ec2838e7c2b69e5`（`52.209.114.170`），Dashboard
  `http://52.209.114.170:8765/` 仅 SG `/32` 可访问。

## 当前状态一句话
里程碑 1 数据层：proof-liveness 修复已以 source
`5a4fe0179b0bb895b0202da812e7f6f7241a5e66` 同步到 Proxmox VM 和 AWS Ireland。两地当前
14 markets / 28 assets、28/28 Synced，WS/discovery healthy/stable，DRIFT、CONTENT_MISMATCH、
non-resync true drift 均为 0；Dashboard/Redis 未随发布重启。VM 正式 T3.2c 从
`2026-07-31T10:31:13Z` 起、run `1785493873240-340265`，最早
`2026-08-01T10:31:13Z` 才可终验；当前滚动 `REVIEW` 仅表示 duration/latest-round strict gate
未满足，不是故障。AWS 唯一 REST transport failure 在约 124ms 后自动恢复，之后无增长或 429。
两地各删除一个符合策略的 closed managed epoch并由第二次 apply 证明幂等；删除不可恢复，
active/incomplete/legacy 未触碰。完整证据见 T3.5j 卡。

## 剩余任务队列（按序，一次一个）
1. **T3.2 干净 soak 跑满 24h** — 当前窗口继续跑；最早
   `2026-08-01T10:31:13Z` 完成，届时按下方完整标准终验。

另卡但不自动插队：**T1.4b** causal live apply/resync journal（bug #4，低优先，已 defer）、
**T1.3e** resync attempt ownership、**T2.3e** commit-after-verify arbitration、**T2.3l** REST
transport phase observability，以及 **T2.3m** lineage-root range scanner；当前 64 GiB cap 只解决
本轮容量门槛，不等于长期 proof I/O 已优化。这些任务均需用户另行决定是否激活。

（近期已完成：T3.1i `996f75d`、T2.3k `9054299`、T3.2e `2765a72`、T3.4d `51766c5`、
T3.1j `5a4fe01`、T3.5j 本提交。）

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
1. T3.2 当前干净 24h soak 跑满并按完整标准终验
（T3.5j 已完成 VM/AWS 同步；正式两地 latency 结论需另做 raw-event paired join；
T1.3e/T2.3e/T2.3m 是另卡 hardening，bug #4 已定界为 T1.4b 并 defer。）

铁律：
- 所有 cargo 命令加 --offline（sandbox 无 crates.io，依赖已预取）。
- 每个改代码任务验收全绿才提交：cargo build/test/clippy --all-targets -- -D warnings + cargo fmt --check。
- 一任务一 commit，更新对应任务卡的「结果记录」。
- 每个修复用 crates/pm-orderbook/examples/analyze_hash_failures.rs 回放
  data/recordings/smoke-20260724-crypto-hourly.jsonl 做前后数字对比。
- SSH 生产机、密钥、Redis FLUSHALL、terminate 实例等敏感操作先问用户。
- 发现超范围的真 bug 只报告另开卡，不顺手扩大改动。

验收总标准：窗口持续不少于 86,400 秒；raw DRIFT=0、CONTENT_MISMATCH=0、
non_resync_true_drift_count=0；最新动态 catalog round 全 assets raw-reconciled 且
content-resolved（EXACT 或有 lineage 证明的 REFERENCE_STALE）；marketdata/validator 进程和
部署身份连续，crypto/Redis/recorder 健康，daily-temperature 全程 inactive。VM 滚动证据在
`~/soak/SOAK-VERDICT.txt`、`SOAK-MARKETDATA-PROOF.json`、`validation.jsonl`、
`health-log.jsonl` 与仅在违规时出现的 `SOAK-CONTINUITY-BREACH.json`。
先告诉我你读完后对当前状态的理解和你打算先做哪个任务，再动手。
```
