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
里程碑 1 数据层：accepted `e6868ca` 已部署到 Proxmox 和 AWS Ireland。Proxmox 200 GiB 数据盘
迁移完成，正式 T3.2c 从 `2026-07-26T15:58:46Z` 起、run `1785081526180-227029`，最早
`2026-07-27T15:58:46Z` 才可终验；首 10 rounds / 260 validations 的 DRIFT、MISMATCH、source
error、non-resync drift 全 0。AWS T3.4 已完成快照恢复门槛、Terraform 重建、200 GiB 数据盘、
12 markets / 24 assets mirror 与 Dashboard 部署，AWS 独立 validator 10 rounds / 240 validations
部署门禁 PASS：verdict EXACT 51 / VIEW_STALE 182 / RACE_INCONCLUSIVE 7，content EXACT 222 /
NOT_COMPARABLE 18，rolling content-resolved 24/24，fault 计数全 0；这不表示每轮原生
`soak.pass=true`，也不替代 24h strict soak。两地 summary 显示 Ireland receive latency 明显
更低，但正式结论仍需 raw-event paired join，不能把独立 rolling window 当成逐事件比较。

## 剩余任务队列（按序，一次一个）
1. **T3.2 干净 soak 跑满 24h** — 当前窗口继续跑；最早
   `2026-07-27T15:58:46Z` 完成，终验见下方完整标准。
2. **T2.3h 长期 retention / disk guard** — 200 GiB 只解除当前窗口阻塞；按 9–14 GB/day 仍只有
   约 12–20 天，需要 restart-safe retention/epoch manifest 与磁盘水位告警。

另卡但不自动插队：**T1.4b** causal live apply/resync journal（bug #4，低优先，已 defer）
与 **T1.3e** resync attempt ownership hardening；后者当前 singleton + per-asset dedupe 下
不可达。两者均需用户另行决定是否激活。

（近期已完成：T2.3i `688eabc`、T2.3j `e6868ca`、T3.5g `db8ab21`、T3.5h `8ac4d73`、
T3.4 本提交。）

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
1. T3.2 干净 24h soak 跑满并按完整标准终验
2. T2.3h 长期 retention / disk guard
（T3.4 AWS 已部署；正式两地 latency 结论需另做 raw-event paired join；T1.3e 是另卡 hardening；
bug #4 已定界为 T1.4b 并 defer。）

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
