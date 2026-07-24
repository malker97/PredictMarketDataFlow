# Polymarket 重做 — 项目状态总账

> 活文档。每完成/发现一个任务就更新。最后更新：2026-07-24（里程碑 1 数据层收尾阶段）。

## 1. 背景与目标
从零重构 Polymarket 毫秒级套利的市场数据基础设施。旧系统（AWS Ireland `/data/projects/`，Python runtime + Rust executor + Redis）的根本问题：**没有做到真正的 mirror orderbook**——WS 事件写 Redis 再读回算信号，靠 30s/120s 轮询事后发现漂移，Redis 在热路径上，效率低；hash 从不校验；漂移从不自动修复。详见 `docs/legacy-orderbook-audit.md`（12 条缺陷 D01–D12）与 `docs/marketdata-incident.md`（executor 冻结根因）。

## 2. 架构（已确认）
- **热路径全 Rust**：权威 orderbook 在 daemon 进程内存（快照 + 增量 + hash 校验 + 自动 REST 重对齐 + dirty 状态机）。
- **Redis = 物化视图/分发层，不在热路径**。发布 top-of-book、预物化快照、健康 key，供 dashboard/分析/远端消费。发布走独立 task + coalesce，绝不阻塞 book 应用。
- **信号内联、executor 走本地 socket**：里程碑 2/3，本文档不含。
- **部署**：本地 Proxmox VM 开发/测试/soak；AWS Ireland 实盘（延迟优势）；两地 mirror 同一套栈。

## 3. 仓库结构
```
crates/
  pm-core/        共享类型：WS/REST 事件 serde、定点 Price/Size/LastTradePrice、JSONL 录制格式
  pm-orderbook/   单标的 book（BTreeMap）、hash 校验、SyncState 状态机、回放框架、examples/analyze_hash_failures.rs
  pm-marketdata/  daemon：discovery / ws / resync / redis / metrics / main.rs 组装 + config
  pm-validator/   独立旁路校验器（Redis 视图 vs REST /book 全量 diff + 三方 hash）
  pm-dashboard/   LAN-only 只读 inspection API + 嵌入式 mirror/REST 前端
docs/             设计文档、审计、事故、schema、本状态总账
docs/tasks/       每任务一张卡（目标/输入/交付/验收/结果记录）= 溯源链
infra/systemd/    pm-marketdata/pm-validator systemd 参考 unit + env example；infra/deploy.sh
reference/        旧代码只读参考（gitignored）
data/recordings/  真实录制 JSONL（gitignored）；smoke-20260724-crypto-hourly.jsonl 是主分析样本
```

## 4. 里程碑 1 范围与验收
只做**数据层**：mirror orderbook + Redis 物化视图 + 健康监控。信号/下单是 M2/M3。
**验收标准**：① 全部单测/回放测试通过；② 24h soak 非 resync 窗口真漂移 = 0，且最新
catalog round 的全部 assets 都有 raw 对账的 content-resolved（`EXACT` 或已证明的
`REFERENCE_STALE`）证据；③ MarketData 旧根因有回归测试覆盖；④ Redis 视图与 health key
正常；⑤ AWS 与本地 mirror 部署跑通。

## 5. 任务台账

### 已完成并提交（git 主线，每任务一 commit）
| 任务 | commit | 内容 |
|---|---|---|
| T0.1 | f895af2 | repo 骨架 |
| T1.1 | 868267f | pm-core 事件模型 + 定点 Price/Size |
| T1.2 | d8b4824 | pm-orderbook 单标的 book |
| T0.4 | 3ad4112 | 旧 orderbook 审计（D01–D12）|
| T0.3 | e63dff6 | MarketData 事故根因取证 |
| T1.3 | 780e705 | book hash 校验 + dirty 状态机 |
| T1.4 | 55bc199 | JSONL 录制格式 + 回放框架 |
| T2.1 | 80ad535 | Gamma 市场发现 |
| T2.2 | 5870830 | Market WS 客户端（fail-closed 重连）|
| T2.3 | 66a6e72 | REST resync worker + 统一录制 |
| T2.4 | 3a6335d | Redis 物化视图发布 |
| T2.5 | f5fe323 | 统一指标与健康 |
| T2.6 | bfde85a | daemon 组装 + systemd + 部署脚本 |
| T3.1 | 11bbda3 | pm-validator 旁路校验器 |
| T3.3 | 84450bc | 事故回归矩阵 |
| **冒烟/soak 发现的修复：** | | |
| T2.1b | d16ee3b | Gamma 分页超限修复（end_date 窗口）|
| T1.1c | b1ba026 | 生产 /book 空 last_trade_price 兼容 |
| T2.3b | 6772f36 | resync 耗尽后不放弃 dirty book（长退避重排）|
| T3.2a | 80a1583 | hash 失败根因分析（分析工具 + 报告）|
| T2.4b | c80e08b | 60s 心跳重发布（视图新鲜度）|
| T1.3b | aa63722 | **batch 末态 hash 校验**（回放失败 893→190，-78.7%）|
| T2.4c | 76b9fcb | top 键 TTL（退役市场墓碑自动过期）|
| T1.1d | 1ce34ed | 应用 last_trade_price（回放失败 190→67，ws_book 109→0）|
| T1.1e | f40d6db | 保留 last-trade wire spelling 与 Metrics v1 兼容性 |
| T1.3c | 3a25978 | resync recovery queue + hash cutoff + 事务 replay（回放失败 67→29）|
| T3.1b | b339808 | `[race,freshness]` 方向性 view-lag 归 `VIEW_STALE`；未来 REST fail closed |
| T1.3d | 2992422 | recovery control-event fences：迟到 REST/WS handoff + tick metadata proof |
| T3.1c | b7c38f3 | validator 拆分 exchange/publication freshness；兼容旧单阈值配置 |
| T2.1c | e132e2a | crypto-hourly 可配置 symbol allowlist（部署收窄 BTC/ETH）|
| T2.4d | 9e24e09 | source-scoped Redis catalog（当前 market/slug/outcome 权威清单）|
| T3.5 | 870857f | validator inspection + 动态 catalog assets + LAN dashboard |
| T1.3f | 1ee7a6a | proof-carrying 旧 REST replay；continuity-gap proof invalidation |
| T3.1d | 10de209 | stale-independent 内容比较；strict catalog/raw round coverage |
| T2.3c | 4b0dfbe | periodic REST audit；WS hash lineage；generation-gated 主动恢复 |
| T3.5a | ecc561f | dashboard 双侧 trust gate；canonical depth；catalog/selection 竞态修复 |
| T3.2d | eadfd9e | soak 绑定 marketdata process/release continuity；daily journal 永久 breach latch |
| T1.3g | c6a6dac | resync equal-cutoff 保留 proof-carrying WS lineage；REST prefix 不再误判 DRIFT |
| T3.5b | 8bad2f8 | dashboard 临近到期快刷、结束时间排序、per-asset REST single-flight |
| T3.5c | 95ff283 | VM dashboard-only 发布、真实浏览器与 10-round continuity 验收 |
| T3.5d | 4937a51 | dashboard 近到期 10ms 前端轮询试验（服务端 cache 仍为 500ms）|
| T1.3h | 本提交 | 5 秒 intra-batch prefix proof、schema v2 fail-closed consumer |

### 进行中 / 下一步
- **T3.2c 旧窗口已失效**：从 `2026-07-24T17:36:56Z` 开始的 T1.3g strict 窗口后来累计
  `DRIFT=2`、`CONTENT_MISMATCH=2`、`non_resync_true_drift_count=2`，不能在原起点继续计为
  24h PASS。19:15 UTC 事件是旧 WS session 的真实 stale mirror，T2.3c 两次确认、重连和 full
  dump 修复正确；21:58 UTC 事件是 REST 命中同一 WS batch 未单独广告的短时 prefix，属于证明
  缺口。两起事件的 byte-level RCA 与第二起修复记录在 T1.3h 卡。
- **待确认发布**：T1.3h 本地完整门禁和回放已通过，但 schema 从 v1 升到 v2，禁止只滚动一个
  组件。获得用户明确确认后，按“先停旧 validator/dashboard → 切换 v2 marketdata → 确认 v2
  catalog/top/snapshot → 启动 v2 validator/dashboard”的完整流程发布，同时把 T3.5d 10ms
  dashboard 作为 canary；随后建立全新的 strict 24h soak 起点。当前 VM 服务未因本次 RCA/
  本地修复重启。

### 已定界、暂缓（不阻塞 M1）
- **T1.4b / 观测缺口 bug #4**：raw JSONL v1 缺 causal live apply/resync journal，无法把
  live 计数映射回物理行。2026-07-24 复核确认不能兼容地向封闭 v1 塞 journal kind，已按
  “低优先、可延后”裁决 defer。卡：`docs/tasks/T1.4b-live-apply-resync-journal.md`。
- **T1.3e**（T1.3d 审查发现，另卡 hardening）：为 resync attempt 加
  generation/owner token，防止未来多 worker/API caller 下的 ABA；当前 daemon 单 worker +
  per-asset dedupe 约束下不可达。按“超范围另开卡”规则不自动插入原授权队列，需另行决定。
  卡：`docs/tasks/T1.3e-resync-attempt-ownership.md`。
- **T2.2b daily-temperature capacity**：3,366 assets 现场出现 reconnect/reset、数十至数百秒
  receive lag 与大量 Redis channel full，需独立阶梯负载/分片设计；不混入 BTC/ETH soak。
  卡：`docs/tasks/T2.2b-daily-temperature-capacity.md`。

### 待做（Claude/人工，涉及生产机/延迟）
- **T3.2**：T1.3h 完整发布后重开干净 BTC/ETH 窗口，跑满 24h 并执行独立终验（见 §6）。
- **T3.4**：新 Terraform 重建干净 AWS 实例（旧实例已 stopped），部署新栈，两地 WS 延迟对比。

## 6. 环境与 soak 现状
- **Proxmox VM**：`ssh zhengmao@192.168.50.110`（Ubuntu，2C/3G，sudo 免密，Rust 工具链 + Redis 已装）。VM 上原生构建（本机 macOS ARM 与 VM x86_64 异构，`infra/deploy.sh` 的 rsync 二进制只适用同架构；跨架构走 VM 本地 `cargo build --release`）。
- **soak v4（已失效，服务仍运行供观测）**：T1.3g commit `c6a6dac` 的 VM-native release 为
  `/home/zhengmao/releases/polymarket-20260724T170151Z-t13g`，manifest SHA256
  `3b734e8d6adc8eb3d732555c01e41d0a2d8d14aaefdc05582575050545cb32b9`。旧失败窗口完整归档到
  `~/soak/pre-t13g-20260724T170806Z/`；未清 Redis，daily-temperature 全程 inactive。动态
  catalog 在切换时为 12 markets / 24 assets，crypto/validator/dashboard 与 health/verdict
  timers 均 active，dashboard 为 `http://192.168.50.110:8080`。该窗口后来累计两次非 resync
  DRIFT，不能继续作为 24h 验收窗口；RCA 期间没有重启 marketdata/validator/dashboard/Redis。
- **T3.5b/T3.5c dashboard-only release**：T3.5b commit `8bad2f8` 在 VM fresh source/target
  原生构建，独立 release 为
  `/home/zhengmao/releases/polymarket-20260724T183600Z-t35b-dashboard`，manifest SHA256
  `add7f3d26d05f937854dbad5de7120cef159d63a887f36c7177ab2090fcae15d`。18:41:13Z 只切换
  `pm-dashboard`，当前 PID 64287 / InvocationID `20900ea8009b425ab875c36443a56ca5`，live/proc
  binary SHA256 均为 `947bebe83920a727b82ed2919d194954ad3a5ca6cf261ec16386b298fcf55545`，comparison
  cache=500ms。marketdata/validator/timers/Redis 未重启，proof checksum 不变、breach absent；
  浏览器近档实测约 600ms、普通档约 2.1s，排序/trust/depth/outcome 切换全绿。详见
  `docs/tasks/T3.5c-dashboard-priority-refresh-deploy.md`。
- **T3.5d 10ms trial（仅本地）**：commit `4937a51` 只把近到期前端 recursive timer 改为
  settle 后 10ms；服务端 comparison cache 仍为 500ms，因此这不是 10ms REST freshness。由于
  发布前基线发现上述两次 DRIFT，为避免高频请求污染 RCA，尚未部署；VM 仍运行 T3.5b 500ms
  dashboard。
- **T1.3g warmup**：归档于 `~/soak/warmup-t13g-20260724T173432Z/`，43 个完整 round / 1,032
  validations，raw `DRIFT=0`、`CONTENT_MISMATCH=0`、non-resync drift=0，所有 assets 都至少
  content-resolved 一次。高更新频率下没有单轮 24/24 resolved（最高 22/24），因此它只作为
  rolling/final verdict 条件，不作为起跑前置；最终 24h 验收仍不放宽。warmup 中一次 WS 重连/
  resync 波段在正式 START 前已恢复 24/24 Synced；正式 metrics baseline 冻结 `disconnects=1`，
  后续只计算窗口增量，recorder/Redis/recording failure baseline 全为 0。
- **最近一次正式窗口（已失效）**：起点 `2026-07-24T17:36:56Z`，validator run
  `1784914616393-57244`；marketdata PID 48788 / InvocationID
  `fa5cc5e363d642fbbe6e82d43e5011f3` / `NRestarts=0`。continuity proof 为
  `~/soak/SOAK-MARKETDATA-PROOF.json`（mode `0444`，SHA256
  `e9309833ffa0843aedae4c5e442b1f35cf42f714772c7df1b8f941ae7ad123af`），journal backfill 至
  `2026-07-24T17:37:58Z`，daily entries=0；health 三项 continuity checks 全 true、breach absent。
  T3.5c 切换后的首 rounds 130–139 曾为 raw DRIFT/MISMATCH/non-resync drift 全 0，但后续在
  19:15 UTC 与 21:58 UTC 各出现一次 DRIFT，累计核心计数变成 2，原最早完成时间随之作废。
  下一次完整发布后必须重新生成 START/RUN/proof/baseline，并从新起点计算 86,400 秒。
- **旧 soak v3**（2026-07-24 03:51 UTC 起，部署前窗口）：systemd 同时运行
  `crypto-hourly` / `daily-temperature`，validator 扫描所有 top key。部署切换后归档，不再作为
  新 24h crypto-only 窗口。
- **自监控产物**：`~/soak/SOAK-START.txt` + `SOAK-RUN-ID.txt`（正式窗口/validator 绑定）、
  `SOAK-MARKETDATA-PROOF.json`（marketdata process/release/journal continuity）、
  `SOAK-METRICS-BASELINE.json`（正式起点前累计指标基线）、
  `SOAK-EARLIEST-COMPLETION.txt`（最早 86,400 秒完成时间）、
  `SOAK-CONTINUITY-BREACH.json`（仅在违规时原子创建并永久锁存）、`SOAK-VERDICT.txt`（滚动
  裁决）、`validation.jsonl`（每轮每 asset 判定）、`health-log.jsonl`。修复前基线归档在
  `~/soak/baseline-pre-fixes/`。
- **切换前最后读数（约 07:00 UTC）**：90,160 records；EXACT 1,190、VIEW_DIRTY 23,261、
  VIEW_STALE 64,493、RACE 670、UNAVAILABLE 10、raw DRIFT 298，但外部核心口径仍为
  `non_resync_true_drift_count = 0`。大量 VIEW_STALE/脏状态主要来自过载 temperature source，
  因此新窗口只运行 BTC/ETH，并由 catalog 明确资产集合。
- **AWS**：旧实例 `i-0fd812748598f001a`（eu-west-1）已 **stopped**（保留 EBS）。⚠️ `/etc/polymarket-executor.env` 的钱包私钥仅存于该 EBS，terminate 前需确认另有备份。SSH 恢复方式见记忆库。
- **旧 executor 真相**：旧笔记称已冻结，实测一直在跑（exec_enabled=true，1470 posted / 250 error），已停机。建议用户核对 Polymarket 账户实际成交/余额。

## 7. 已知未决问题
1. **T1.3e resync attempt ownership**：T1.3d 当前依赖 singleton worker + asset dedupe；若
   未来开放第二个 caller，需要 generation/token 防止旧 attempt ABA。已另卡。
2. **T1.4b / bug #4 观测缺口**：JSONL v1 无 causal live apply/resync journal，已定界并
   defer 出 M1；未来必须走 v2 或独立 versioned companion journal，不能改写 v1 契约。
3. **残余 hash 失配**：同一 25,000 行录制在 T1.3f 后为 34（其中 3 次 REST 自验失败、2 次
   旧 snapshot replay proof 失败由新路径显式观察并继续 fail closed）；price-change 20、REST
   snapshot 14、WS snapshot 0。JSONL v1 不含 live attempt/apply journal，剩余项不能全部映射回
   生产 in-flight 区间。
4. **daily-temperature 容量**：现场 3,366 assets 已超过当前稳定运行能力；T2.2b 已另卡，
   在独立容量设计完成前保持停止。

## 8. 后续里程碑（不在 M1）
- M2：信号引擎内联（crypto-hourly `YES+NO ask<1` 套利；temperature `ask≥0.9` FAK 1USD）+ alert 分发。事故回归矩阵 6 条"架构性消除"项需在此回访。
- M3：新 executor（Rust，本地 socket）+ 确认 MarketData 根因修复后解冻实盘。
- 待定：长期存储定型；2026-06-11/12 Polymarket 报告异常邮件跟进。
