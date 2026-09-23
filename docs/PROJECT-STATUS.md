# Polymarket 重做 — 项目状态总账

> 活文档。当前更新：2026-09-23 UTC。六项审查修复及发布工具已部署VM94f4990；537项Rust/42项工具、真实Redis及源提交CI通过。固定run1790113498083-1358257完成14401.935秒单调四小时观察，但严格终验失败：486轮/11664次检查，1 DRIFT/1 UNRESOLVED、最大连续Dirty4轮，冻结末轮15/24、单次实时catalog16/24内容解决。身份/连续性/SHA与资源检查正常，真实reconciliation为0；heartbeat已删除，不自动重开或部署AWS，不是24h/M1 PASS。见[当前交接](HANDOFF.md)、[T3.5q](tasks/T3.5q-vm-four-hour-canary.md)、[T3.5r](tasks/T3.5r-vm-four-hour-final-assessment.md)。以下旧日期结论保留为历史。

## 0. 历史维护状态（2026-09-08）

2026-09-09新增：[T3.5p](tasks/T3.5p-natural-rollover-closeout.md)核验AWS epoch3 flush/closed→epoch4接管；源版本仍4d1ec60、Redis/dashboard未重启。AWS原validator进入30h软限时排空，2PENDING；VM原validator1PENDING，原MD16:10:08轮转仍待验。尚无FINAL/SEALED整体完成结论。观测只追踪原批次收尾，不能把自然重启或后继run当正式24h起跑。以下20:57核验保留为历史。

**最新：VM8ab18cf、AWS4d1ec60当前3个候选均UNRESOLVED（2个缺原始locator，AWS另1个经过722次预检后12h超时，扫描0）。正式24h起跑条件未满足；20:57末轮内容覆盖VM18/24、AWS21/24。498项测试通过不能替代实盘严格验收。每小时heartbeat仅观察失败证据/自然收尾；用户已授权修复验收后直接启动，无需重复确认。详见HANDOFF、T3.5n和[T3.5o](tasks/T3.5o-formal-window-readiness.md)。以下为历史记录。**


见[当前交接](HANDOFF.md)、[维护记录](maintenance-20260908.md)与[T3.5l](tasks/T3.5l-recovery-contract-dual-host-rollout.md)。491项Mac/Linux测试、真实Redis与回放通过，修复已部署；VM新run1788852241742-1221662却在真实WS断线后出现持续Dirty，**该窗口未通过**。AWS新程序保持未绑定warmup，跨时间戳quiet差异尚无严格内容覆盖。保留全部失败validator证据与75%自动清理，不放宽门槛、不能用等待消除历史失败；正研究已录制的新session可验证恢复路径。

### 2026-09-06 历史部署记录

应用运行 release `41aa691`（四个Linux ELF沿用已验39a4a67相同Rust树/SHA），collector只读工具
已独立升级至 `200dde3`，其自身SHA被写入采集manifest。两机服务均运行，Redis原PID保持、
bgsave恢复ok；未执行APT/reboot、未启动daily-temperature或交易程序。

| 主机 | Root / Data | MD PID / Invocation | 正式validator run / START UTC |
|---|---|---|---|
| VM 192.168.50.110 | 40% / 71% | 1173221 / 1613375098494d7eb1be112575b14fc8 | 1788730005815-1174287 / 2026-09-06T21:26:45Z |
| AWS 52.209.114.170 | 49% / 65% | 1107320 / 418c77fe6573468db28ffa6bf9473ed0 | 1788730604030-1108995 / 2026-09-06T21:36:44Z |

- `pm-storage.timer`每五分钟运行，75%触发、实测清至70%，失败/保护空间不足明确非零。
  旧native retention timer停用，controller串行调用它；closed和sealed archive最近24h受保护。
- validator输出已bind至/data，30h soft limit等既有proof排空后FINAL/自动restart；独立root
  archive oneshot解决服务namespace跨bind的EXDEV。主validator的两个reference路径保持ro。
  native journald/rsyslog已设上限与hourly轮转，避免根盘继续累积巨型summary。
- Mac/Linux四门禁均473 passed / 0 failed / 1既有ignored benchmark；真实Redis1/1、外围
  脚本/Node11/Python8、固定回放39912/34/3822/0通过。未新增依赖。
- VM warmup13round/312checks、AWS21round/504checks通过，DRIFT/UNAVAILABLE0。
  VM实测正常MD epoch1 closed(140,412,476B)→epoch2；validator临时1秒soft limit的自动
  FINAL→归档→新run通过后恢复108000秒。测试run均独立归档，不混入正式窗口。
- VM正式collector已完整封存：61round/1464checks raw audit PASS、24/24 comparison PASS、
  无未恢复VIEW_DIRTY；曾失败的早期快照也保留。VM continuity/proof/baseline已绑定，health/
  verdict timers恢复。AWS正式45round/1080checks时DRIFT/UNAVAILABLE0，但两只quiet ETH
  token固定REST落后WS2ms、深度差15.09，正式覆盖保持REVIEW，未重置run或降低门禁。

**M1/24h未宣称通过。** 最早满24h：VM 2026-09-07T21:26:45Z，AWS 21:36:44Z。
Codex heartbeat `polymarket-24h`每小时只读复核；状态未变保持安静，有实质变化、失败或完成
再提醒。MD invocation变化立即作废原窗口；零candidate不能代替真实proof命中。
Quiet coverage见[T3.1l](tasks/T3.1l-quiet-reference-coverage.md)，reboot debt继续独立维护。

以下July身份/状态均保留为历史快照，不代表当前运行。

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
| T1.3h | 023b2cd | 5 秒 intra-batch prefix proof、schema v2 fail-closed consumer |
| T3.5e | a3aa43b | T1.3h/T3.5d VM 协调发布、10ms canary 与 strict soak 重开 |
| T2.3d | 4e1e48e | ambiguous resync 整轮耗尽后 generation-gated fresh-session reconnect |
| T3.5f | b26d8a7 | T2.3d VM data-plane 发布、warmup 与 strict soak 重开 |
| T2.3f | 2593609 | verified REST 后 buffered replay hash mismatch 的有界 fresh-session escalation |
| T2.3g | a0d3bdb | 四类 cause 统一 target-scoped fresh snapshot；RecoveryToken 双重 CAS；移除自动全局 reconnect |
| T1.4c | 94170aa | raw sidecar + lock-ordered causal journal + per-asset evidence/source gate（T3.1e-B 前置）|
| T3.1e | 680469f | append-only reference-fork reconciliation + ingress/filesystem proof + fail-closed soak acceptance v2 |
| T2.3i | 688eabc | market+generation+RecoveryToken versioned resync coalescing；active/delayed supersession 与 no-spin drain |
| T2.3j | e6868ca | same-incarnation admission liveness；保留 completion exact-CAS 与跨 lineage fail-closed |
| T3.5g | db8ab21 | T3.1e/T2.3i/T2.3j VM 原生构建、rejected-canary 归档与 10-round 短验收 |
| T3.5h | 8ac4d73 | 200 GiB 数据盘迁移、accepted release 重启与 strict 24h soak 起跑 |
| T3.4 | 58e857a | AWS Ireland 安全快照/恢复演练、Terraform 重建、200 GiB 数据盘与 mirror 部署验收 |
| T3.1f | ec468d5 | validator catalog Redis 断链后 lazy reconnect |
| T3.1g | 382ae14 | reference-fork negative preflight、退避与昂贵扫描预算 |
| T3.4a | ae07db9 | AWS package maintenance protected-service policy 与显式维护流程 |
| T3.1h | cd320b3 | reference-fork replay mismatch 精确阶段原因 |
| T2.3h | c9b4433 | restart-safe recording epochs、manifest、bounded retention 与 disk guard |
| T3.4b | 0585096 | AWS maintenance oneshot status runtime preservation |
| T3.4c | 315575d | AWS append-only validator run-scoped fail-closed collector |
| T3.5i | cd80bad | T3.1f/g/h + T2.3h 双环境发布、AWS maintenance/helper 与新 VM strict soak |
| T3.1i | 996f75d | asset 退役后 immutable proof archive、autonomous retry、G1/G2 liveness 与 64 GiB scan cap |
| T2.3k | 9054299 | rejected fresh-session snapshot 后为当前 generation 重排单 asset resync |
| T3.2e | 2765a72 | VM soak validator 与 planned marketdata rollover 解耦 |
| T3.4d | 51766c5 | VM soak service package-maintenance protection 与显式 profile |
| T2.3m | 038371f | lineage-root range scanning 容量设计卡（实现待排期）|
| T3.1j | 5a4fe01 | expired authorized prefix 的 schema-v4 独立事后分类 |
| T3.5j | 本提交 | 上述 proof-liveness 修复双环境发布、证据归档与新 VM strict soak |
| T4.1 | 本提交 | BTC/ETH binary best-ask 历史效率分析；VM/AWS frozen/closed 录制双环境复核 |

### 进行中 / 下一步
- **T4.1 已完成，当前 retained 样本未发现 binary ask-sum `< 1`**：新增 fixed-point、同一
  `price_change` event 原子双边 analyzer；local smoke 21,943、VM 38,480,754、AWS 23,069,802
  个 atomic pair observations 的 `<1` 与 episode 均为 0，两地全局最小 sum 都是 1.001。因此
  持续时间是 N/A（没有 episode），不是 0 微秒。VM/AWS 分别纳入 112/68 个 frozen 或 managed
  closed raw files，active/deleted epoch 排除，纳入 raw 文件 identity/SHA 与服务 continuity 全通过；managed
  子集 raw candidate 为 0，故 strict-causal candidate 子集也为 0。范围仅为已保留 BTC/ETH hourly
  原子 event，存在 retained gap，不能外推为全站/全时段或成交可行性。完整结果见
  `docs/binary-ask-efficiency-analysis.md` 与
  `docs/tasks/T4.1-binary-ask-efficiency-analysis.md`。
- **T3.5j 已完成双环境同步，新的 T3.2c strict 窗口正在运行**：VM/AWS 均已部署精确
  source `5a4fe0179b0bb895b0202da812e7f6f7241a5e66`，包含 T3.1i、T2.3k、T3.2e、T3.4d、
  64 GiB effective scan cap 与 T3.1j schema v4。两地当前均为 28/28 Synced，WS/discovery
  healthy/stable，DRIFT/MISMATCH/non-resync true drift 为 0，Dashboard/Redis 未重启。VM formal
  START `2026-07-31T10:31:13Z`、RUN `1785493873240-340265`，最早完成
  `2026-08-01T10:31:13Z`；当前只可称短门禁通过，不能提前称 24h PASS。完整 RCA、release、
  retention 删除与 sealed evidence 见 `docs/tasks/T3.5j-dual-host-proof-liveness-rollout.md`。
- **T2.3d 已发布**：从精确 commit `4e1e48e` 在 VM 原生构建，只替换并重启 marketdata；
  dashboard/Redis continuity 保持，24/24 Redis schema-v2、全 catalog API、真实页面、warmup 与
  正式首 10 rounds 均通过。release、rollback 与证据见 T3.5f 卡。
- **T2.3f 已随组合 release 部署并通过短 canary**：小时巡检发现一个 self-verified REST cutoff 后 buffered
  stale hash replay 的确定性 liveness 缺口；单 asset 连续 11 个 validator rounds（约 330 秒）
  `VIEW_DIRTY` 后恢复，期间 DRIFT/CONTENT_MISMATCH/non-resync drift 均为 0。修复只对一整轮
  homogeneous typed failure 请求 fresh session，并与 T2.3d 共用 generation latch；260 tests、
  离线门禁与 `39912/34/3822/0` 回放全绿。14:55 UTC 又有第二个 asset 精确复现该 cause，连续
  五轮 Dirty 后随 REST 前移恢复；15:09–15:43 UTC 同一 ETH 12PM 市场又有 Down 三段 5/3/3
  rounds 和 Up 一段 3 rounds 的同 cause 复现，均已自愈。首次 `688eabc` 组合 canary 因 T2.3i
  admission 回归被拒绝；修正后的 `e6868ca` 组合 release 已通过 T3.5g 短 canary。
  **T2.3g 已证明 generation-wide reconnect 会对 quiet assets 造成 SnapshotRollback collateral，
  因此 T2.3f 当前不得单独发布。**
- **T2.3g 已随组合 release 部署并通过短 canary**：07:36/07:44/07:58/08:00 UTC 四次 T2.3d 全局 reconnect 后，多组 quiet
  assets 的 fresh WS/REST snapshot 比断线前 verified floor 落后 1–7ms；BTC 6AM 与 ETH 4AM
  两组各持续 11 rounds Dirty，ETH 8AM Down 至少持续 35 rounds；第四次 reconnect 又使其 Up
  对侧持续 Dirty。两例旧 snapshot 确实缺少已验证的深度，不能放宽 rollback。修复须把 T2.3d、
  T2.3f 与 REST audit 的全部自动 `ForceReconnect` producer 统一改为不打断其他 books 的
  target-scoped fresh snapshot。14:00 UTC 又确认同 generation live HashMismatch 后，self-valid REST
  连续落后 fail-closed `resync_observed_watermark` 1ms 会形成五轮 `SnapshotRollback` stall；该
  watermark 来自未验证 batch，不能误称 verified floor。它不是 reconnect collateral 或 T2.3f
  replay mismatch，也必须以严格 rounds + elapsed/floor/generation gate 接入同一 target
  coordinator，不能放宽 rollback。现已删除全部自动 `ForceReconnect` producer，以隔离 one-shot
  target WS、四类 typed cause、`RecoveryToken` preflight/commit CAS、并发/spacing/deadline/cooldown
  边界完成本地修复；全仓 offline 四门禁与 `39912/34/3822/0` 回放全绿。首次 `688eabc`
  组合 canary 被拒绝后，已随 `e6868ca` 重新部署并通过短 canary。
  卡：`docs/tasks/T2.3g-targeted-fresh-snapshot-recovery.md`。
- **T2.3i 已实现；首次 VM canary 拒绝、T2.3j 修正 canary 已接受**：resync request 以
  `market + connection_generation + RecoveryToken` 绑定 recovery episode；queued/active/delayed
  coalescing 只接受与 live authority 完全相符的新版本，exact duplicate 不重置 backoff/evidence，旧
  token/generation/catalog mapping 均 stale。active 最多完成当前 REST 后停止旧 round，5/10/300 秒
  delayed 可即时唤醒，channel close drain 已接收版本；same-inc revision 作为内部 continuation，不把
  superseded round 误计 exhausted。`688eabc` 首次 canary 在请求入队后、worker admission 前同
  incarnation revision 被 buffer 推进时把合法 request 判 stale，最终形成 12/12 orphan Dirty；该
  release 已拒绝并归档。卡：`docs/tasks/T2.3i-resync-request-versioning.md`。
- **T2.3j 已部署并通过短 canary**：worker admission 允许同 market、同
  generation、同 incarnation 且不晚于 live revision 的请求进入，并在 dispatch 前采用 live evidence；
  同 lineage 较旧 revision 不能覆盖 queued/active/delayed 较新 work，跨 lineage 仍 fail closed，REST
  completion exact token CAS 不变。`e6868ca` 两个 5 分钟现场窗口均 24/24 Synced；request stale
  `0→0`、round superseded `5→7`、REST failure/exhausted 均 0，10-round validator 的
  DRIFT/MISMATCH/non-resync drift 全 0。卡：`docs/tasks/T2.3j-same-incarnation-resync-liveness.md`；
  运维证据见 `docs/tasks/T3.5g-t31e-t23i-t23j-vm-canary.md`。
- **T3.1e-B 已部署并通过 evidence writer/validator 短 canary**：22:17:44 UTC 唯一 non-resync DRIFT
  证明为上游 WS/REST same-timestamp split-brain：WS/raw 可重建 ask `0.55=610` 且 advertised hash
  自洽，REST 独立自洽为 `620`，任何 raw prefix 都不能得到 `620`，下一轮重新收敛。当前 raw
  `DRIFT + MISMATCH` 按 fail-closed 契约正确；禁止用宽松时间窗或“WS hash 自洽”吞掉真实漏包。
  用户已确认保留 raw strict 记录并增加独立 append-only retrospective reconciliation。现已实现
  primary `ROLE/G1/A1/files/A2/G2/ROLE`、WS/REST/target-refresh ingress fence、streaming raw/journal
  replay、stable-prefix manifest 与 tracker/soak 双层 fail-closed 校验；旧/缺字段/篡改 proof 不能
  获益，原始 DRIFT/MISMATCH 永不覆盖。全仓 offline 四门禁、continuity 正负例与
  `39912/34/3822/0` 回放全绿。独立 evidence root 为 `/var/lib/pm-reference-evidence`；新 run 在
  旧 prefix 后以 `gap_epoch=0` 连续 append，10-round validator 全绿。真实 reference-fork 的长期
  retrospective 证据仍留给正式 24h 窗口。
  卡：`docs/tasks/T3.1e-upstream-same-timestamp-reference-fork.md`。
- **T3.2c 旧窗口已 strict FAIL 并归档**：START `2026-07-25T00:41:13Z`，RUN
  `1784940073038-98998`，continuity/breach 仍正常；22:17:44 UTC round 2594 累计唯一一条 raw
  DRIFT=1、CONTENT_MISMATCH=1、`non_resync_true_drift_count=1`，故本窗口永久不能通过。23:02 UTC
  已恢复 24/24 Synced，且没有本地 apply/hash、REST transport、Redis、recorder、资源或 continuity
  failure。发布前已归档至 `~/soak/pre-t31e-t23i-20260726T090200Z/`，不能跨 invocation 续算。
- **T3.5h 数据迁移保持有效，旧窗口已由 T3.5i 封存**：`/dev/sdb1` 200 GiB ext4 数据盘继续
  以稳定 UUID 挂载 `/data`，reference evidence canonical bind 与 fail-closed mount checks 均保留。
  T2.3h 改变 recorder epoch/runtime 契约并要求新的 marketdata invocation，因此 T3.5h 的
  `2026-07-26T15:58:46Z` START/RUN 不能跨 release 续算；其 158 个 sidecars 已逐文件 hash/字节
  验证后归档。T3.5i 又在 proof-liveness 修复发布时封存；当前窗口、release 与 retention 结果由
  T3.5j 接管。
- **T3.4 AWS Ireland mirror 基础设施保持有效，data plane 已由 T3.5j 更新**：旧
  `i-0fd812748598f001a` 只在 encrypted snapshot `snap-001bc9e882e38e58d` 完成并通过
  `ro,norecovery` 钱包 bundle 元数据恢复演练后终止；临时 helper/恢复卷已清理，snapshot 保留。
  Terraform 新建的 `t3.small` `i-09ec2838e7c2b69e5`（public `52.209.114.170` / private
  `10.42.0.4`）与受 `prevent_destroy` 保护的 200 GiB encrypted gp3
  `vol-03b36d44707e9c246` 均未改变。当前 release/进程/证据见 T3.5j。
- **T3.5i 窗口已封存并由 T3.5j 取代**：T3.5i 首次建立 restart-safe epoch/retention 和双环境
  run-scoped collector；后续长窗暴露 reference-proof liveness、VM rollover coupling 与 rejected
  fresh-session resync producer 缺口。旧 raw DRIFT/MISMATCH 永久保留且不追认 PASS；RCA 与修复
  分别由 T3.1i、T3.2e、T2.3k、T3.1j 完成，新的 release/START/RUN 由 T3.5j 接管。

### 已定界、暂缓（不阻塞 M1）
- **T1.4b / 观测缺口 bug #4**：raw JSONL v1 缺 causal live apply/resync journal，无法把
  live 计数映射回物理行。2026-07-24 复核确认不能兼容地向封闭 v1 塞 journal kind，已按
  “低优先、可延后”裁决 defer。卡：`docs/tasks/T1.4b-live-apply-resync-journal.md`。
- **T1.3e**（T1.3d 审查发现，另卡 hardening）：为 resync attempt 加
  generation/owner token，防止未来多 worker/API caller 下的 ABA；当前 daemon 单 worker +
  per-asset dedupe 约束下不可达。按“超范围另开卡”规则不自动插入原授权队列，需另行决定。
  卡：`docs/tasks/T1.3e-resync-attempt-ownership.md`。
- **T2.3e fresh-session arbitration token**：T2.3k 已修复现场“首 dump rollback 后 orphan Dirty”的
  liveness，但一次性 privilege 仍在 verify 前消费；commit-after-verify 是可选的进一步 hardening，
  不阻断当前 strict 窗口。卡：`docs/tasks/T2.3e-fresh-session-arbitration-token.md`。
- **T2.3l REST transport failure observability**：单次网络抖动已由现有 retry 恢复，但日志不能区分
  DNS/TLS/connect/timeout。按低优先级另卡，不改变当前重试或状态机。
  卡：`docs/tasks/T2.3l-rest-transport-error-observability.md`。
- **T2.3m lineage-root range scanning**：64 GiB effective cap 只覆盖当前约 54.1 GiB 单 proof
  双遍读取；exact-root/range witness 的长期 I/O 优化已完成设计但尚未实现，不阻断当前低 candidate
  密度窗口。卡：`docs/tasks/T2.3m-lineage-root-range-scanning.md`。
- **T2.2b daily-temperature capacity**：3,366 assets 现场出现 reconnect/reset、数十至数百秒
  receive lag 与大量 Redis channel full，需独立阶梯负载/分片设计；不混入 BTC/ETH soak。
  卡：`docs/tasks/T2.2b-daily-temperature-capacity.md`。
### 待做（Claude/人工，涉及生产机/长期运行）
- **T3.2**：T3.5j 发布后的新 START/RUN/proof/baseline 已完成；继续跑到
  `2026-08-01T10:31:13Z` 后执行独立 duration/cadence/raw/summary/process/journal/Redis/schema-v4
  strict coverage 终验（见 §6）。

## 6. 环境与 soak 现状
- **Proxmox VM**：`ssh zhengmao@192.168.50.110`（Ubuntu，2C/3G，sudo 免密，Rust 工具链 + Redis 已装）。VM 上原生构建（本机 macOS ARM 与 VM x86_64 异构，`infra/deploy.sh` 的 rsync 二进制只适用同架构；跨架构走 VM 本地 `cargo build --release`）。
- **当前 accepted release**：source `5a4fe0179b0bb895b0202da812e7f6f7241a5e66`，release
  `/home/zhengmao/releases/polymarket-20260731T101003Z-5a4fe01/`，manifest SHA256
  `9f115593a7048ccb8119d983730700d64dd37378fbb16c7fab94a1ccf3577fd6`。marketdata PID
  `338452` / InvocationID `24b963071af145b6939f1b9dd311ba20`，validator PID `340265` /
  InvocationID `dc039de1c1e5491b82031c3830770c01`，均 NRestarts=0。Dashboard PID `259242` /
  InvocationID `22b63f5bdc254b7883734c48d2794ab7` 与 Redis PID `324772` / InvocationID
  `7606de3fbe4246c9b9dbd600f112e176` 在切换中保持不变；当前动态 catalog 为 14 markets / 28
  assets，28/28 Synced，WS healthy/stable，daily-temperature inactive。
- **当前 T3.2c 正式 24h 窗口**：START `2026-07-31T10:31:13Z`、RUN
  `1785493873240-340265`、最早完成时间 `2026-08-01T10:31:13Z`。marketdata proof SHA256
  `6681ea220e99b21e838c7da8cab1b606980b200cd1c7ec141701b5bb258246f6`，metrics baseline SHA256
  `bb91e6a0d8b1d67772e4f2003dd6da8aace2489a29f6840c4f1a4ac6aa7aed5f`；proof/process/release/
  journal/daily-temperature checks 全 true，breach absent，health/verdict/retention timers active。11:20Z
  滚动 verdict 已到 round 98 / 2,744 validations，DRIFT/MISMATCH/non-resync true drift 全 0；因时长
  不足且 latest round 为 25/28 content-resolved，结果正确保持 `REVIEW`，不能提前称 PASS。
- **当前存储**：`/dev/sdb1`（UUID `cd49efef-41b1-4284-8bee-8fe3f7eb6985`）挂载 `/data`；
  `/data/polymarket/reference-evidence` bind 到 `/var/lib/pm-reference-evidence`，live writer FD 均在
  device `8,17`。2026-07-31T11:21Z root 为 33% used，数据盘为 51% used /
  104,374,104,064 bytes available。T2.3h
  retention timer active/waiting：active epoch=1、incomplete=0、legacy protected files=49 /
  53,054,274,161 bytes、failure=0、storage complete=true。T3.5j 首次 apply 已删除一个满足 manifest/
  closed/age 契约的 managed epoch `28,997,411,913` bytes，第二次 apply 收敛为 0；该删除不可恢复，
  active/incomplete/legacy 均未触碰。旧 soak 归档于
  `/data/polymarket/soak-archive/pre-5a4fe01-20260731T101449Z`。
- **T2.3f 现场 episodes**：03:24:15–03:29:45Z，ETH Down asset 连续 11 rounds
  `VIEW_DIRTY(HashMismatch)`，约 330 秒后恢复；REST/Redis/recorder/continuity 均无 failure，
  资源没有饱和，raw DRIFT/CONTENT_MISMATCH/non-resync drift 仍为 0。RCA 证明 REST snapshot
  自验后 replay retained stale-hash delta 会重复毒化同一 recovery queue。14:55–15:43Z 在 ETH
  12PM 市场又重复出现五段相同 cause（其中一段 Up/Down 并发），均已自愈；这确认本地 T2.3f
  gate，但也再次证明其全局 reconnect 不能早于 T2.3g 单独发布。VM 未写入、服务未重启，当前
  continuity window 原样保留作只读证据。
- **T2.3g reconnect collateral episode**：07:36:56Z、07:44:01Z、07:58:03Z 与 08:00:02Z 的
  T2.3d controlled reconnect 各将全部 books fail-closed；quiet assets 的 fresh WS/REST dump 落后
  本地 verified floor，形成
  typed SnapshotRollback。ETH 8AM Down 的 raw delta 已把 `BUY 0.30` 从 825 更新到 830 且 hash
  验证成功，而新 dump 仍为 825，故不能接受回退。07:54 UTC 累计 raw
  DRIFT/CONTENT_MISMATCH/non-resync drift 仍全为 0；服务、continuity、REST transport、Redis、
  recorder、VM/Proxmox 资源与网络均正常。本问题已另建阻断卡，T2.3f 暂停发布。
- **T3.1e reference-fork episode**：22:17:44Z validator round 2594 在相同 exchange timestamp
  `1785017851000` 捕获 ask `0.55` 的 WS/view=`610`、REST=`620`。两侧 hash 各自自洽；raw 只有
  两条重复的绝对 WS `610` 更新，前态为 `630`，不存在可重建 `620` 的 batch prefix，且下一轮
  回到 EXACT。这证明上游 WS/REST 短暂分叉而不是 mirror apply/hash bug，但按当前 raw strict
  契约仍是真实 source divergence，窗口累计核心计数变成 1。23:02 UTC 为 24/24 Synced；VM
  全程只读、服务/continuity/资源正常。验收语义另见 T3.1e 卡，不做宽松 validator hotfix。
- **10ms canary 现场口径**：近到期单 tab 实测 35 HTTP req/s、start-to-start p50=23.21ms，
  `checked_at_ms` p50=604ms、cache hit=95%；普通档约 2.1s。服务端 cache 仍为 500ms，因此不是
  10ms REST freshness。高频阶段 port 8080 TIME_WAIT 峰值约 1,568，浏览器关闭后回落；release
  已包含 schema-v2 + 500ms fallback。完整证据见 T3.5e。
- **T1.3g warmup**：归档于 `~/soak/warmup-t13g-20260724T173432Z/`，43 个完整 round / 1,032
  validations，raw `DRIFT=0`、`CONTENT_MISMATCH=0`、non-resync drift=0，所有 assets 都至少
  content-resolved 一次。高更新频率下没有单轮 24/24 resolved（最高 22/24），因此它只作为
  rolling/final verdict 条件，不作为起跑前置；最终 24h 验收仍不放宽。warmup 中一次 WS 重连/
  resync 波段在正式 START 前已恢复 24/24 Synced；正式 metrics baseline 冻结 `disconnects=1`，
  后续只计算窗口增量，recorder/Redis/recording failure baseline 全为 0。
- **T1.3h/T3.5d 窗口（已归档）**：START `2026-07-24T23:45:17Z`、RUN
  `1784936717340-86324`；首 10 rounds 核心计数全 0，随后在 `23:55:01Z` 捕获一个约五分钟的
  AmbiguousResyncCutoff VIEW_DIRTY liveness 缺口。它没有产生 DRIFT/MISMATCH，但 T2.3d 发布改变
  marketdata invocation，因此旧窗口封存于 `~/soak/pre-t23d-20260725T003131Z/`，不能续算。
- **T3.5c 后的旧正式窗口（已失效）**：起点 `2026-07-24T17:36:56Z`，validator run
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
- **AWS Ireland mirror**：旧 `i-0fd812748598f001a` 已 terminated；钱包唯一已知副本保存在
  completed encrypted snapshot `snap-001bc9e882e38e58d`，且已做不泄密的只读恢复演练。新
  `i-09ec2838e7c2b69e5` 为 `t3.small` / 2 vCPU / 2 GiB、public `52.209.114.170`、private
  `10.42.0.4`；10 GiB encrypted root + 200 GiB encrypted data
  `vol-03b36d44707e9c246`。data UUID `edf12abf-d14b-4b6e-b6b1-5d11628d5e12` 挂 `/data`，
  reference evidence bind fail closed。marketdata PID `102598` / InvocationID
  `30f8d54ac23d4f8d8f42e3138a04a5b9`，validator PID `103507` / InvocationID
  `6b2231faf59648d8abb1c308c8ec91fb`，均 active/NRestarts=0；Dashboard PID `9424` / InvocationID
  `c022e04056c94d37ad14492b445e40e3` 与 Redis PID `32343` / InvocationID
  `7df7108352204d46abfc49752f1d6cbf` 未重启，executor absent，daily-temperature
  inactive/disabled/not-wanted。
  Dashboard 为 `http://52.209.114.170:8765/`，仅现有 SG `/32` 可访问。release 为
  `/opt/polymarket/releases/polymarket-20260731T104111Z-5a4fe01`，deployment manifest SHA256
  `c9a2b20f2c4f7c3b25fde4a3d5032ac4e63efab2cc4df76fcbe7ee5996c6056b`；sealed 运维证据在
  `/data/polymarket/deployments/aws-5a4fe01-final-20260731T111300Z`。新 run 的 schema-v4 sidecar
  sealed gate 为 12 rounds / 336 checks，主 run-scoped collector snapshot 审计 31 rounds / 868
  checks；二者与全 catalog comparison 均 PASS，raw DRIFT/MISMATCH/unavailable/source fault 为 0、
  最大连续 Dirty=1。11:28Z live run 已到 round 61 / 1,708 checks，28/28 Synced。retention 已不可恢复地删除
  一个合格 closed managed epoch `29,047,634,980` bytes，第二次 apply 为 0；active/incomplete/legacy
  未删除；2026-07-31T11:21Z root 为 54% used、data 为 40% used / 121,557,090,304 bytes
  available。maintenance protection 已安装，`pm-maintenance-status.timer` 为
  active/enabled；明确保留 kernel/libc reboot debt，本任务未执行 APT/reboot。
- **旧 executor 真相**：旧笔记称已冻结，实测一直在跑（exec_enabled=true，1470 posted / 250 error），已停机。建议用户核对 Polymarket 账户实际成交/余额。

## 7. 已知未决问题
1. **正式 24h soak 正在运行，最终裁决未到时**：T3.5j 双环境发布后已从新的
   START/RUN/proof/baseline 起算，最早终验时间为 `2026-08-01T10:31:13Z`。当前短门禁核心指标
   为 0，但仍须跑满 duration 并满足 latest catalog 100% content-resolved；不得把滚动 `REVIEW`
   提前称为 PASS。bounded retention/disk guard 已实现并 active，legacy evidence 仍按契约保护。
2. **T3.1e/T3.1i/T3.1j 长窗 production proof 命中仍待观察**：旧 raw DRIFT/MISMATCH 永久保留；
   新 release 已实现 immutable retired archive、autonomous retry 与 schema-v4 expired-prefix 独立
   分类，但当前新窗口尚无 candidate。必须在真实 episode 上得到完整双 chain proof 后，才能称
   production reconciliation 路径完成长期语义验收；不能以 0 candidate 代替。
3. **T1.3e resync attempt ownership**：T1.3d 当前依赖 singleton worker + asset dedupe；若
   未来开放第二个 caller，需要 generation/token 防止旧 attempt ABA。已另卡。
4. **T2.3e fresh-session arbitration hardening**：T2.3k 已为被拒首 dump 生成当前 generation 的
   resync request并消除已观察 liveness 故障；但 privilege 仍在 verify 前消费，commit-after-verify
   设计仍可另行实现，不阻断当前窗口。
5. **T1.4b / bug #4 观测缺口**：JSONL v1 无 causal live apply/resync journal，已定界并
   defer 出 M1；未来必须走 v2 或独立 versioned companion journal，不能改写 v1 契约。
6. **残余 hash 失配**：同一 25,000 行录制在 T1.3f 后为 34（其中 3 次 REST 自验失败、2 次
   旧 snapshot replay proof 失败由新路径显式观察并继续 fail closed）；price-change 20、REST
   snapshot 14、WS snapshot 0。JSONL v1 不含 live attempt/apply journal，剩余项不能全部映射回
   生产 in-flight 区间。
7. **daily-temperature 容量**：现场 3,366 assets 已超过当前稳定运行能力；T2.2b 已另卡，
   在独立容量设计完成前保持停止。
8. **两地 latency 的正式统计仍需 paired join**：AWS 相邻 5-minute window 已明显低于 Proxmox，
   但当前只比较各自 rolling summary。正式网络优势结论必须在两边时钟 gate 通过后，以
   market/timestamp/hash/occurrence 对 raw events 做逐事件配对，并报告 matched/unmatched 与
   `AWS recv_ts_us - Proxmox recv_ts_us` 分位数；不能把两个独立窗口误称 paired measurement。
9. **reference proof 全前缀扫描仍有容量债务**：64 GiB effective cap 只覆盖当前约 54.1 GiB
   单 proof 双遍读取；T2.3m 的 exact-root/range scanner 尚未实现。在长 epoch 或高 candidate 密度下
   不得宣称 proof 吞吐已结构性解决。
10. **单次 REST transport failure 的错误链观测不足**：AWS 10:47:44Z 的一次失败已在约 124ms 后
   自动恢复，之后无增长、无 429，不构成当前故障；但现有日志不能细分 DNS/TLS/connect/timeout，
   已建低优先级 T2.3l，不阻断当前窗口。
11. **AWS kernel/libc reboot debt 尚未执行**：maintenance status 报告 Linux image、linux-base 与
   libc6 相关 reboot debt；当前服务健康且本轮未执行 APT/reboot，marker 保留，不能把 status
   oneshot success 误称系统已完成维护。

## 8. 后续里程碑（不在 M1）
- M2：信号引擎内联（crypto-hourly `YES+NO ask<1` 套利；temperature `ask≥0.9` FAK 1USD）+ alert 分发。事故回归矩阵 6 条"架构性消除"项需在此回访。
- M3：新 executor（Rust，本地 socket）+ 确认 MarketData 根因修复后解冻实盘。
- 待定：长期存储定型；2026-06-11/12 Polymarket 报告异常邮件跟进。
