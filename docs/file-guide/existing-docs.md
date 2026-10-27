# 已有文档逐文件索引

以下 118 个文件来自基线 `c676e9e`，不是本次新生成的实现说明。主题取自文件的首个一级标题；交接文件往往包含多个历史时间段，必须结合日期阅读。

**边界：任务设计、曾通过的测试和历史部署记录不能替代当前源码或当前线上证据。** 特别是 `HANDOFF.md` 首段记录原失败窗口正常归档、正式 24h 尚未启动；本次没有访问远端或重新核验实盘。

[返回总览](README.md) · [源码文件索引](file-index.md)

## 总体设计、状态、分析与事故

| 文件 | 主题 / 阅读用途 |
| --- | --- |
| [`docs/HANDOFF.md`](../HANDOFF.md) | 当前交接 — 2026-09-10 02:38 UTC |
| [`docs/ORCHESTRATION-HANDOFF.md`](../ORCHESTRATION-HANDOFF.md) | 调度交接 — 交给 GPT-5.6 SOL 继续推进 |
| [`docs/PROJECT-STATUS.md`](../PROJECT-STATUS.md) | Polymarket 重做 — 项目状态总账 |
| [`docs/binary-ask-efficiency-analysis.md`](../binary-ask-efficiency-analysis.md) | Binary Yes/No best-ask 市场效率分析 |
| [`docs/hash-failure-analysis.md`](../hash-failure-analysis.md) | T3.2a — hash 失败定性分析 |
| [`docs/incident-regression-matrix.md`](../incident-regression-matrix.md) | T3.3 Incident 回归闭环矩阵 |
| [`docs/legacy-orderbook-audit.md`](../legacy-orderbook-audit.md) | 旧 Python orderbook / WebSocket 链路审计 |
| [`docs/maintenance-20260906.md`](../maintenance-20260906.md) | 2026-09-06 maintenance result and release handoff |
| [`docs/maintenance-20260908.md`](../maintenance-20260908.md) | 2026-09-08 — 候选契约、证明定位与恢复维护 |
| [`docs/marketdata-incident.md`](../marketdata-incident.md) | MarketData 事故根因取证（T0.3） |
| [`docs/redis-materialized-view-schema.md`](../redis-materialized-view-schema.md) | Redis 物化视图 Schema（pm-marketdata v2） |

## 任务卡与执行记录

| 文件 | 主题 / 阅读用途 |
| --- | --- |
| [`docs/tasks/T0.1-repo-skeleton.md`](../tasks/T0.1-repo-skeleton.md) | T0.1 — 建 repo 骨架 |
| [`docs/tasks/T0.3-marketdata-incident.md`](../tasks/T0.3-marketdata-incident.md) | T0.3 — MarketData 根因取证 |
| [`docs/tasks/T0.4-legacy-orderbook-audit.md`](../tasks/T0.4-legacy-orderbook-audit.md) | T0.4 — 旧 orderbook 实现审计 |
| [`docs/tasks/T1.1-event-model.md`](../tasks/T1.1-event-model.md) | T1.1 — pm-core 事件模型 |
| [`docs/tasks/T1.1c-empty-last-trade-price.md`](../tasks/T1.1c-empty-last-trade-price.md) | T1.1c — 兼容生产 REST /book 的空 last_trade_price（冒烟发现） |
| [`docs/tasks/T1.1d-last-trade-apply.md`](../tasks/T1.1d-last-trade-apply.md) | T1.1d — 应用 last_trade_price 到 book 元数据（消除成交后 hash 失配） |
| [`docs/tasks/T1.1e-last-trade-review-regressions.md`](../tasks/T1.1e-last-trade-review-regressions.md) | T1.1e — T1.1d review regressions（wire equality + metrics v1） |
| [`docs/tasks/T1.2-orderbook-struct.md`](../tasks/T1.2-orderbook-struct.md) | T1.2 — pm-orderbook 订单簿数据结构 |
| [`docs/tasks/T1.3-hash-dirty-state.md`](../tasks/T1.3-hash-dirty-state.md) | T1.3 — book hash 校验 + dirty 状态机 |
| [`docs/tasks/T1.3b-batch-final-hash-validation.md`](../tasks/T1.3b-batch-final-hash-validation.md) | T1.3b — 按 batch 末态校验 hash（消除伪 HashMismatch） |
| [`docs/tasks/T1.3c-resync-delta-buffer.md`](../tasks/T1.3c-resync-delta-buffer.md) | T1.3c — resync 期间 delta buffer + watermark 前移（T3.2a bug #2） |
| [`docs/tasks/T1.3d-resync-control-event-races.md`](../tasks/T1.3d-resync-control-event-races.md) | T1.3d — resync control-event races（WS snapshot / tick-size） |
| [`docs/tasks/T1.3e-resync-attempt-ownership.md`](../tasks/T1.3e-resync-attempt-ownership.md) | T1.3e — resync attempt ownership / generation hardening |
| [`docs/tasks/T1.3f-proof-carrying-rollback-replay.md`](../tasks/T1.3f-proof-carrying-rollback-replay.md) | T1.3f — 允许由 buffered hash 证明的旧 REST snapshot recovery |
| [`docs/tasks/T1.3g-resync-cutoff-lineage.md`](../tasks/T1.3g-resync-cutoff-lineage.md) | T1.3g — 保留 resync equal-cutoff 的同 timestamp lineage |
| [`docs/tasks/T1.3h-intra-batch-prefix-lineage.md`](../tasks/T1.3h-intra-batch-prefix-lineage.md) | T1.3h — time-bounded intra-batch prefix lineage |
| [`docs/tasks/T1.3i-timestamp-ordering.md`](../tasks/T1.3i-timestamp-ordering.md) | T1.3i — 精确 UTC ISO 时间比较与覆盖检查 |
| [`docs/tasks/T1.4-replay-framework.md`](../tasks/T1.4-replay-framework.md) | T1.4 — 回放测试框架 |
| [`docs/tasks/T1.4b-live-apply-resync-journal.md`](../tasks/T1.4b-live-apply-resync-journal.md) | T1.4b — causal live apply/resync journal（bug #4） |
| [`docs/tasks/T1.4c-reference-lineage-evidence.md`](../tasks/T1.4c-reference-lineage-evidence.md) | T1.4c — reference-fork 因果证据子集 |
| [`docs/tasks/T2.1-market-discovery.md`](../tasks/T2.1-market-discovery.md) | T2.1 — 市场发现 |
| [`docs/tasks/T2.1b-discovery-pagination-fix.md`](../tasks/T2.1b-discovery-pagination-fix.md) | T2.1b — 修复 Gamma discovery 分页超限（冒烟发现） |
| [`docs/tasks/T2.1c-crypto-symbol-filter.md`](../tasks/T2.1c-crypto-symbol-filter.md) | T2.1c — crypto-hourly 可配置 symbol 过滤 |
| [`docs/tasks/T2.2-ws-client.md`](../tasks/T2.2-ws-client.md) | T2.2 — Market WebSocket 客户端 |
| [`docs/tasks/T2.2b-daily-temperature-capacity.md`](../tasks/T2.2b-daily-temperature-capacity.md) | T2.2b — daily-temperature 大订阅容量与背压 |
| [`docs/tasks/T2.2c-ws-liveness-deadlines.md`](../tasks/T2.2c-ws-liveness-deadlines.md) | T2.2c — 主 WebSocket 活性与 I/O 截止时间 |
| [`docs/tasks/T2.3-rest-resync-recording.md`](../tasks/T2.3-rest-resync-recording.md) | T2.3 — REST resync + 事件录制完善 |
| [`docs/tasks/T2.3b-resync-retrigger.md`](../tasks/T2.3b-resync-retrigger.md) | T2.3b — resync 耗尽后不得放弃 dirty book（冒烟发现） |
| [`docs/tasks/T2.3c-periodic-rest-audit-repair.md`](../tasks/T2.3c-periodic-rest-audit-repair.md) | T2.3c — periodic REST audit + persistent same-timestamp repair |
| [`docs/tasks/T2.3d-ambiguous-resync-liveness.md`](../tasks/T2.3d-ambiguous-resync-liveness.md) | T2.3d — ambiguous resync liveness escalation |
| [`docs/tasks/T2.3e-fresh-session-arbitration-token.md`](../tasks/T2.3e-fresh-session-arbitration-token.md) | T2.3e — fresh-session snapshot arbitration token commit-after-verify |
| [`docs/tasks/T2.3f-replay-hash-liveness.md`](../tasks/T2.3f-replay-hash-liveness.md) | T2.3f — verified replay hash-mismatch liveness escalation |
| [`docs/tasks/T2.3g-targeted-fresh-snapshot-recovery.md`](../tasks/T2.3g-targeted-fresh-snapshot-recovery.md) | T2.3g — targeted fresh-snapshot recovery without reconnect collateral |
| [`docs/tasks/T2.3h-recording-retention-disk-guard.md`](../tasks/T2.3h-recording-retention-disk-guard.md) | T2.3h — bounded recording retention and disk guard |
| [`docs/tasks/T2.3i-resync-request-versioning.md`](../tasks/T2.3i-resync-request-versioning.md) | T2.3i — versioned resync request coalescing |
| [`docs/tasks/T2.3j-same-incarnation-resync-liveness.md`](../tasks/T2.3j-same-incarnation-resync-liveness.md) | T2.3j — same-incarnation resync liveness |
| [`docs/tasks/T2.3k-rejected-fresh-session-resync.md`](../tasks/T2.3k-rejected-fresh-session-resync.md) | T2.3k — rejected fresh-session snapshot resync producer |
| [`docs/tasks/T2.3l-rest-transport-error-observability.md`](../tasks/T2.3l-rest-transport-error-observability.md) | T2.3l — REST transport failure phase observability |
| [`docs/tasks/T2.3m-lineage-root-range-scanning.md`](../tasks/T2.3m-lineage-root-range-scanning.md) | T2.3m — lineage-root range scanning |
| [`docs/tasks/T2.3n-rest-audit-confirmation-clock.md`](../tasks/T2.3n-rest-audit-confirmation-clock.md) | T2.3n — Preserve the first identical REST mismatch observation |
| [`docs/tasks/T2.3o-disk-pressure-retention.md`](../tasks/T2.3o-disk-pressure-retention.md) | T2.3o — 75% 磁盘压力清理与 closed epoch 最短保留期 |
| [`docs/tasks/T2.3p-pressure-capacity-recheck.md`](../tasks/T2.3p-pressure-capacity-recheck.md) | T2.3p — 压力删除前容量复采与 CLI fixture 唯一性 |
| [`docs/tasks/T2.3q-continuous-ws-book-lineage.md`](../tasks/T2.3q-continuous-ws-book-lineage.md) | T2.3q — preserve continuous WS-book lineage |
| [`docs/tasks/T2.3r-recorder-incremental-close-digests.md`](../tasks/T2.3r-recorder-incremental-close-digests.md) | T2.3r — recorder incremental digests for bounded epoch close I/O |
| [`docs/tasks/T2.3s-bounded-transport-gap-replay.md`](../tasks/T2.3s-bounded-transport-gap-replay.md) | T2.3s — separate a finite transport-gap frontier from the new session watermark |
| [`docs/tasks/T2.3t-verified-pending-successor.md`](../tasks/T2.3t-verified-pending-successor.md) | T2.3t — atomically verify a strictly newer successor of an untrusted Pending batch |
| [`docs/tasks/T2.4-redis-materialized-view.md`](../tasks/T2.4-redis-materialized-view.md) | T2.4 — Redis 物化视图发布 |
| [`docs/tasks/T2.4b-heartbeat-republish.md`](../tasks/T2.4b-heartbeat-republish.md) | T2.4b — 发布器周期心跳重发布（soak 发现） |
| [`docs/tasks/T2.4c-view-key-ttl-retire.md`](../tasks/T2.4c-view-key-ttl-retire.md) | T2.4c — 物化视图键 TTL / 退役市场清理（soak 发现） |
| [`docs/tasks/T2.4d-source-catalog.md`](../tasks/T2.4d-source-catalog.md) | T2.4d — Redis source catalog 物化视图 |
| [`docs/tasks/T2.5-metrics-health.md`](../tasks/T2.5-metrics-health.md) | T2.5 — 指标与健康 |
| [`docs/tasks/T2.6-daemon-systemd-deploy.md`](../tasks/T2.6-daemon-systemd-deploy.md) | T2.6 — daemon 组装 + systemd + 部署脚本 |
| [`docs/tasks/T2.6a-native-deploy-preflight.md`](../tasks/T2.6a-native-deploy-preflight.md) | T2.6a — 原生 Linux 部署预检与 evidence 安装前置 |
| [`docs/tasks/T3.1-mirror-validator.md`](../tasks/T3.1-mirror-validator.md) | T3.1 — 镜像正确性旁路校验器 |
| [`docs/tasks/T3.1b-validator-stale-gap.md`](../tasks/T3.1b-validator-stale-gap.md) | T3.1b — validator `[race,freshness]` stale classification gap |
| [`docs/tasks/T3.1c-validator-freshness-dimensions.md`](../tasks/T3.1c-validator-freshness-dimensions.md) | T3.1c — split validator exchange-age and publication-age freshness |
| [`docs/tasks/T3.1d-content-comparison-coverage.md`](../tasks/T3.1d-content-comparison-coverage.md) | T3.1d — stale-independent content comparison 与 catalog round coverage |
| [`docs/tasks/T3.1e-upstream-same-timestamp-reference-fork.md`](../tasks/T3.1e-upstream-same-timestamp-reference-fork.md) | T3.1e — upstream same-timestamp reference fork 的可审计事后裁决 |
| [`docs/tasks/T3.1f-validator-catalog-reconnect.md`](../tasks/T3.1f-validator-catalog-reconnect.md) | T3.1f — validator catalog Redis reconnect |
| [`docs/tasks/T3.1g-reference-proof-retry-bound.md`](../tasks/T3.1g-reference-proof-retry-bound.md) | T3.1g — reference-fork proof preflight 与有界重试 |
| [`docs/tasks/T3.1h-replay-stage-reasons.md`](../tasks/T3.1h-replay-stage-reasons.md) | T3.1h — replay mismatch 精确阶段原因 |
| [`docs/tasks/T3.1i-reference-proof-retirement-liveness.md`](../tasks/T3.1i-reference-proof-retirement-liveness.md) | T3.1i — hourly asset retirement 下的 reference proof liveness |
| [`docs/tasks/T3.1j-expired-authorized-prefix.md`](../tasks/T3.1j-expired-authorized-prefix.md) | T3.1j — expired authorized intra-batch prefix 的独立事后分类 |
| [`docs/tasks/T3.1k-validator-soft-run-limit.md`](../tasks/T3.1k-validator-soft-run-limit.md) | T3.1k — validator 软运行时限与 proof 排空 |
| [`docs/tasks/T3.1l-quiet-reference-coverage.md`](../tasks/T3.1l-quiet-reference-coverage.md) | T3.1l — quiet-market reference coverage remains unresolved |
| [`docs/tasks/T3.1m-null-locator-consumer-contract.md`](../tasks/T3.1m-null-locator-consumer-contract.md) | T3.1m — preserve candidates without a producer locator in soak accounting |
| [`docs/tasks/T3.1n-reference-proof-diagnostics.md`](../tasks/T3.1n-reference-proof-diagnostics.md) | T3.1n — bounded persistent reference-proof diagnostics |
| [`docs/tasks/T3.1o-catalog-retirement-race.md`](../tasks/T3.1o-catalog-retirement-race.md) | T3.1o — verified catalog retirement during a validator round |
| [`docs/tasks/T3.2a-hash-failure-analysis.md`](../tasks/T3.2a-hash-failure-analysis.md) | T3.2a — hash 失败率定性分析（soak 并行） |
| [`docs/tasks/T3.2b-last-trade-analysis-semantics.md`](../tasks/T3.2b-last-trade-analysis-semantics.md) | T3.2b — 修正 last_trade 回放分析语义 |
| [`docs/tasks/T3.2c-crypto-only-soak-v4.md`](../tasks/T3.2c-crypto-only-soak-v4.md) | T3.2c — BTC/ETH crypto-only 干净 24h soak v4 |
| [`docs/tasks/T3.2d-marketdata-continuity-proof.md`](../tasks/T3.2d-marketdata-continuity-proof.md) | T3.2d — bind soak to marketdata process and deployment continuity |
| [`docs/tasks/T3.2e-validator-rollover-decoupling.md`](../tasks/T3.2e-validator-rollover-decoupling.md) | T3.2e — decouple soak validator from planned marketdata rollover |
| [`docs/tasks/T3.3-incident-regression-tests.md`](../tasks/T3.3-incident-regression-tests.md) | T3.3 — 根因回归测试 |
| [`docs/tasks/T3.3a-redis-test-io-wait.md`](../tasks/T3.3a-redis-test-io-wait.md) | T3.3a — Redis regression tests wait for real file I/O |
| [`docs/tasks/T3.3b-health-proof-json-integers.md`](../tasks/T3.3b-health-proof-json-integers.md) | T3.3b — health proof 原始 JSON 整数类型校验 |
| [`docs/tasks/T3.4-aws-rebuild-and-deploy.md`](../tasks/T3.4-aws-rebuild-and-deploy.md) | T3.4 — AWS Ireland rebuild and mirror deployment |
| [`docs/tasks/T3.4a-aws-controlled-package-maintenance.md`](../tasks/T3.4a-aws-controlled-package-maintenance.md) | T3.4a — AWS controlled package maintenance |
| [`docs/tasks/T3.4b-maintenance-status-runtime-preservation.md`](../tasks/T3.4b-maintenance-status-runtime-preservation.md) | T3.4b — preserve AWS maintenance status after oneshot exit |
| [`docs/tasks/T3.4c-aws-validator-run-audit.md`](../tasks/T3.4c-aws-validator-run-audit.md) | T3.4c — AWS validator run-scoped deployment audit |
| [`docs/tasks/T3.4d-vm-soak-maintenance-protection.md`](../tasks/T3.4d-vm-soak-maintenance-protection.md) | T3.4d — VM soak maintenance protection |
| [`docs/tasks/T3.4e-comparison-gate-schema.md`](../tasks/T3.4e-comparison-gate-schema.md) | T3.4e — Deployment comparison gate rejects malformed outcomes |
| [`docs/tasks/T3.4f-dual-host-storage-recovery.md`](../tasks/T3.4f-dual-host-storage-recovery.md) | T3.4f — Dual-host storage recovery and new soak boundary |
| [`docs/tasks/T3.4g-rolling-storage-controller.md`](../tasks/T3.4g-rolling-storage-controller.md) | T3.4g — 75% 磁盘回收与 validator 整轮归档 |
| [`docs/tasks/T3.4h-validator-archive-mount-namespace.md`](../tasks/T3.4h-validator-archive-mount-namespace.md) | T3.4h — archive outside the validator mount namespace |
| [`docs/tasks/T3.4i-native-clock-evidence.md`](../tasks/T3.4i-native-clock-evidence.md) | T3.4i — deployment evidence with the installed clock provider |
| [`docs/tasks/T3.4j-aws-native-soak-binding.md`](../tasks/T3.4j-aws-native-soak-binding.md) | T3.4j — AWS 原生严格 soak 绑定与检查 |
| [`docs/tasks/T3.4k-ws-exit-reasons.md`](../tasks/T3.4k-ws-exit-reasons.md) | T3.4k — Structured main WebSocket exit reasons |
| [`docs/tasks/T3.5-inspection-dashboard.md`](../tasks/T3.5-inspection-dashboard.md) | T3.5 — validator inspection API 与 LAN dashboard |
| [`docs/tasks/T3.5a-dashboard-truth-rendering.md`](../tasks/T3.5a-dashboard-truth-rendering.md) | T3.5a — dashboard truth rendering fail-closed fixes |
| [`docs/tasks/T3.5b-dashboard-endtime-refresh.md`](../tasks/T3.5b-dashboard-endtime-refresh.md) | T3.5b — dashboard 临近到期快刷与结束时间排序 |
| [`docs/tasks/T3.5c-dashboard-priority-refresh-deploy.md`](../tasks/T3.5c-dashboard-priority-refresh-deploy.md) | T3.5c — deploy deadline-priority dashboard refresh |
| [`docs/tasks/T3.5d-dashboard-10ms-poll-trial.md`](../tasks/T3.5d-dashboard-10ms-poll-trial.md) | T3.5d — dashboard 近到期 10ms 前端轮询试验 |
| [`docs/tasks/T3.5e-t13h-t35d-vm-deploy.md`](../tasks/T3.5e-t13h-t35d-vm-deploy.md) | T3.5e — T1.3h/T3.5d coordinated VM deployment and 10ms canary |
| [`docs/tasks/T3.5f-t23d-vm-deploy.md`](../tasks/T3.5f-t23d-vm-deploy.md) | T3.5f — T2.3d VM deployment and strict-soak restart |
| [`docs/tasks/T3.5g-t31e-t23i-t23j-vm-canary.md`](../tasks/T3.5g-t31e-t23i-t23j-vm-canary.md) | T3.5g — T3.1e/T2.3i/T2.3j VM canary |
| [`docs/tasks/T3.5h-vm-data-volume-and-soak-start.md`](../tasks/T3.5h-vm-data-volume-and-soak-start.md) | T3.5h — VM data volume migration and strict soak start |
| [`docs/tasks/T3.5i-dual-host-retention-rollout.md`](../tasks/T3.5i-dual-host-retention-rollout.md) | T3.5i — dual-host validator and recording-retention rollout |
| [`docs/tasks/T3.5j-dual-host-proof-liveness-rollout.md`](../tasks/T3.5j-dual-host-proof-liveness-rollout.md) | T3.5j — proof-liveness 修复的 VM/AWS 双环境发布 |
| [`docs/tasks/T3.5k-dashboard-request-timeout.md`](../tasks/T3.5k-dashboard-request-timeout.md) | T3.5k — Dashboard requests expire and release stale inspection results |
| [`docs/tasks/T3.5l-recovery-contract-dual-host-rollout.md`](../tasks/T3.5l-recovery-contract-dual-host-rollout.md) | T3.5l — recovery/contract fixes and fresh dual-host strict soak |
| [`docs/tasks/T3.5m-bounded-gap-dual-host-rollout.md`](../tasks/T3.5m-bounded-gap-dual-host-rollout.md) | T3.5m — 发布固定断线下限恢复修复并重新验收 |
| [`docs/tasks/T3.5n-verified-pending-successor-rollout.md`](../tasks/T3.5n-verified-pending-successor-rollout.md) | T3.5n — 发布已验证 Pending 后继并建立新严格窗口 |
| [`docs/tasks/T3.5o-formal-window-readiness.md`](../tasks/T3.5o-formal-window-readiness.md) | T3.5o — 正式24h起跑条件复核 |
| [`docs/tasks/T3.5p-natural-rollover-closeout.md`](../tasks/T3.5p-natural-rollover-closeout.md) | T3.5p — 原失败批次自然轮转与归档收尾 |
| [`docs/tasks/T4.1-binary-ask-efficiency-analysis.md`](../tasks/T4.1-binary-ask-efficiency-analysis.md) | T4.1 — binary best-ask 市场效率历史分析 |
| [`docs/tasks/T4.1a-analysis-output-flush.md`](../tasks/T4.1a-analysis-output-flush.md) | T4.1a — Analysis output failures propagate before success |

## 怎么用这些记录

- 查实现：优先看[源码文件讲解](file-index.md)，再跟随页面的调用者与测试链接。
- 查历史原因：从 Redis schema、事故矩阵、hash 分析或相应任务卡开始；任务卡可能是设计稿、执行结果或后续追补，不保证全部目标已在实现中兑现。
- 查验收状态：先读带日期的交接首段，不能从旧文档中的单次 PASS 推出当前通过；本次只做仓库阅读与本地验证。
