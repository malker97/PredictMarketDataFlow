# `crates/pm-validator/src/model.rs`

源码：[model.rs](../../../../../crates/pm-validator/src/model.rs)，基线 `c676e9e`。

## 职责与关联

定义 validator 的 Redis 解码模型、互斥检查结论、独立内容比较、完整诊断、连续状态、轮次覆盖与 JSONL 报告契约。`validator.rs` 产生 outcome/inspection，`report.rs` 附加历史并生成严格摘要及独立 reference-fork 投影；本文件不读取 Redis、REST 或证据文件。

## 主要类型与约束

### 版本、视图和基本结论

- **不要混淆版本**：`VIEW_SCHEMA_VERSION=2` 仅指 top/snapshot；`REFERENCE_FORK_SCHEMA_VERSION=5` 是 candidate/reconciliation/summary 报告版本。证据 manifest 在消费端要求 schema 3，reference evidence/gate/archive 要求 schema 1；`AcceptanceV2` 的 v2 是接受口径名称，不是报告 schema 2。`view_version` 是资产视图发布关联版本，不是 JSON schema。
- `ViewSyncState` 为 `Synced/Pending/Dirty/Resyncing`，未改成全大写序列化。`ViewTopDocument` 含身份、可选 exchange timestamp、publication 时间、同步原因/dirty duration、可选已验证 hash、最佳价及 spread；`ViewSnapshotDocument` 保存完整深度、必需 timestamp/hash 与同时间戳授权 WS 链。Synced gate 通过后才将 snapshot 用于判断。
- `VerifiedWsHashEntry` 记录 timestamp/hash；无 proof 时间的是强证明，派生 prefix 同时带创建时间与排他截止时间。链字段缺省为空；可选 proof 时间缺失时不输出。这里只是 serde 模型，容量、排序、hash、TTL 校验在 validator/reconciliation。
- `Verdict` 互斥为 `EXACT/REFERENCE_STALE/DRIFT/VIEW_DIRTY/VIEW_STALE/UNAVAILABLE/RACE_INCONCLUSIVE`。`ContentComparison` 独立为 `NOT_COMPARABLE/EXACT/REFERENCE_STALE/MISMATCH`，默认 fail-closed；过期视图也可内容 Exact，不能由 verdict 推断 comparison。
- `Severity` 与 verdict 独立建模（映射由引擎完成）；`Side` 序列化为小写 bid/ask。`LevelDifference` 用字符串价格及双方可选数量表示缺档或数量不同，`BookDiff` 同时保留 top/snapshot/REST 最佳价与全部差档。
- `HashComparison` 保留 top/snapshot/REST reported/calculated 和各比较结果；缺少一方时布尔是 `None`，不是 `false`。`SourceKind` 与 `SourceError` 区分 Redis/REST、阶段和错误文本。

### 单次检查、状态和严格汇总

- `ValidationOutcome` 包含 asset、开始/完成/耗时、verdict/comparison/severity、reason codes、timestamp delta、exchange/publication/race 阈值、视图/REST 元数据、hash、diff 与 source errors。旧记录缺 comparison 默认 NotComparable，缺新鲜度阈值默认 0；`catalog_retirement` 只保存已验证退役见证，不授权内容。
- `ValidationInspection` 保留原次解码出的完整 top/snapshot/REST 及各自可信位。`view_retirement` 是临时同读观察，`serde(skip)`，不进入报告；reference producer/root locator 仅在可信视图且 evidence 绑定一致时暴露，可选错误说明不改变业务判定。成功反序列化不等于这些文档可信。
- `StateTransition` 为 Started/Continued/Changed/Recovered 的全大写输出；`StateContinuity` 保存当前状态开始、持续时长、连续次数和前态/恢复信息。`ValidationEvent` 加入 run-local ID、sequence、round，并 flatten outcome；历史事件不被后来恢复覆盖。
- `VerdictCounts` 各结论独立计数，旧记录缺 `reference_stale` 默认 0。`RoundCoverage` 冻结预期资产集合，记录检查数、comparable/exact/reference-stale/resolved/mismatch 数、遗漏/不可比/差异/重复清单，以及 complete 与全目录断言。resolved 是 Exact + ReferenceStale；旧记录缺 resolved 字段默认 0/false，不能自动获得新接受资格。
- `SoakAssessment` 保存 criterion、严格 drift 数、drift_free 和 pass；旧记录缺 drift_free 为 false。`SummaryReport` 汇总运行时间、检查次数、exact rate、drift 次数/episode/最长持续、当前状态和 latest round；latest round 默认可缺。`ReportKind` 区分 PERIODIC/FINAL，不表示两种不同业务判定。

### Reference-fork 回顾性报告

- `ReferenceForkStatus` 只有 Pending 非终态，Reconciled/Invalid/Unresolved 均不可再升级。`ReferenceForkCandidate` 不可变地复制完整 inspection 与原 event 坐标、同时间戳身份、可选 producer/root locator；避免从未来 Redis/REST 重构原观察。
- `ReferenceForkRangeWitness` 用两次设备/inode、长度、半开字节区间、记录数与 SHA-256 证明读取范围稳定；raw 另记物理起始行，逻辑 index/journal 用 0。`deny_unknown_fields` 拒绝多余字段。
- `ReferenceForkEvidenceManifest` 保存 scope/source、两次 gate/A1/A2、gate 读时刻/新鲜度、原始 index/journal/分段精确范围、扫描起止与完整性计数。不是“文件路径存在即可证明”，使用者必须检查全部约束。
- `ReferenceForkReplayCandidateState` 保留 causal sequence 及重放 WS 链；`ReferenceForkChainWitness` 同时保留原候选链与所有匹配重放态，合法证明要求唯一匹配，不允许隐藏 last-match 选择。重放 proof wall clock 不可替代原候选链判断历史过期。
- `ExpiredAuthorizedPrefixWitness` 在完整链之外冗余保存双方唯一匹配下标及条目，消费端必须重算。`ReferenceForkClassification` 为带 classification/witness 标签的互斥联合：UpstreamReferenceFork 表示自洽 REST hash 不在双方有限授权链；ExpiredAuthorizedPrefix 表示唯一授权派生 prefix 已超过原始排他窗口。
- `ReferenceForkProof` 保存 producer/epoch/recovery fence、candidate/convergence/evidence view version、causal/raw 坐标、尾部完整 REST 可重算订单簿、原始 hash、后来收敛 event 及完整 REST 观察、manifest。回顾性解释不把原 DRIFT 改成 EXACT。
- `ReferenceForkReconciliation` 是引用不可变候选的追加状态记录，可选 proof 只有 Reconciled 合法；diagnostic 仅可观测、不提供授权。`ReferenceForkCounts` 按两种 reconciled 分类及 pending/invalid/unresolved 统计。
- `ReferenceForkAcceptanceV2` 保留 raw drift、分类扣减、effective drift、阻塞候选数、raw_summary_bound 和 pass；`ReferenceForkSummary` 保存独立汇总及绑定的 raw summary 时刻。`acceptance_v2` 缺失仍可读取，但必须 fail-closed，不能按旧摘要推导通过。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出；行为、失败与副作用 |
| --- | --- | --- |
| `ReferenceForkStatus::is_terminal` <!-- source-fn: is_terminal@286 --> | 286 | status → bool；除 Pending 外一律终态，const 纯函数，无状态修改。 |
| `ReferenceForkRangeWitness::valid_raw` <!-- source-fn: valid_raw@336 --> | 336 | witness → bool；先要求通用范围合法，再要求物理行号正数、起始字节 0 当且仅当首行 1，并检查末行计算不溢出。短路保证记录数非零后才减一。 |
| `ReferenceForkRangeWitness::valid` <!-- source-fn: valid@345 --> | 345 | witness → bool；双读设备/inode 相同、非空半开范围、正记录数不超字节数、文件覆盖范围且不缩短、首 SHA-256 为 64 位小写十六进制且双读摘要相等时才 true。只验证见证自洽，不执行 hash 或 IO。 |
| `ReferenceForkRangeWitness::covers_sequence` <!-- source-fn: covers_sequence@361 --> | 361 | from/through/root、epoch scope → bool；要求合法逻辑范围及正序号。epoch 模式从 root 起精确覆盖记录数；传统模式必须从 sequence 1/字节 0 起且记录数覆盖 through。 |
| `raw_ranges_valid` <!-- source-fn: raw_ranges_valid@380 --> | 380 | 按 segment 编号排序的范围 map、scope → bool；拒绝空集、无效 raw 范围和非连续编号，仅 epoch 首段可非零起读，非末段必须两次长度都恰好在范围末尾封口，防止跳读未封段。 |
| `VerdictCounts::increment` <!-- source-fn: increment@628 --> | 628 | 可变 counters、一个 verdict → `()`；仅对应桶饱和加一，避免计数溢出，不顺便修改历史或接受结论。 |

## 阅读与验证提示

对照 `validator.rs` 的 gate/新鲜度优先级、`report.rs` 的 round/终态校验及 `reconciliation.rs` 的分类重验。可运行 `cargo test -p pm-validator --test validator` 与 `cargo test -p pm-validator --lib report::tests`（本任务不执行）。模型存在 serde 默认值只保证旧 JSON 可读，不保证旧记录获得可信内容、覆盖或 v2 接受证据。
