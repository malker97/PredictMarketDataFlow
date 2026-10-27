# `crates/pm-validator/src/report.rs`

源码：[report.rs](../../../../../crates/pm-validator/src/report.rs)，基线 `c676e9e`。

## 职责与关联

提供严格历史 `HistoryTracker`、独立回顾性投影 `ReferenceForkTracker` 与通用 `JsonlWriter`。CLI 将 validator 的 outcome 记为 event，将 inspection 保留为候选，必要时交给独立 evidence/reconciliation 证明后追加决定。所有恢复与回顾性解释都追加新记录，不覆写原检查或严格 drift 计数。

## 主要类型与约束

### 历史、轮次与输出

- `ActiveState` 保存单资产当前 verdict、首次出现时刻、连续次数；`ActiveRound` 冻结预期资产集合、目录刷新健康、每资产首次 comparison 及重复资产集合。历史 map 可包含已离开最新目录的资产，最新 coverage 只基于该轮冻结集合。
- `HistoryTracker` 累计所有检查桶、drift episode、首次/最近 drift 与最长完成 drift，另保留最新完成轮。record 只按匹配的活动 round 和预期资产记覆盖；额外资产仍进累计历史，不补齐其他资产。
- complete 表示检查一次且无遗漏/重复，不等于内容可信。全目录可比还要求目录刷新成功、集合非空；Exact、ReferenceStale、Mismatch 均 comparable，前两者才 resolved。ViewStale verdict 仍可 Exact comparison；Dirty/Unavailable/Race 一般不构成内容证据。
- 严格 soak pass = 历史 drift 数为 0 **且**最新目录轮完整、全部 content-resolved。恢复到 Exact/ReferenceStale 不删除历史 drift；exact_rate 仅计 Exact verdict，不等同 content exact 比例。
- `JsonlWriter<W: Write>` 每条紧凑 JSON + 换行 + flush，错误区分序列化/IO。它不打开文件，也不能强制 append：CLI 用 append 模式打开 backing file；flush 不是 fsync，也不保证失败时整条记录原子落盘。

### Reference-fork 状态机与证据

- `TrackedReferenceFork` 保存不可变 candidate、可选终态及已证明分类；`ReconciledClassification` 仅在合法 Reconciled 后记账。`ReferenceForkTracker` 对 run、原 event ID/sequence、reconciliation ID 去重，维护最新决定时间。
- 只有严格 Drift + Mismatch、inspection 与 outcome 完全相等、双方可信且同资产/condition/timestamp、view version/hash 关联一致、REST 可独立重算而 hash 与 WS 不同，才创建 Pending candidate。locator 可缺失，不能因此伪造证明或无证据扣减。
- Pending 可以多次追加；Reconciled/Invalid/Unresolved 是终态，禁止后续升级或再次终结。只有 Reconciled 必须带 proof，其他状态禁止携带；diagnostic 不提供授权。
- schema 分层：candidate/reconciliation/summary 使用 **5**；其证据 manifest 消费端要求 **3**；gate、reference evidence、retired archive 身份要求 **1**；top/snapshot 为 **2**。独立接受口径叫 v2，不是 schema 2。
- Reconciled proof 必须绑定 producer/root、原候选、后来独立收敛事件、递增 view version/causal/time 坐标、可重算 convergence/tail REST book 与稳定 manifest。分类再交 `validate_reference_fork_classification` 重验；上游 fork 与过期 prefix 使用不同且唯一的 reason code。
- manifest 重验双读 gate ready/健康/新鲜/epoch 稳定、A1=A2、归档身份、完整谱系与 recovery fence、writer 已持久化、ingress 完成、同源绝对文件路径和准确稳定范围。raw/index/journal 窗口之后的新 append 不属于本次 witness；这里重验已携带见证，并不重新打开证据文件。
- v2 summary 先绑定同 run/开始时刻、足够新的 raw summary、原 sequence 与 raw drift 一致性，未绑定则不给 reconciled benefit。pass 还要求 effective drift=0，无 pending/invalid/unresolved，最新轮 resolved；绝不修改 raw summary、strict pass 或原事件。

## 函数逐项说明

### 生产函数与方法

| 函数 | 行号 | 输入 → 输出；行为、失败与副作用 |
| --- | --- | --- |
| `HistoryTracker::new` <!-- source-fn: new@58 --> | 58 | run ID、开始时间 → 空 tracker；sequence/计数从 0 起，不读取或删除旧 JSONL，进程内历史不自动从文件恢复。 |
| `HistoryTracker::begin_round` <!-- source-fn: begin_round@75 --> | 75 | round、开始时间、预期资产 vec、目录健康 → `()`；资产转 BTreeSet 去重排序，创建新的活动轮，覆盖此前尚未完成的活动轮，不清累计历史。 |
| `HistoryTracker::record` <!-- source-fn: record@93 --> | 93 | round、outcome → event；为匹配轮预期资产保留首次 comparison、记录重复，再按前态计算 Started/Continued/Changed/Recovered，更新 drift episode、饱和计数与 run-local sequence。恢复仅指进入 Exact/ReferenceStale 且前态未 resolved；耗时以 saturating_sub 防倒退，事件持有原 outcome。 |
| `HistoryTracker::complete_round` <!-- source-fn: complete_round@196 --> | 196 | round、完成时间 → 可选 coverage；无活动轮返回 None，round 不匹配则放回活动轮并返回 None。计算缺失/重复/不可比/差异及 resolved 比例，完成后替换 latest_round 并返回克隆，不按后续重复结果覆盖首结果。 |
| `HistoryTracker::summary` <!-- source-fn: summary@293 --> | 293 | 生成时间、完成轮数、kind → 累计 summary；汇总总次数、Exact verdict 比例、活动/已完成最长 drift 与当前状态，以历史零 drift 和最新完整 resolved 轮共同决定 strict pass；只读 tracker。 |
| `verdict_is_content_resolved` <!-- source-fn: verdict_is_content_resolved@360 --> | 360 | verdict → bool；仅 Exact 或 ReferenceStale 为 true，用于状态恢复，与基于 comparison 的 round coverage 区分。 |
| `ReferenceForkTracker::new` <!-- source-fn: new@396 --> | 396 | run ID、开始时间 → 独立空 tracker；不引用或修改严格 history，候选/决定去重集合初始为空。 |
| `ReferenceForkTracker::observe_validation` <!-- source-fn: observe_validation@413 --> | 413 | event、inspection、创建时间 → Result<Option<candidate>>；非 Drift/Mismatch 返回 Ok(None)，其他情形检查 run、记录形状、时间、去重及可信身份后复制 inspection 创建 Pending。拒绝时返回类型化错误，合法后才推进序号和候选索引。 |
| `ReferenceForkTracker::record_reconciliation` <!-- source-fn: record_reconciliation@479 --> | 479 | candidate ID、决定时间、status/reasons/proof → 决定记录或错误；查找不可变候选并填关联字段与新 ID，先 apply 校验成功才推进本地记录序号，未知候选不产生记录。 |
| `ReferenceForkTracker::apply_reconciliation` <!-- source-fn: apply_reconciliation@521 --> | 521 | 决定记录 → Result<()>；重验 record type/schema/run/ID 去重、候选关联、时间和不可二次终结，再校验 payload，全部成功后才更新 ID 集合/最新时间及终态分类。可用于审计导入决定，不因记录自称 Reconciled 就授权扣减。 |
| `ReferenceForkTracker::pending_candidates_for_asset` <!-- source-fn: pending_candidates_for_asset@588 --> | 588 | asset → 候选克隆 vec；只取该资产未终结候选，按原 sequence 再 candidate ID 排序，避免字符串 ID 的 10/2 排序问题及跨异步持借用。 |
| `ReferenceForkTracker::summary` <!-- source-fn: summary@607 --> | 607 | raw summary、生成时间 → reference-fork summary；验证 raw_summary_bound 后才扣减有分类的 reconciled 数，并要求无悬而未决/失败及最新轮 resolved 才 pass。返回独立 acceptance_v2，不修改原 summary。 |
| `ReferenceForkTracker::counts` <!-- source-fn: counts@686 --> | 686 | self → 分类 counts；遍历候选饱和累计，未终结算 pending，Reconciled 但无可解释分类的异常状态改计 invalid、不给 benefit。 |
| `eligible_candidate_identity` <!-- source-fn: eligible_candidate_identity@733 --> | 733 | event、inspection → condition/timestamp 或 track error；检查完整可信输入与 outcome 一致，独立重算 REST hash，核对所有身份/版本/时间/hash 关联及 WS≠REST，不做网络 IO。 |
| `validate_reconciliation_payload` <!-- source-fn: validate_reconciliation_payload@804 --> | 804 | candidate、决定 → Result<()>；Reconciled 必须有 proof，重算候选/收敛/tail REST hash、重验链分类、唯一对应 reason 及递进坐标并调用 manifest 检查，任项失败 InvalidProof。非 Reconciled 带 proof 则 UnexpectedProof，无 proof 合法。 |
| `reference_evidence_manifest_matches` <!-- source-fn: reference_evidence_manifest_matches@923 --> | 923 | candidate、proof、决定时间 → bool；解码双 gate/asset，要求归档、root/tail 和所有元数据存在，再核对上述 manifest 多层 fence、版本、路径、持久化及范围条件。匿名 `state_verified` 闭包核对同步 hash 与 recovery token；任何缺失/不一致直接 false，不访问 Redis/文件。 |
| `valid_sha256_hex` <!-- source-fn: valid_sha256_hex@1154 --> | 1154 | 字符串 → bool；只允许 64 字节小写十六进制，供 archive payload 摘要格式校验，不计算摘要。 |
| `JsonlWriter::new` <!-- source-fn: new@1215 --> | 1215 | 任意 Write → wrapper；不打开/截断/追加文件，调用者负责底层打开模式。 |
| `JsonlWriter::write_record` <!-- source-fn: write_record@1220 --> | 1220 | 可序列化记录 → Result<()>；写紧凑 JSON、换行并 flush，每阶段错误即传播，失败可留下部分字节，不重试或回滚。 |
| `JsonlWriter::into_inner` <!-- source-fn: into_inner@1232 --> | 1232 | 消费 wrapper → 原 Write；直接交还所有权，不额外 flush，前次成功 write_record 已 flush。 |

### 内嵌测试与 helper

以下 helper 为纯内存夹具；测试无参数、返回 `()`，断言或 fixture `expect/unwrap` 失败会 panic，不代表调用真实服务。

| 函数 | 行号 | 输入 → 输出；具体构造或验证 |
| --- | --- | --- |
| `tests::candidate_rest_book` <!-- source-fn: candidate_rest_book@1261 --> | 1261 | 无输入 → 固定同时间戳 REST book；从 JSON 构造 bid size=7 的簿并重算 hash，供可信候选与 proof 对照。 |
| `tests::drift_inspection` <!-- source-fn: drift_inspection@1280 --> | 1280 | checked_at → Drift/Mismatch inspection；构造双方可信、view bid size=9 与 REST=7、共同 timestamp、view version 42 和 producer/root locator，原 WS 链仅强尾。 |
| `tests::validation_event` <!-- source-fn: validation_event@1361 --> | 1361 | inspection → sequence/round=1 的 event；克隆 outcome 并附 Started continuity，固定 run ID 使 tracker 关联可验证。 |
| `tests::reference_fork_proof` <!-- source-fn: reference_fork_proof@1383 --> | 1383 | 无输入 → 合法 upstream-fork proof；构造更高 timestamp 收敛 REST、view 42→43→44、同 producer/recovery/epoch、归档和双 gate/asset、稳定 index/journal/raw 范围及唯一重放链。只是内存见证，不写所填证据路径。 |
| `tests::expired_drift_inspection` <!-- source-fn: expired_drift_inspection@1616 --> | 1616 | 无输入 → 在 5100ms 检查的 inspection；在强 WS 尾之前放 REST hash 派生 prefix，窗口 `[100,5100)`，因此原观察正好在失效边界。 |
| `tests::expired_reference_fork_proof` <!-- source-fn: expired_reference_fork_proof@1640 --> | 1640 | 无输入 → expired-prefix proof；从基础 proof 改成双方完整链与唯一索引/条目见证，原链与重放 proof 时钟分离，并将收敛、gate、publication/fence 后移以保持合法。 |
| `tests::raw_summary_with_recovered_latest_round` <!-- source-fn: raw_summary_with_recovered_latest_round@1695 --> | 1695 | 无输入 → 严格 summary；第一轮 Drift，第二轮 Exact 且覆盖完整，故最新轮恢复但历史 drift 仍 1、strict pass 仍 false。 |
| `tests::assert_reference_proof_rejected` <!-- source-fn: assert_reference_proof_rejected@1713 --> | 1713 | 待测 proof → `()`；建立合法候选后按 upstream reason 尝试 Reconciled，断言得到 InvalidProof，供多种篡改复用。 |
| `tests::evidence_manifest_and_tail_tampering_cannot_upgrade_a_candidate` <!-- source-fn: evidence_manifest_and_tail_tampering_cannot_upgrade_a_candidate@1734 --> | 1734 | 无参数测试；分别篡改 tail 数量、第二 gate producer、ingress fence、摘要长度、root locator 和读取时间，逐一断言不能升级候选。 |
| `tests::range_manifest_versions_fields_and_coordinates_fail_closed` <!-- source-fn: range_manifest_versions_fields_and_coordinates_fail_closed@1774 --> | 1774 | 无参数测试；遍历旧 schema、错误 scope/from、空范围、错误记录数/hash/物理行、传统非零 seek 和中间段未封口等；另删除必需 manifest/range 字段确认反序列化直接失败。 |
| `tests::candidate_and_imported_report_recompute_rest_summary_hash` <!-- source-fn: candidate_and_imported_report_recompute_rest_summary_hash@1863 --> | 1863 | 无参数测试；篡改 REST 深度而保留旧 hash，分别验证候选创建拒绝 UntrustedInspection、已存候选被篡改后决定拒绝 InvalidProof，可信标志不能替代重算。 |
| `tests::reconciled_projection_never_rewrites_raw_drift_or_strict_acceptance` <!-- source-fn: reconciled_projection_never_rewrites_raw_drift_or_strict_acceptance@1908 --> | 1908 | 无参数测试；Pending 不通过，合法 upstream proof 后 v2 effective drift=0 且 pass，而原 event/raw summary 完全不变、strict drift=1 且不通过，分类计数独立正确。 |
| `tests::expired_prefix_projection_revalidates_witness_and_preserves_raw_drift` <!-- source-fn: expired_prefix_projection_revalidates_witness_and_preserves_raw_drift@1964 --> | 1964 | 无参数测试；用过期 prefix 见证终结候选，足够新 raw summary 下仅 expired 分类获益、effective drift 清零，原 strict drift 保留。 |
| `tests::assert_expired_proof_rejected` <!-- source-fn: assert_expired_proof_rejected@1996 --> | 1996 | proof、reasons → `()`；构造过期候选后尝试 Reconciled，统一断言 InvalidProof，便于测试索引/链/原因篡改。 |
| `tests::expired_prefix_witness_multiplicity_indices_entries_and_reason_fail_closed` <!-- source-fn: expired_prefix_witness_multiplicity_indices_entries_and_reason_fail_closed@2017 --> | 2017 | 无参数测试；重复重放匹配态、空链、错误 candidate index、错误选中条目及上游 fork reason 均被拒绝，证明消费者不能相信冗余坐标或分类标签。 |
| `tests::absent_locator_candidate_roundtrips_its_actual_serialized_inspection_shape` <!-- source-fn: absent_locator_candidate_roundtrips_its_actual_serialized_inspection_shape@2068 --> | 2068 | 无参数测试；移除 locator 后仍可保留候选，外层两个字段序列化为 null，inspection 内可选 locator 字段省略而 reason 保留，JSON 往返与原 candidate 相等。 |
| `tests::duplicate_wrong_asset_and_stale_records_cannot_upgrade_candidate` <!-- source-fn: duplicate_wrong_asset_and_stale_records_cannot_upgrade_candidate@2106 --> | 2106 | 无参数测试；重复原 event、错 asset、早于创建的决定分别拒绝，合法 Pending 可追加、合法 proof 可终结，换新 ID 也不能再次终结。 |
| `tests::pending_query_is_asset_scoped_unfinalized_and_sequence_sorted` <!-- source-fn: pending_query_is_asset_scoped_unfinalized_and_sequence_sorted@2167 --> | 2167 | 无参数测试；以 10 再 2 顺序创建，查询结果按 2/10 排序，其他资产为空；将 2 终结为 Invalid 后只返回 10。 |
| `tests::invalid_unresolved_and_legacy_summaries_remain_fail_closed` <!-- source-fn: invalid_unresolved_and_legacy_summaries_remain_fail_closed@2213 --> | 2213 | 无参数测试；Invalid/Unresolved 不获扣减，过旧或不足检查数的 raw summary 无法绑定，缺 acceptance_v2 的旧 JSON 仍可读但不通过。 |
| `tests::wrong_inspection_asset_is_rejected_without_candidate_or_benefit` <!-- source-fn: wrong_inspection_asset_is_rejected_without_candidate_or_benefit@2287 --> | 2287 | 无参数测试；仅将 snapshot asset 改错，即使 outcome 与 event 仍相等也拒绝候选关联；原 event 仍可序列化为 DRIFT/MISMATCH。 |

## 阅读与验证提示

优先对照 `model.rs` 的 record 字段、`validator.rs` 的可信位定义及 `reconciliation.rs::validate_reference_fork_classification`。CLI `main.rs` 负责以 append 打开输出文件并串联 proof 运行时；本文件 tracker 本身仅维护内存，不独立证明磁盘 bytes 或 Redis 现状。可运行 `cargo test -p pm-validator --lib report::tests`、`cargo test -p pm-validator --test validator`（本任务只列不运行）。
