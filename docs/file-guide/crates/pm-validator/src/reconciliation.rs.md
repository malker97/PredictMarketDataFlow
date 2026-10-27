# `crates/pm-validator/src/reconciliation.rs`

源码：[reconciliation.rs](../../../../../crates/pm-validator/src/reconciliation.rs)，基线 `c676e9e`。

## 职责与关联

本文件是 reference-fork 的纯、fail-closed 回溯证明器：接收文件系统 adapter 已采集的 bounded raw/index/journal 子集、稳定前缀 witness，以及两次 Redis gate/asset 读，独立重放订单簿，证明历史同时间戳不同 hash 的候选和更高时间戳 exact 收敛。它不自行读 Redis、不扫描磁盘、不写报告；`evidence_io.rs` 负责取证，`main.rs` 负责队列/重试/append-only 决策，`report.rs` 的 tracker 消费证明。

成功只产出可追加的 proof；失败返回稳定 reason，不改变原始 DRIFT 或 strict 判定。预检只是**负向筛选**：提前拒绝确定不可用的 Redis/candidate 材料，绝不能代替第二次读、文件前缀复核或独立 replay。集成测试见 [tests/reconciliation.rs](../tests/reconciliation.rs.md)。

## 主要类型与约束

| 类型组 | 结构、序列化与不变式 |
|---|---|
| schema/retention 常量 | evidence v1、view v2、proof manifest v3；verified WS prefix retention 为 64，链长度**达到** 64 即视为可能截断，不能据缺失历史证明 upstream。 |
| `ReferenceEvidenceGateState` / `ReferenceEvidenceGate` | snake_case Invalid/Ready；source、producer、publication、global invalidation、raw gap、writer health 构成源级授权。gate 必须 Ready、writers healthy=true、具备 gap epoch，且 publication 位于 proof end 与自身读完成时间之间，年龄不超过 freshness。 |
| `ReferenceRecoveryToken` / `ReferenceIngressFence` | incarnation/revision 锁定恢复 episode；started_at_ms/ingress_seq 锁定采集时无跨 publication 的输入帧。fence 必须严格晚于 convergence 检查时间，raw ingress started/completed 都等于该 fence。 |
| `ReferenceSyncState` / `ReferenceBookState` | tagged `kind` 的 Synced/Pending/Dirty/Resyncing 加 timestamp、calculated/verified hash、recovery token；可证明区间不得跨 Dirty/Resyncing，新 root 的 before 可在区间外。 |
| `ReferenceLineageStatus` / `ReferenceLineageDescriptor` | Complete/Incomplete，是否截断、producer run、connection generation、root/tail causal/raw、max raw、gap epoch、两端状态。所有必需 Option 必须存在且范围合法，不能靠缺字段猜测完整性。 |
| `RawRecordingCheckpoint` / `ReferenceJournalCheckpoint` | 文件路径、accepted/persisted 序号、writer alive、raw ingress/gap；两个 writer 都必须存活，accepted=persisted 且覆盖 lineage，说明捕获时已经 drain。 |
| `ReferenceEvidenceDocument` | view/asset/condition/producer、发布时间、timestamp/hash、recovery、global epoch、fence、lineage、journal checkpoint 的 per-asset 描述；不能单凭这个 Redis 描述代替 raw replay。 |
| `ReferenceAssetRead` / `ReferenceRetiredArchiveIdentity` | atomic top/snapshot/evidence 加可选 immutable retired archive identity；archive 必须匹配候选冻结 producer/root、source、view version/publication 和合法 SHA256 拼写。缺 archive 为 awaiting；内部损坏为 invalid。这里只验证 identity 和摘要格式，外层真实字节摘要由取证 adapter 形成。 |
| `RawIndexRecord` / `RawPhysicalRecord` | index 把 run-local raw id 映射到 segment/line/SHA1；physical 保存精确 JSON 字节（不含换行）。每个映射必须在稳定范围内，并以 exact bytes 重算 SHA1。 |
| `RawRecordingReceipt` / `WsCausalContext` / `RestCausalContext` / `ReferenceCausalContext` | receipt 关联 run/raw id/gap；WS 另有 generation、frame/event/asset ordinal，REST 有 generation；context 用 tagged `kind`/`value` 序列化。证明实际依据 raw id/event ordinal 和连续性，不将任意 ordinal 本身当独立授权。 |
| `ReferenceMutationSource` / `ReferenceDisposition` / `ReferenceJournalRecord` | snake_case 来源与 disposition，记录 before/after、身份、seq、context、barrier。只允许自足 WS book 或 REST resync 做 verified root；区间内允许严格限定的 WS mutation/quiet finalize，barrier、订阅变化、audit recovery、target refresh 禁止跨越。 |
| `SequentialScanCoverage` / `RawTargetEvent` / `ReferenceEvidenceScan` | coverage 表明扫描起止、完整性和保留数量；scan 包含 epoch mode、index/journal/raw segment 稳定范围及仅目标相关记录。全局连续性依靠 scanner witness，不要求把整个历史都装入内存；目标 raw 事件集合必须与 journal WS 映射集合精确相等。 |
| `StableRangeWitness` | 是 model `ReferenceForkRangeWitness` 的重导出；绑定设备/inode、捕获范围、两次文件长度/摘要。允许范围外 append，不允许 truncate、replace 或既有范围变更。 |
| `ReferenceForkObservation` / `ReferenceForkConvergence` | observation 冻结候选 timestamp/hash、view、snapshot publication、完整 bounded chain 与 REST；convergence 冻结后续 event/sequence/round/time/version/REST。收敛时间、版本与交易所时间戳必须更高，evidence version 还须高于 convergence。 |
| `ReferenceForkVerificationInput` / `ReferenceForkPreflightInput` | 全量输入含两次 gate/asset、各读完成时间、verified time、scan 与两观测；preflight 仅借用首次读及观测，不含文件证据，成功不授权 reconciliation。 |
| `ReconciliationFailureReason` / `ReferenceForkVerification` | 有序 reason enum 映射稳定 snake_case；结果是 boxed proof 或原因集合。本实现遇首个失败即封装单元素集合，调度层再区分 invalid/不可恢复 unresolved/可重试。 |
| 内部投影 | `SemanticGate` 提取语义授权，不要求两次 gate publication 完全相同；`CompleteLineage` 消除 Option；`CandidateReplayMatch` 保存每个命中的 causal seq/链；`ReplayResult` 含候选 multiplicity、收敛位置及 tail book；`ComputedClassification` 区分 upstream 与 expired prefix，索引不能直接信任序列化结果。 |

### 核心证明链

按顺序校验双 gate 时间和语义、两次 asset 完全相等、退休归档 identity、view/evidence/checkpoint、文件稳定范围、raw/index 摘要映射、journal 连续性、raw-to-journal 完整性，再执行候选自验与重放。重放从可验证 root 出发，逐条比较 before/after，匹配唯一候选及其之后的 exact convergence，最后核对 materialized tail 深度、best prices、hash 和链尾约束，并输出 manifest 与 replay-derived REST response。

分类需要候选冻结链和独立 replay 候选链同时完整：两侧都没有 REST hash 历史前缀才能叫 upstream；两侧各恰好一次命中且为合法派生授权前缀，才可能叫 expired authorized prefix。TTL 必须正好 5000ms，`checked_at < valid_until` 仍有效、不能回溯豁免；等于 deadline 才算过期。普通已验证 batch prefix 不能冒充 derived prefix；空链、截断链、重复候选、单侧命中一律 fail closed。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `ReferenceBookState::verified_hash` <!-- source-fn: verified_hash@98 --> | 98 | self → Option &str | 仅 last_verified、calculated 和 Synced 中的 hash 三者相等时返回借用 hash；Pending/其他状态或缺字段返回 None。 |
| `ReferenceCausalContext::raw` <!-- source-fn: raw@255 --> | 255 | self → &receipt | 统一从 WS 或 REST variant 提取原始录制 receipt，不复制或修改上下文。 |
| `ReferenceCausalContext::connection_generation` <!-- source-fn: connection_generation@262 --> | 262 | self → u64 | 提取两类 context 的连接代次，供 journal 连续性绑定。 |
| `ReconciliationFailureReason::code` <!-- source-fn: code@466 --> | 466 | reason → 静态字符串 | 对每个失败枚举穷尽映射稳定 snake_case，用于 append-only JSONL 与自动化消费；无分配、无 I/O。 |
| `ReferenceForkVerification::unresolved` <!-- source-fn: unresolved@526 --> | 526 | reason → verification | 把单一失败原因装入 BTreeSet，形成失败结果，不将缺证伪装成成功或丢原因。 |
| `preflight_reference_fork` <!-- source-fn: preflight_reference_fork@579 --> | 579 | 借用首次 Redis/候选材料 → Result<()> | 重用 gate、archive、asset、时间、candidate chain、REST 自验与 convergence 检查；root timestamp 明确大于 candidate 才报 CandidateNotFound。无文件 I/O，无法比较的 timestamp 不足以提前证明缺候选，后续仍须全量验证。 |
| `verify_reference_fork` <!-- source-fn: verify_reference_fork@625 --> | 625 | 全量输入引用 → verification | 调用内部严格 verifier，成功装箱 proof，失败封装 unresolved；不修改调用者观测。 |
| `verify_reference_fork_inner` <!-- source-fn: verify_reference_fork_inner@632 --> | 632 | 全量输入 → Result proof | 执行整条校验/重放链，要求恰好一个 candidate 与其后的 exact convergence，并校验 tail；成功组装 manifest v3、range/coverage、分类和各版本/序号/hash/witness，序列化失败亦拒绝。 |
| `build_reference_fork_classification` <!-- source-fn: build_reference_fork_classification@767 --> | 767 | observation、replay candidates → Result classification | 冻结两侧链后重新计算分类；expired 时保存经过检查的命中 index/entry，索引转换失败报 PrefixMetadataInvalid。 |
| `validate_reference_fork_classification` <!-- source-fn: validate_reference_fork_classification@831 --> | 831 | classification validation 输入 → Result<()> | 消费 proof 时重算分类，先绑定 candidate publication/chain、唯一 replay 状态和 causal seq；序列化 enum、选中索引和 entry 必须与重算相同，不能只相信标签。 |
| `compute_reference_fork_classification` <!-- source-fn: compute_reference_fork_classification@883 --> | 883 | 双链 witness、candidate time/timestamp、两 hash → Result 内部分类 | 要求唯一 replay 状态并验证两链；在非尾部查 REST hash，两边零命中为 upstream，各一命中须均为派生前缀且候选授权已过期。多命中/单侧命中为 classification mismatch，仍授权、元数据非法各自报错。 |
| `validate_candidate_classification_input` <!-- source-fn: validate_candidate_classification_input@957 --> | 957 | observation → Result<()> | preflight 可独立检查候选链及 REST 前缀唯一性；若命中要求合法 derived TTL、creation 不晚于 snapshot/check、授权已结束，提前阻止危险扫描。 |
| `validate_classification_chain` <!-- source-fn: validate_classification_chain@998 --> | 998 | chain、候选 timestamp/hash、可选 publication → Result<()> | 拒绝空链或达到 retention 上限、非同 timestamp、非法 SHA1、相邻重复 hash、不成对授权 metadata。派生项校验 TTL/发布时间；tail 必须等于 ws hash 且不带派生授权字段。 |
| `validate_derived_entry` <!-- source-fn: validate_derived_entry@1034 --> | 1034 | entry → Result<()> | created 和 valid_until 都必须存在，且 checked subtraction 恰为 5000；溢出、逆序或其他 TTL 都报 metadata invalid。 |
| `validate_matched_derived_entry` <!-- source-fn: validate_matched_derived_entry@1047 --> | 1047 | entry → Result<()> | 两授权字段全无时明确报 IntraBatchPrefix，否则转 derived 校验，防止普通在线已验证前缀被误称过期授权。 |
| `validate_gates` <!-- source-fn: validate_gates@1056 --> | 1056 | input、两 gate、proof end → Result SemanticGate | 检查 read1 ≤ read2 ≤ verified time，分别按各自 read completion 校验 freshness；producer/gap/global epoch 不变，publication 不倒退。允许 gate 在长扫描期间正常续发，不拿 scan 结束时间追溯判首次 gate stale。 |
| `validate_gate` <!-- source-fn: validate_gate@1093 --> | 1093 | source、read time、freshness、gate、proof end → Result token | 要求 schema/source/Ready/健康和 gap 完整，publication 不早于 convergence、不晚于 read，读时年龄不超限；分别返回 unsupported、changed、not ready、time invalid 或 stale。 |
| `validate_retired_archive` <!-- source-fn: validate_retired_archive@1125 --> | 1125 | asset read、候选冻结 identity、gate → Result<()> | 必须存在 archive，逐项绑定 nested schemas、asset/condition、producer/root、非零 archive/version/publication 和 SHA256 格式。不可变 bundle 损坏为 RetiredEvidenceInvalid；bundle 正确但当前 gate producer 切换为 GateChanged，可由调度层重试。 |
| `validate_evidence_gate_time` <!-- source-fn: validate_evidence_gate_time@1179 --> | 1179 | evidence、gate、convergence time → Result<()> | fence 要严格晚于 convergence，evidence publication 不早于 fence，gate publication 不早于 evidence；失败统一 GateTimeInvalid。 |
| `validate_asset_read` <!-- source-fn: validate_asset_read@1193 --> | 1193 | atomic read、身份、gate → Result(top,snapshot,evidence,lineage) | 检查 schema、Synced、top/snapshot/evidence 的身份/时间/hash/version/publication 完全绑定，完整未截断 lineage、同 producer/epoch、drained 健康 checkpoint 与 ingress fence。root/tail 自验及 recovery token 必须一致；缺失/异常按阶段返回明确错误，成功只借用原文档。 |
| `validate_stable_prefixes` <!-- source-fn: validate_stable_prefixes@1341 --> | 1341 | scan → Result<()> | 对 index、journal 与 raw segment ranges 调 model 范围验证；任何不稳定/模式不兼容即 StablePrefixChanged，范围外 append 可允许。 |
| `validate_raw_evidence` <!-- source-fn: validate_raw_evidence@1353 --> | 1353 | scan、evidence、lineage → Result raw-id map | 检查 epoch 路径、完整 sequence coverage 与保留数，拒绝重复物理位置/raw id、错误 run/gap/schema。逐映射检查 segment 范围、exact bytes SHA1 与 RecordingLine schema，并要求 root/max raw 存在；无真实文件读取。 |
| `managed_epoch_path` <!-- source-fn: managed_epoch_path@1440 --> | 1440 | path、run id → bool | 只接受绝对且无 ParentDir/CurDir component 的 managed recording 路径：`.pm-recording-v1/<source>/epochs/epoch-<20位正u64>-<run>/<source>.jsonl`；仅做词法结构检查，不执行 canonicalize 或证明 symlink 安全。 |
| `validate_journal` <!-- source-fn: validate_journal@1484 --> | 1484 | scan、evidence、lineage → Result 记录引用列表 | 验证覆盖、序号唯一/排序/边界和只保留目标 lineage；禁 barrier/重建 root，检查 condition、generation、raw receipt 与 recovery token 及相邻 before/after 链。quiet finalize 可无 raw context，其余缺 context 拒绝；最终 after 必须等于声明 tail。 |
| `validate_raw_to_journal_completeness` <!-- source-fn: validate_raw_to_journal_completeness@1616 --> | 1616 | scan、目标 journal、evidence、lineage → Result<()> | 将 journal WS context 转 raw event 集，与 scanner 的目标集合精确比较并检查重复/范围；再解码 retained WS payload 检查每个影响目标的事件都有映射，阻止未应用/未记 barrier 的已持久化事件被跳过。 |
| `frame_events` <!-- source-fn: frame_events@1680 --> | 1680 | MarketEventFrame → Vec &event | 单事件包装成一元素列表，batch 保留原顺序与 ordinal，供完整性检查使用。 |
| `event_requires_target_journal` <!-- source-fn: event_requires_target_journal@1687 --> | 1687 | event、asset、condition → bool | 按事件种类判断是否影响目标：book/tick、price change、市场级 last trade、resolution 均有明确身份规则；BestBidAsk/NewMarket 不要求目标 journal。resolution 无资产列表时按 market，非空时按 asset 成员。 |
| `replay_lineage` <!-- source-fn: replay_lineage@1712 --> | 1712 | raw map、journal、evidence、lineage、input → Result replay | 重建 root 并检查 root after，逐记录比较 before、应用、比较 after；跟踪历史最大 raw recv time并观察 candidate/convergence，最后要求到达声明 tail。返回至多两个 candidate 命中用于歧义判断，以及独立 tail book。 |
| `observe_replay_state` <!-- source-fn: observe_replay_state@1770 --> | 1770 | book、seq、max recv、input、可变命中状态 → Result<()> | 仅在 raw 时间不晚于观测毫秒 cutoff 且 timestamp/verified hash 对应时记录自验 candidate；重复命中保留 multiplicity、清除 convergence。仅唯一候选之后、收敛 cutoff 内且全量 REST exact 时记录 convergence seq，绝非 last candidate wins。 |
| `replay_root` <!-- source-fn: replay_root@1822 --> | 1822 | root record、raw map、evidence → Result OrderBook | 从确切 raw/event ordinal 重建 WS Book，或从 RestResync/Rest context 的自验 RestBook 重建；身份、recording kind、verified view 必须成立，其他来源一律 ReplayFailed。 |
| `apply_record` <!-- source-fn: apply_record@1871 --> | 1871 | 可变 book、record、raw、evidence → Result<()> | 无 context 的 quiet finalize 直接调用 batch finalize；其余要求 WS context 与对应 source/event。WS book 必须原本 Synced、VerifiedMutation 且 checked apply 确认可验证，价格/tick/last trade 使用订单簿原有 API，最终身份不能切换；后续 state 检查约束实际结果。 |
| `ws_event_at` <!-- source-fn: ws_event_at@1927 --> | 1927 | decoded raw、event ordinal → Result event | raw kind 必须 WsEvent，解码 single/batch 后按 ordinal 返回事件；single 只允许 ordinal 0，越界或解码失败拒绝。 |
| `raw_recv_ts` <!-- source-fn: raw_recv_ts@1946 --> | 1946 | record、raw map → Option u64 | 沿 context receipt 找原始 recv_ts_us，quiet finalize 等无 context 返回 None，不虚造接收时间。 |
| `state_matches_book` <!-- source-fn: state_matches_book@1957 --> | 1957 | 声明 state、replayed book → bool | 比较 timestamp、重算 hash 与 Synced/Pending 字段；Pending 要无 last verified，Dirty/Resyncing 永不匹配。recovery token 连续性由 journal 校验另行保证。 |
| `validate_materialized_tail` <!-- source-fn: validate_materialized_tail@1995 --> | 1995 | top/snapshot/evidence/lineage、replay book、tail 类型 → Result<()> | 比较 verified hash/timestamp、完整深度、best bid/ask 与 tail state。full WS book mutation 应清空在线链；空链只在 replay 本身也空且 root-only 或该 full-book tail 情形允许，否则校验链尾 timestamp/hash/无派生 metadata；不声称逐项比较整个尾链。 |
| `validate_candidate_input` <!-- source-fn: validate_candidate_input@2039 --> | 2039 | observation → Result<()> | REST 的 asset/condition/timestamp 必须对应 WS 且 hash 不同，再重算 REST hash；错误区分 NotSameTimestampMismatch 与 RestNotSelfVerified。WS 候选自验由 replay 完成。 |
| `validate_convergence_input` <!-- source-fn: validate_convergence_input@2059 --> | 2059 | observation、convergence、evidence version → Result<()> | 要求 checked time、非零 view version 和数值交易时间戳严格更高；REST 身份与自验 hash 正确，evidence version 还要大于 convergence version，不能以同版本陈旧描述作证。 |
| `checked_at_cutoff_us` <!-- source-fn: checked_at_cutoff_us@2087 --> | 2087 | checked_at 毫秒 → u64 微秒 | 用饱和算术得到该毫秒末尾 `((ms+1)*1000)-1`，避免漏掉同一毫秒内先收到的数据。 |
| `book_exactly_matches_rest` <!-- source-fn: book_exactly_matches_rest@2094 --> | 2094 | replay book、REST → bool | 比较身份、时间、min size/tick/neg risk/last trade、全买卖深度、重算 hash 与 verified hash；不能只凭 hash 字符串认为 exact。 |
| `replay_orderbook_response` <!-- source-fn: replay_orderbook_response@2111 --> | 2111 | replay book、evidence → Result REST response | 从 replay 深度和实际元数据生成完整响应，缺必要元数据为 ResponseMetadataMismatch；重算 hash 必须等于 evidence，否则 ResponseHashMismatch。 |
| `compare_decimal_timestamps` <!-- source-fn: compare_decimal_timestamps@2141 --> | 2141 | 两字符串 → Option Ordering | 分别解析 u128 再比较，非数值/溢出返回 None，使严格更高判定不能误通过。 |
| `valid_sha1_hex` <!-- source-fn: valid_sha1_hex@2147 --> | 2147 | 字符串 → bool | 要求 40 字节且仅数字或小写 a-f，不接受大写或宽松格式。 |
| `valid_sha256_hex` <!-- source-fn: valid_sha256_hex@2155 --> | 2155 | 字符串 → bool | 要求 64 字节小写十六进制；是格式检查，不自行计算 archive JSON SHA256。 |
| `reference_raw_sha1` <!-- source-fn: reference_raw_sha1@2172 --> | 2172 | 原始字节 → 小写 SHA1 String | 本地实现 padding、80轮压缩和 digest 格式化，用于精确 raw sidecar 完整性；会复制输入用于 padding，不是密码学信任根，标准空串/abc 向量由集成测试覆盖。 |

## 阅读与验证提示

- 从 `preflight_reference_fork` 看廉价拒绝，再读 `verify_reference_fork_inner` 的完整顺序；raw scanner 与 Redis ROLE/归档字节校验请查 `evidence_io.rs`，不要把纯 verifier 的输入当作自动可信的外部数据。
- 本地验证命令（本次文档任务不运行）：`cargo test -p pm-validator --test reconciliation`、`cargo test -p pm-validator --bin pm-validator`、`git diff --check`。
- 无内嵌测试；全部本文件函数（含私有方法和 const `code`）均在上表。失败顺序意味着修改多个字段的 fixture 可能先返回较早阶段原因；不能由单条 reason 推断其他材料已经合法。proof 是审计附录，不是对实时订单簿、当前健康、历史 strict 失败的改写授权。
