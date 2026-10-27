# `crates/pm-validator/tests/reconciliation.rs`

源码：[reconciliation.rs](../../../../../crates/pm-validator/tests/reconciliation.rs)，基线 `c676e9e`。

## 职责与关联

这是 `pm-validator` 纯 reconciliation API 的集成回归，不是生产任务调度器。它使用真实 `pm_orderbook::OrderBook` 生成状态、hash 和派生前缀，手工组装 Redis 双读/退休归档 identity、稳定范围、raw index 与 journal，调用 `preflight_reference_fork` 和 `verify_reference_fork`，检查成功证明及 fail-closed 原因。

与 [生产证明器](../src/reconciliation.rs.md) 一一呼应：预检只能节省无意义扫描，完整 proof 仍要求独立 replay、唯一候选、完整双链、退休归档、较高 exact 收敛、稳定前缀、drained checkpoint 和 ingress fence。与 [入口测试](../src/main.rs.md) 的区别是本文件不测试运行轮次、重试 channel、soft-limit 调度或真实 Redis/文件 adapter；它只测纯验证边界，没有实际服务请求和文件读写。

## 主要类型与约束

- 固定测试身份 `ASSET`、`CONDITION`、`RUN`、`GENERATION=7` 用于跨文档绑定；都是 fixture，不是线上实例。未声明新业务类型，使用生产模型。
- 主 fixture 从自验 REST root（timestamp 100，ask size 5）出发，经 timestamp 110 的 WS candidate（ask size 6），与同 timestamp REST（size 7）分叉，最终 timestamp 120/size 8 exact 收敛。各步真实执行订单簿 API，保存 before/after、recovery 与 verified chain，再形成 raw bytes/index/causal journal。
- `prefix_count` 控制 candidate 前的同 timestamp 历史；`derived_prefix` 使前缀处于 pending 并由 quiet finalize 派生授权。无授权 metadata 的普通 verified prefix 不能叫 upstream；到保留容量的链不能靠“看不见前缀”得出无前缀。
- 默认 gate freshness 按每次读完成时间判断，不按长扫描后的 verified time追溯；默认稳定 witness 允许文件在捕获范围之外继续 append，但 inode/范围摘要必须一致。
- 所有失败测试保持 fail closed：返回 Unresolved 并包含指定 reason；在主程序中这些 reason 可进一步映射成 Invalid、终态 Unresolved 或有限重试。本文件不把纯 API 的 Unresolved 等同于所有场景都应重试。
- 测试允许追加 reconciled proof，但不改写原始 DRIFT/strict 判定，也不代表真实 filesystem/Redis 证据已被获取。archive payload SHA256 和 stable range digest 在 fixture 中是合成 witness，真实字节验证由 `src/evidence_io.rs` 负责。

## 函数逐项说明

### fixture、断言与扰动 helper

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `price` <!-- source-fn: price@31 --> | 31 | 字符串 → Price | 解析定点价格，fixture 非法即 expect panic，避免用浮点近似构造 hash。 |
| `size` <!-- source-fn: size@35 --> | 35 | 字符串 → Size | 解析订单数量，失败 panic；用于盘口与元数据的精确数值。 |
| `book` <!-- source-fn: book@39 --> | 39 | timestamp、ask size → REST book | 生成固定身份、一档买卖盘和完整交易元数据，最后重算 summary hash；不可 hash 的 fixture 会 panic。 |
| `change` <!-- source-fn: change@62 --> | 62 | timestamp、ask size、hash → PriceChangeEvent | 构造同 condition/asset 的单卖档变化，附期望 hash，best bid/ask 留空；供真实 OrderBook apply 使用。 |
| `state` <!-- source-fn: state@78 --> | 78 | OrderBook 引用 → ReferenceBookState | 投影 Synced/Pending、timestamp、重算/verified hash 和 recovery token；Dirty/Resyncing 意味 fixture 不可重放而 panic，不伪造合法状态。 |
| `stable_prefix` <!-- source-fn: stable_prefix@112 --> | 112 | records → StableRangeWitness | 构造相同设备/inode/摘要的捕获范围，第二文件长度更大，显式模拟只在捕获范围外追加。仅生成内存 witness，不读取磁盘。 |
| `raw_line` <!-- source-fn: raw_line@130 --> | 130 | id、recv 微秒、kind、payload → (index, physical) | 序列化真实 RecordingLine，使用 exact bytes 算 SHA1，建立 segment 0、line=id 的 sidecar 映射；序列化失败 panic。 |
| `ws_context` <!-- source-fn: ws_context@156 --> | 156 | raw id → WS causal context | 用固定 run/gap/generation 关联 raw receipt，frame ordinal=id、event/asset ordinal=0，使 journal 可定位唯一事件。 |
| `fixture` <!-- source-fn: fixture@170 --> | 170 | 是否有前缀 → verification input | 将 bool 转 0/1 prefix count，保留无派生授权的普通 fixture 语义。 |
| `fixture_with_prefix_count` <!-- source-fn: fixture_with_prefix_count@174 --> | 174 | prefix 数 → verification input | 委托 `fixture_shape(count,false)`，用于普通前缀与保留容量边界。 |
| `fixture_shape` <!-- source-fn: fixture_shape@178 --> | 178 | prefix count、是否派生 → verification input | 真实执行 root、prefix、candidate、可选 quiet finalize、convergence，记录每步状态与 raw/journal；同步构建 top/snapshot/evidence、checkpoint、退休归档、双 gate/asset 和 coverage。输出完整且可克隆的内存证明输入，构造中的错误即 panic。 |
| `expired_prefix_fixture` <!-- source-fn: expired_prefix_fixture@510 --> | 510 | 无 → verification input | 从一个派生前缀 fixture 出发，把候选检查放在授权到期点 5100ms，冻结 snapshot publication 与 created=100/valid_until=5100，并整体移动收敛/证据时间。 |
| `retime_fixture_after_expired_candidate` <!-- source-fn: retime_fixture_after_expired_candidate@526 --> | 526 | 可变 input → () | 同步移动 convergence、两 asset publication/archive/fence、两 gate publication/read 和 verified 时间，避免只延后候选导致先触发无关时间错误；不改 raw payload。 |
| `assert_unresolved` <!-- source-fn: assert_unresolved@555 --> | 555 | input、预期 reason → () | 调全量 verifier 并要求失败原因集合包含指定枚举；意外 reconciled 时 panic 并打印 proof，防止仅检查“不是预期成功”漏掉错误类型。 |
| `replace_synced_hash` <!-- source-fn: replace_synced_hash@569 --> | 569 | 可变 state、hash → () | 同时修改 calculated、last verified 和 Synced 内部 hash，制造内部自洽但与独立 replay 不符的伪证。 |
| `preflight` <!-- source-fn: preflight@577 --> | 577 | full input → Result<()> | 借用首次 gate/asset、冻结候选与收敛组装生产 preflight 输入；不会偷偷带入第二读或 scan，让测试能区分预检与全量验证。 |
| `append_persisted_unjournaled_event` <!-- source-fn: append_persisted_unjournaled_event@591 --> | 591 | 可变 input、MarketEvent → () | 在 raw/checkpoint/coverage 范围追加一个已持久化目标事件，却不增加 journal/lineage apply；同步两份 asset 的 raw accepted/persisted，用于验证 tail 后未应用事件不能被隐藏。 |
| `repeat_candidate_state_with_quiet_finalize` <!-- source-fn: repeat_candidate_state_with_quiet_finalize@629 --> | 629 | 可变 input → () | 插入不改变 candidate 状态的 quiet finalize，后移后续 causal seq并同步 journal coverage/checkpoint/tail；制造两个同样可命中的历史状态，检验歧义拒绝而非选最后一次。 |

### 正向重放、归档与预检回归

下列测试均无参数、返回 `()`，断言失败即 panic；所有扰动只发生在内存 fixture。

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `sha1_matches_standard_vectors` <!-- source-fn: sha1_matches_standard_vectors@666 --> | 666 | 标准空串/abc → () | 固定验证本地 SHA1 输出，保障 sidecar exact-byte digest 的基本实现正确。 |
| `independently_replays_upstream_fork_and_higher_exact_convergence` <!-- source-fn: independently_replays_upstream_fork_and_higher_exact_convergence@678 --> | 678 | 无前缀合法 fixture → () | 要求负预检通过并全量 reconciled，确认 root/candidate/convergence seq 为 1/2/3 且 WS/REST hash 不同，证明回溯不是把候选当 exact。 |
| `retired_proof_replays_ws_book_mutation_with_inherited_metadata` <!-- source-fn: retired_proof_replays_ws_book_mutation_with_inherited_metadata@691 --> | 691 | full-book tail 扰动 → () | 把收敛改成缺交易元数据的 WS book，单独建 root 无法自验，但在旧 book 上继承元数据作为普通 verified mutation 可通过，并要求链清空。进一步拒绝凭空删/造尾链、错误 root disposition/recovery/generation、错误 last trade 与中途切 asset/condition 再切回，防止后续恢复掩盖非法历史。 |
| `preflight_rejects_stale_or_unready_gate_before_scan` <!-- source-fn: preflight_rejects_stale_or_unready_gate_before_scan@856 --> | 856 | stale/Invalid gate → () | 让首次 gate 超 freshness 一毫秒或 state=Invalid，要求预检返回 GateStale/GateNotReady，证明可在昂贵 scan 前阻止确定失败。 |
| `preflight_rejects_missing_or_invalid_asset_evidence_before_scan` <!-- source-fn: preflight_rejects_missing_or_invalid_asset_evidence_before_scan@879 --> | 879 | 缺 archive/evidence、未 drain checkpoint → () | 分别要求 AwaitingRetiredEvidence、RetiredEvidenceInvalid、CheckpointInvalid；缺归档与不可变 bundle 损坏不是同一原因。 |
| `gate_freshness_is_bound_to_each_read_completion_not_scan_completion` <!-- source-fn: gate_freshness_is_bound_to_each_read_completion_not_scan_completion@909 --> | 909 | 延后的第二 gate/read → () | 大幅推迟最终验证但保持各次 gate 在自身 read 时新鲜，仍可 reconciled；仅第二读过期则 GateStale，避免长扫描误判第一次 gate。 |
| `gate_read_time_reversal_and_invalid_retired_identity_fail_closed` <!-- source-fn: gate_read_time_reversal_and_invalid_retired_identity_fail_closed@931 --> | 931 | 时间/归档 identity 扰动 → () | 拒绝 read 时间倒退、错 producer、嵌套 schema、错 root 和坏 SHA256 拼写；当前 gate producer 换代但 archive 仍绑定旧候选时返回 GateChanged，而不是认可新 producer 的授权。 |
| `preflight_marks_a_lineage_root_after_the_candidate_as_absent` <!-- source-fn: preflight_marks_a_lineage_root_after_the_candidate_as_absent@1002 --> | 1002 | root timestamp 扰动 → () | 可数值比较且 root 晚于 candidate 时预检直接 CandidateNotFound；不可比较字符串不能证明缺失，所以预检允许继续，全量 replay 仍是必要条件。 |
| `preflight_reuses_candidate_and_convergence_self_verification` <!-- source-fn: preflight_reuses_candidate_and_convergence_self_verification@1033 --> | 1033 | 伪造 REST hash → () | 分别破坏候选 REST 与 convergence REST 自验，预检就返回 RestNotSelfVerified/ConvergenceNotExact，不能浪费 scan 再检查同一明显错误。 |

### 文件前缀、目标事件完整性与重放阶段

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `append_after_captured_prefix_is_allowed` <!-- source-fn: append_after_captured_prefix_is_allowed@1050 --> | 1050 | 扩大的第二文件长度 → () | 仅把 index/journal/raw 的 second length 放大，保持捕获范围不变，证明正常 append 不妨碍 reconciliation。 |
| `stable_prefix_rejects_truncate_replace_and_prefix_mutation` <!-- source-fn: stable_prefix_rejects_truncate_replace_and_prefix_mutation@1067 --> | 1067 | 三种范围扰动 → () | 分别缩短 journal 文件、变 index inode、改范围摘要，均必须 StablePrefixChanged，不能将替换/修改冒充追加。 |
| `impossible_ranges_and_legacy_raw_seek_fail_closed` <!-- source-fn: impossible_ranges_and_legacy_raw_seek_fail_closed@1083 --> | 1083 | 无效 range/seek → () | 拒绝不可能的 end、legacy raw 非零 seek，以及 epoch 模式下额外不合法 segment 范围，确保新模式不放宽旧完整性约束。 |
| `raw_event_without_causal_apply_is_unresolved` <!-- source-fn: raw_event_without_causal_apply_is_unresolved@1111 --> | 1111 | 多出的目标 ordinal → () | 增加未映射 journal 的 raw target 并同步 retained count，仍应 RawEventUnjournaled，防止只比较数量。 |
| `persisted_target_after_lineage_tail_is_unresolved` <!-- source-fn: persisted_target_after_lineage_tail_is_unresolved@1122 --> | 1122 | tail 后 price change → () | 追加已持久化目标变化但不推进 lineage，要求 RawEventUnjournaled，证明检查覆盖 checkpoint 而非只看已应用 tail。 |
| `persisted_market_resolution_without_barrier_is_unresolved` <!-- source-fn: persisted_market_resolution_without_barrier_is_unresolved@1130 --> | 1130 | tail 后 resolution → () | 追加包含目标 asset 的 MarketResolved，未记 causal barrier/apply 必须 unresolved，不能拿市场已关闭当无关 raw。 |
| `replay_stage_reason_codes_are_stable` <!-- source-fn: replay_stage_reason_codes_are_stable@1149 --> | 1149 | replay reason 枚举 → () | 固定 root、before、after、tail、chain、response metadata/hash 的持久化字符串，保证 append-only 审计/消费方不被命名漂移破坏。 |
| `wrong_root_state_reports_root_stage` <!-- source-fn: wrong_root_state_reports_root_stage@1186 --> | 1186 | 内部自洽的假 root hash → () | 同步 journal root/下一 before/两份 lineage root，绕过表面连续性检查，但独立 raw replay 必须报 ReplayRootStateMismatch。 |
| `wrong_apply_state_reports_transition_after_stage` <!-- source-fn: wrong_apply_state_reports_transition_after_stage@1205 --> | 1205 | 假 mutation after 与下一 before → () | 伪造连续但不符合真实 apply 的状态，要求 ReplayTransitionAfterMismatch，区分 journal 自洽与业务重放正确。 |
| `wrong_materialized_depth_reports_tail_stage` <!-- source-fn: wrong_materialized_depth_reports_tail_stage@1217 --> | 1217 | 双 snapshot 假深度 → () | 同时把两个 snapshot 买档数量改掉，双读仍相同但 replay tail 对不上，必须 ReplayMaterializedTailMismatch。 |
| `wrong_verified_chain_metadata_reports_chain_stage` <!-- source-fn: wrong_verified_chain_metadata_reports_chain_stage@1229 --> | 1229 | 双 snapshot 链尾派生字段 → () | 给正常 tail 填 proof_created_at，要求 ReplayVerifiedChainMismatch，尾部直验状态不可伪装为派生授权。 |

### 前缀分类、歧义与最终闭锁边界

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `prior_verified_ws_prefix_is_not_an_upstream_fork` <!-- source-fn: prior_verified_ws_prefix_is_not_an_upstream_fork@1248 --> | 1248 | 普通 prefix fixture → () | REST hash 已在同 batch 已验证前缀里时返回 IntraBatchPrefix，不能把在线前缀竞态标成上游 fork。 |
| `evicted_verified_prefix_history_fails_closed` <!-- source-fn: evicted_verified_prefix_history_fails_closed@1254 --> | 1254 | 65 个前缀 → () | 候选链可能已发生保留截断，预检和全量 verifier 都必须 PrefixEvidenceTruncated，不能从有限窗口缺失历史推论 upstream。 |
| `expired_derived_prefix_is_separate_from_upstream_and_deadline_is_exclusive` <!-- source-fn: expired_derived_prefix_is_separate_from_upstream_and_deadline_is_exclusive@1264 --> | 1264 | expired fixture/边界时间 → () | 5100ms 等于 valid_until 时允许扫描并分类为 ExpiredAuthorizedPrefix，检查唯一 replay 与命中 index；5099ms 仍授权应拒绝，之后两个更晚观测仍只能分到 expired 而非 upstream。 |
| `expired_prefix_candidate_metadata_fails_closed_before_replay` <!-- source-fn: expired_prefix_candidate_metadata_fails_closed_before_replay@1298 --> | 1298 | TTL/creation/字段对扰动 → () | TTL 非 5000、creation 晚于 check、created/expiry 不成对时，预检直接 PrefixMetadataInvalid，不能靠更晚回溯补救非法授权。 |
| `candidate_and_replay_prefix_matches_must_agree_exactly_once` <!-- source-fn: candidate_and_replay_prefix_matches_must_agree_exactly_once@1332 --> | 1332 | 单侧有 prefix match → () | 分别伪造候选独有匹配或删掉候选而 replay 仍有匹配，必须 PrefixClassificationMismatch；后者可通过负预检，说明仍必须完整 replay 比较双链。 |
| `replay_chain_at_retention_capacity_fails_even_with_short_candidate_chain` <!-- source-fn: replay_chain_at_retention_capacity_fails_even_with_short_candidate_chain@1369 --> | 1369 | 人为缩短候选链 → () | 短候选链通过 preflight，但 replay 侧仍达到容量，应 PrefixEvidenceTruncated，不能只看候选“看起来完整”。 |
| `repeated_replay_candidate_state_is_ambiguous_not_last_match_wins` <!-- source-fn: repeated_replay_candidate_state_is_ambiguous_not_last_match_wins@1383 --> | 1383 | 重复 quiet finalize 状态 → () | 即使两命中 hash/timestamp 相同也必须 CandidateStateAmbiguous，拒绝任意选择最后命中来构造证明。 |
| `empty_candidate_chain_is_missing_evidence_not_a_benefit` <!-- source-fn: empty_candidate_chain_is_missing_evidence_not_a_benefit@1390 --> | 1390 | 清空候选链 → () | 负预检返回 PrefixEvidenceMissing；无历史证据不是“无前缀”的正面证据。 |
| `barrier_resync_or_generation_change_is_unresolved` <!-- source-fn: barrier_resync_or_generation_change_is_unresolved@1403 --> | 1403 | barrier、generation、recovery 扰动 → () | barrier disposition/reason 必须 JournalBarrier；连接换代或 recovery revision 跨步变化必须 JournalContinuityMismatch，不能跨恢复 episode 证明纯上游分叉。 |
| `recorder_gap_bad_hash_and_missing_evidence_fail_closed` <!-- source-fn: recorder_gap_bad_hash_and_missing_evidence_fail_closed@1429 --> | 1429 | coverage gap、raw byte、缺 evidence → () | incomplete raw coverage 返回 RawIndexInvalid，精确 JSON 多一空格即 RawDigestMismatch；退休 bundle 缺 evidence 返回 RetiredEvidenceInvalid，全部不能 reconciled。 |
| `no_higher_exact_convergence_is_unresolved` <!-- source-fn: no_higher_exact_convergence_is_unresolved@1448 --> | 1448 | 同时间戳 convergence REST → () | 即使 REST 改成候选盘口，没有严格更高交易时间戳仍 ConvergenceNotHigher，保持 higher-exact 核心要求。 |
| `changed_gate_or_asset_double_read_is_unresolved` <!-- source-fn: changed_gate_or_asset_double_read_is_unresolved@1455 --> | 1455 | 第二读 epoch/version/archive digest 变化 → () | gate global epoch 变化报 GateChanged，asset evidence version 或 archive digest 变化报 AssetReadChanged，证明 immutable payload identity 也纳入双读相等性。 |
| `ingress_fence_must_start_after_convergence_and_checkpoint_must_be_drained` <!-- source-fn: ingress_fence_must_start_after_convergence_and_checkpoint_must_be_drained@1486 --> | 1486 | fence/publication/checkpoint 扰动 → () | fence 与 convergence 同时刻不够，publication 早于 fence 也拒绝为 GateTimeInvalid；journal accepted 未 persisted 或 raw ingress completed 未对齐 fence 报 CheckpointInvalid，不能把未 drain 快照当稳定证据。 |

## 阅读与验证提示

- 本地可运行 `cargo test -p pm-validator --test reconciliation`；按测试名筛选如 `cargo test -p pm-validator --test reconciliation expired_derived_prefix`。这里只提供命令，文档任务不执行 cargo 测试。
- 联读 `src/evidence_io.rs` 的真实 primary-only Redis 双读和流式扫描、`src/report.rs` 的 proof 分类消费、`src/main.rs` 的 candidate retry/deadline/soft drain。不能把这里的合成摘要 witness 当成真实文件安全测试。
- 这些回归逐项锁住 strict 的取证边界；成功 proof 仅证明特定历史候选，不证明当前服务健康，也不取消 raw mismatch 或放宽原始 soak 条件。断言常验证首个失败阶段，组合破坏可能被更早 guard 截获，这是 fail-closed 顺序的自然结果。
