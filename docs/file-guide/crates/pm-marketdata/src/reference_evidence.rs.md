# `crates/pm-marketdata/src/reference_evidence.rs`

源码：[reference_evidence.rs](../../../../../crates/pm-marketdata/src/reference_evidence.rs)，基线 `c676e9e`。

## 职责与关联

定义 raw 录制回执、writer checkpoint、盘口状态投影、因果上下文与追加式 mutation journal。raw JSONL 本体保持原录制格式，另有 writer 生成的 raw index 与 journal 两个 companion；它们是离线参考分叉证明的输入，不是能在写失败后自动补齐的 WAL。

raw recorder 更新 `RawRecordingStatus`；WS/REST 数据入口以 RAII guard 标记“raw 入队—live mutation—journal 入队”区间；book 管理逻辑建立 lineage；Redis publisher 把 lineage 与两个 writer checkpoint 组合成 per-asset 证据 locator。这里主要定义证据原语，不在本文件做完整 lineage 重放或 Redis gate 判定。

## 主要类型与约束

- schema 为 1。`RawRecordingReceipt` 的 `(run_id, raw_record_id, gap_epoch)` 连接 raw 与因果记录；`raw_record_id` 的递增由调用者/recorder 保证，本文件状态更新方法只是存值，不替调用者校验序列。
- `RawRecordingStatusInner` 放在 Arc 内，accepted/persisted、ingress started/completed、gap 和 writer_alive 为原子量；`RawRecordingCheckpoint` 带 run 与 base/index 路径。checkpoint 是一组 Acquire 读取，不是跨字段互斥事务，必须配合入口 fence 和外部一致性规则使用，不能只见 accepted 就当磁盘已完整。
- `RawIngressGuard` 的 Drop 自动 complete，noop 不计数。`ReferenceIngressFence` 包含开始时间和入口序号；`ReferenceAssetEvidence` 还带全局 invalidation epoch、lineage、journal checkpoint 与可选 fence。
- `ReferenceBookState` 不含进程内 Instant；保存稳定 sync_state、timestamp、计算/已验证 hash，以及 recovery incarnation/revision。Synced 复用订单簿已有 hash 不变式，非安全态才尝试重新计算内容 hash；因此 `is_verified` 是投影字段一致性判断，不会自行重读盘口。
- `ReferenceSyncState` 用 `kind` 标签区分 synced/pending/dirty/resyncing。`WsCausalContext` 含 raw receipt、generation、frame/event/asset ordinal；REST context 含 raw receipt 和 generation；`ReferenceCausalContext` 用 kind/value 表示来源。
- `ReferenceLineageDescriptor` 保存 root/tail causal/raw id、整条链的 `max_raw_record_id`、gap、generation、root/tail state 和完整状态。最大 raw id 不一定等于 tail raw id，因为 causal 顺序可能不同于 raw 接收顺序；截断 lineage 必须不可作为完整证明。
- `ReferenceMutationSource` 枚举 WS 各种修改、quiet finalize、continuity barrier、subscription、REST audit/resync、target refresh；`ReferenceDisposition` 区分 verified root/mutation、pending mutation、rejected、barrier。`ReferenceTransition` 尚未赋 causal_seq，`ReferenceJournalRecord` 则带 run/causal_seq/asset/condition、before/after 与可选 context/reason；这些可选字段为 None 时不输出。
- journal 是有界 mpsc、非阻塞生产者和独立异步 writer。QueueFull/WriterClosed 使证据链需要在上层失效；本文件 try_record 失败通知 publisher，但不自行增加 raw gap 或替上层修复 lineage。
- `persisted_causal_seq` 在 write_jsonl 成功后更新；最终完成报告须等待 flush+sync。运行期 persisted checkpoint 不等于每条都已 fsync 的断电持久化证明。干净关闭需要先停数据面生产者，再 shutdown、await writer，才能把报告交给 epoch close。

### locator gate：不能只检查路径存在

经 [redis.rs 的 readiness 实现](../../../../../crates/pm-marketdata/src/redis.rs) 核对，Ready 至少要求：lineage 完整且不截断；lineage/journal/raw 的 run_id 等于 producer；两个 writer 活着；lineage gap 等于 raw 当前 gap；tail_state 等于当前盘口投影且盘口有 verified view。还必须有 ingress fence，started/completed 都等于 fence 序号；journal 与 raw 的 accepted==persisted；journal persisted 覆盖 tail causal seq，raw persisted 覆盖整链 max raw id。结构不当前则 Unavailable，结构有效但队列/fence 未追平则 AwaitingPersistence；非 Ready 时 publisher 删除 per-asset locator，而不是给一个看起来完整的旧 locator。

source-wide `pm:v2:reference-evidence-health:<source>` 是另一道 gate，消费者需在读 per-asset 证明材料前后读取核对；本文件的 checkpoint 或 `is_complete` 本身不代替该 gate。path 是证据定位字段，不自动授予读取任意路径的权限，也不是完整 proof 的单字段判据。

## 函数逐项说明

### run、raw 状态与入口区间

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `new_evidence_run_id` <!-- source-fn: new_evidence_run_id@25 --> | 25 | 无 → io Result String | 从系统随机源取 16 字节，hex 编码成 128-bit run 身份；熵获取失败报 I/O 错，不用时间戳伪随机降级。 |
| `RawIngressGuard::noop` <!-- source-fn: noop@72 --> | 72 | 无 → guard | 构造无 status 的 guard，供未启用录制路径统一持有；析构不会改变入口计数。 |
| `RawIngressGuard::drop` <!-- source-fn: drop@78 --> | 78 | mutable self → () | 有 status 时 complete_ingress，保证正常返回或提前返回时区间结束；不负责 flush writer。 |
| `RawRecordingStatus::new` <!-- source-fn: new@100 --> | 100 | run_id、base/index path → status | 创建共享原子状态，序号/gap 均为 0、writer_alive=true，并分配 Notify。只记录路径，不打开文件。 |
| `RawRecordingStatus::run_id` <!-- source-fn: run_id@119 --> | 119 | self → &str | 借用共享运行身份，journal 用它与 raw 对齐；无 I/O 或复制。 |
| `RawRecordingStatus::record_accepted` <!-- source-fn: record_accepted@123 --> | 123 | raw_record_id → () | Release-store 最新已入队编号；调用者需保证单调语义，函数不自行 max 或拒绝倒退。 |
| `RawRecordingStatus::record_persisted` <!-- source-fn: record_persisted@129 --> | 129 | raw_record_id → () | Release-store writer 已处理编号，供 publisher 区分队列接受与写入进度；不在此 fsync。 |
| `RawRecordingStatus::begin_ingress` <!-- source-fn: begin_ingress@135 --> | 135 | self → () | AcqRel 加一 started 计数，标记一个新入口操作开始，不会等待其他入口完成。 |
| `RawRecordingStatus::ingress_guard` <!-- source-fn: ingress_guard@142 --> | 142 | self → guard | 先 begin，再把 clone status 放入 guard，Drop 时与 complete 配对。入口 guard 应覆盖整个 raw/live/journal 处理区间。 |
| `RawRecordingStatus::complete_ingress` <!-- source-fn: complete_ingress@149 --> | 149 | self → () | AcqRel 加一 completed 计数，表示一个入口处理结束；不代表该区间对应的队列已落盘。 |
| `RawRecordingStatus::ingress_sequences` <!-- source-fn: ingress_sequences@156 --> | 156 | self → (u64,u64) | Acquire 分别读取 started/completed，给外层稳定快照 fence 使用；不是加锁读。 |
| `RawRecordingStatus::record_gap` <!-- source-fn: record_gap@163 --> | 163 | self → () | 增加永久性 gap epoch 并 notify_one，促使下游撤销不再可信的证据，不会补录遗漏行。 |
| `RawRecordingStatus::gap_epoch` <!-- source-fn: gap_epoch@169 --> | 169 | self → u64 | Acquire 读取当前缺口纪元，入队 receipt 和完整性判定可绑定它。 |
| `RawRecordingStatus::mark_writer_stopped` <!-- source-fn: mark_writer_stopped@173 --> | 173 | self → () | Release 设置 writer_alive=false 并通知证据消费者；即便以前 persisted 非零也不能继续当活 writer。 |
| `RawRecordingStatus::evidence_failure_notify` <!-- source-fn: evidence_failure_notify@178 --> | 178 | self → Arc<Notify> | clone 同一个失败通知器给 publisher，不建立新状态，也不自行等待。 |
| `RawRecordingStatus::checkpoint` <!-- source-fn: checkpoint@184 --> | 184 | self → checkpoint | clone run/path 并 Acquire 读取所有序号、gap 和存活位；返回可序列化投影，无磁盘扫描或 flush。跨字段稳定性由上层 fence/gate 再确认。 |

### 状态投影、上下文与 lineage

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `ReferenceBookState::capture` <!-- source-fn: capture@232 --> | 232 | &OrderBook → state | 调用者应持 book 写锁以捕获决策前后投影；映射 sync 状态并去除 Instant，Synced 复用 last_verified_hash，其余态尝试 calculate_hash，失败保留 None。同时保存 timestamp 与 recovery token，不修改 book。 |
| `ReferenceBookState::is_verified` <!-- source-fn: is_verified@283 --> | 283 | self → bool | 两个可选 hash 都存在且相等才 true；不重新计算内容、不单独要求枚举一定为 Synced，依赖 capture/输入可信来源。 |
| `ReferenceBookState::same_verified_view` <!-- source-fn: same_verified_view@293 --> | 293 | self/other → bool | 两边都通过 is_verified，且 sync_state/timestamp/两个 hash 相等；特意不比较进程局部 recovery 计数，以内容视图而非运行内版本判等。 |
| `ReferenceCausalContext::raw` <!-- source-fn: raw@330 --> | 330 | self → &receipt | 对 Ws/Rest 枚举统一借用 raw join key，无 clone 或 I/O。 |
| `ReferenceCausalContext::connection_generation` <!-- source-fn: connection_generation@338 --> | 338 | self → u64 | 按枚举取得连接代号，方便上层防跨 generation 拼链。 |
| `From<WsCausalContext>::from` <!-- source-fn: from@347 --> | 347 | Ws context → enum | 移入 Ws 分支，不校验 receipt 序号或 generation。 |
| `From<RestCausalContext>::from` <!-- source-fn: from@353 --> | 353 | Rest context → enum | 移入 Rest 分支，保留全部 raw/generation 身份。 |
| `ReferenceLineageDescriptor::incomplete` <!-- source-fn: incomplete@387 --> | 387 | run_id/reason → descriptor | 构造 fail-closed 未完整描述符，所有 root/tail/max/gap/state 清空，truncated=false；等待上层建立已验证完整根。 |
| `ReferenceLineageDescriptor::is_complete` <!-- source-fn: is_complete@408 --> | 408 | self → bool | 仅在 status=Complete 且 lineage_truncated=false 时 true；不验证 writer checkpoint、字段齐全或当前盘口匹配，Ready gate 还需更多条件。 |

### journal 与追加校验

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `ReferenceJournalHandle::create` <!-- source-fn: create@533 --> | 533 | path/capacity/raw → async io Result(handle,task) | 以可追加旧文件模式调用 open；先验证 JSONL 尾部与 run 未使用，返回有界 producer 和 writer JoinHandle。 |
| `ReferenceJournalHandle::create_epoch` <!-- source-fn: create_epoch@542 --> | 542 | path/capacity/raw → async io Result(handle,task) | 要求新文件独占创建，writer 可产生完整增量 SHA 报告，已有路径会报错而非追加。 |
| `ReferenceJournalHandle::open` <!-- source-fn: open@550 --> | 550 | path/capacity/raw/create_new → async io Result pair | 拒绝零队列，旧文件先校边界和 run 重用，再打开文件并 spawn writer。writer 顺序序列化/写 Record 后推进 persisted，Shutdown/通道关闭时 finish；退出无论成功失败都标记 journal 停止并 notify，任务 Result 携带 I/O 或完成报告。 |
| `ReferenceJournalHandle::run_id` <!-- source-fn: run_id@608 --> | 608 | self → &str | 返回创建时从 raw 继承的 run_id，不根据每条输入 record 改变。 |
| `ReferenceJournalHandle::try_record` <!-- source-fn: try_record@613 --> | 613 | record → Result<(),JournalError> | Box record 后 try_send，不等待磁盘；成功 Release-store accepted_causal_seq，满/关闭分别返回 QueueFull/WriterClosed 并通知证据失败。不会验证输入 record 的 schema/run/序号，也不自行修复 lineage。 |
| `ReferenceJournalHandle::shutdown` <!-- source-fn: shutdown@632 --> | 632 | self → async Result<()> | await send Shutdown，通道满可等待，已关闭返回 WriterClosed；此返回仅表示停止消息入队，真正 flush/sync 要 await writer。要求所有数据面生产者先停止，避免停机消息后仍入队丢失。 |
| `ReferenceJournalHandle::checkpoint` <!-- source-fn: checkpoint@641 --> | 641 | self → journal checkpoint | 汇集 journal run/path/accepted/persisted/alive 和 raw checkpoint，供一次 Redis publication 判定；不是跨原子字段锁定快照。 |
| `ReferenceJournalHandle::ingress_sequences` <!-- source-fn: ingress_sequences@653 --> | 653 | self → pair | 转发 raw 的入口 started/completed，publisher 可围绕快照采集 fence。 |
| `ReferenceJournalHandle::evidence_failure_notify` <!-- source-fn: evidence_failure_notify@657 --> | 657 | self → Arc<Notify> | 转发共享 raw 失败通知器，使 raw gap、任一 writer 停止或 journal enqueue 失败唤醒同一路径。 |
| `ensure_jsonl_append_boundary` <!-- source-fn: ensure_jsonl_append_boundary@666 --> | 666 | path → async io Result<()> | 文件不存在或空文件允许追加，否则只读取末字节并要求换行；截断尾行返回 InvalidData，不自动 truncate/修复证据。其他打开/seek/read 错直接传播。 |
| `ensure_run_id_unused` <!-- source-fn: ensure_run_id_unused@691 --> | 691 | path/run_id → async io Result<()> | 文件不存在通过；逐行解析 JSON，发现同 run_id 报 AlreadyExists，非法 JSON 报 InvalidData。它扫描历史前缀，不接受“追加新进程却复用旧 run”的歧义。 |
| `dirty_reason_code` <!-- source-fn: dirty_reason_code@714 --> | 714 | &DirtyReason → &'static str | 穷举映射 12 种 dirty 原因为稳定 snake_case 标签，包括 hash/stale/disconnect/rollback、缺 hash、buffer overflow、ambiguous cutoff 与 uncovered tick size；不序列化错误内的动态详情。 |

## 阅读与验证提示

- 重要调用方：[raw/WS 实现](../../../../../crates/pm-marketdata/src/ws/io.rs)、[Redis gate 与 locator 构造](../../../../../crates/pm-marketdata/src/redis.rs)、[epoch 封存](../../../../../crates/pm-marketdata/src/recording_retention.rs)。本文件无内嵌测试；完整性边界由这些模块及集成测试覆盖，不虚构局部测试函数。
- 可列出的本地验证命令：`cargo test -p pm-marketdata --lib`，`cargo test -p pm-marketdata --test metrics_health`；此文档任务未执行。具体证据测试名可用 `rg -n 'reference_evidence|ingress_fence|record_gap' crates/pm-marketdata/tests crates/pm-marketdata/src` 查找后选跑。
- 不能从字段名 persisted 推导每条记录已经 fsync，也不能从 checkpoint 注释的 consistent 推导跨字段原子事务。队列可丢入队、writer 可落后、lineage 可截断，必须保守拒绝而不是把 index/journal 当 WAL。
