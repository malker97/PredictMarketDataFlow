# `crates/pm-orderbook/src/replay.rs`

源码：[replay.rs](../../../../../crates/pm-orderbook/src/replay.rs)；基线：`c676e9e`。

## 职责与关联

为单个 `OrderBook` 提供确定性的 JSONL 回放驱动。读取 `pm-core` 的 `RecordingLine`，按物理输入顺序解码 REST 快照或 WS 单事件/事件数组，调用 [订单簿实现](../../../../../crates/pm-orderbook/src/lib.rs) 的 checked 更新与恢复路径。接收时间只是元数据，不用于排序，也不会重现真实断线或后台恢复调度。调用者包括 [集成测试](../tests/replay.rs.md) 和 [hash 分析器](../examples/analyze_hash_failures.rs.md)。

## 主要类型与约束

- `ReplaySyncState` 保存 Synced/Pending/Dirty/Resyncing 的确定性字段，剔除 `Instant`；不是另一个业务状态机。
- `ReplaySnapshot` 拥有完整盘口、最佳档、时间戳、最后事件 hash、计算 hash 及同步状态；bids 最优到最差、asks 最优到最差。`ReplayCalculatedHash::Unavailable` 保存缺元数据等计算错误文本，而非假造 hash。
- `ReplayReport` 的 applied 是安装/变更事件数，不是价格档数量；unverified 是 applied 的子集。ignored 与 rejected 分离。`ReplayStateTransition` 只记录状态**变体**变化，同为 Synced 时 hash 改变不会新增 transition。
- `SnapshotExpectation` 针对一基物理行号，事件数组全部应用后比较一次。空行虽占行号但跳过应用与期望检查，因此对空行的期望最终会报未到达。
- `ReplayError` 区分读行、外壳/载荷解码、版本、状态转换和断言问题。返回错误不会回滚先前已应用状态；本次局部报告不会返回。
- 常规 replay 在 EOF finalize Pending；incremental 保留尾批。逐行期望发生在 EOF finalize **之前**，最终报告发生在其后。finalize 产生的 transition 不额外增加 applied/unverified 统计。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `ReplaySyncState::from_sync_state` <!-- source-fn: from_sync_state@48 --> | 48 | `&SyncState` → 自身 | 逐变体复制 hash、批时间/预期 hash、脏原因或恢复 epoch，排除进程本地计时字段，使不同回放可比较。 |
| `ReplaySyncState::kind` <!-- source-fn: kind@72 --> | 72 | `&self` → `SyncStateKind` | 只投影四种状态标签，不检查 hash 或修改状态。 |
| `ReplaySnapshot::from_book` <!-- source-fn: from_book@124 --> | 124 | 订单簿引用 → 拥有型快照 | 收集深度顺序档位与最佳档并复制标识/时间/hash/同步状态；hash 计算错误转为 `Unavailable` 文本，不向调用者返回错误。 |
| `ReplayReport::assert_final_snapshot` <!-- source-fn: assert_final_snapshot@216 --> | 216 | 期望快照 → `Result<(), SnapshotAssertionError>` | 逐字段比较最终快照；不一致时克隆期望/实际到错误对象，不改变报告。 |
| `SnapshotExpectation::new` <!-- source-fn: new@243 --> | 243 | 行号、快照 → 期望 | 直接保存参数，不验证行号是否为零、是否为空行或是否存在。 |
| `SnapshotAssertionError::new` <!-- source-fn: new@259 --> | 259 | 期望、实际快照 → 错误 | 将两份拥有型快照分别装箱保存，避免错误枚举直接携带大型内联值。 |
| `SnapshotAssertionError::expected` <!-- source-fn: expected@268 --> | 268 | `&self` → 期望引用 | 只借用错误内保存的期望快照，不复制、不修改。 |
| `SnapshotAssertionError::actual` <!-- source-fn: actual@274 --> | 274 | `&self` → 实际引用 | 提供失败时实际状态的只读访问。 |
| `Display for SnapshotAssertionError::fmt` <!-- source-fn: fmt@280 --> | 280 | formatter → `fmt::Result` | 输出 expected/actual 的 Debug 内容，格式化写入失败由 `fmt::Result` 传播。 |
| `Display for ReplayError::fmt` <!-- source-fn: fmt@348 --> | 348 | formatter → `fmt::Result` | 为各错误变体生成带行号、版本或载荷类型的诊断；快照不一致会嵌入其差异描述。 |
| `Error for ReplayError::source` <!-- source-fn: source@391 --> | 391 | `&self` → 可选底层错误 | 对 IO、JSON、转换、快照差异返回错误链；不支持版本和未到期望行没有底层 source。 |
| `OrderBookReplayer::new` <!-- source-fn: new@415 --> | 415 | `OrderBook` → 驱动 | 接管已有或空订单簿，不执行快照验证或重置。 |
| `OrderBookReplayer::book` <!-- source-fn: book@421 --> | 421 | `&self` → `&OrderBook` | 暴露只读当前状态，错误返回后的部分更新也可检查。 |
| `OrderBookReplayer::into_book` <!-- source-fn: into_book@427 --> | 427 | 消费驱动 → `OrderBook` | 转移内部订单簿所有权，不补做尾批 finalize。 |
| `OrderBookReplayer::replay` <!-- source-fn: replay@432 --> | 432 | `BufRead` → 报告或错误 | 无中间期望的完整回放，EOF 自动结算 Pending。 |
| `OrderBookReplayer::replay_incremental` <!-- source-fn: replay_incremental@441 --> | 441 | 数据片段 reader → 报告或错误 | 不在片段末尾结算尾批，适合连续喂同一驱动；报告计数和行号每次调用从头开始。 |
| `OrderBookReplayer::replay_with_expectations` <!-- source-fn: replay_with_expectations@453 --> | 453 | reader、期望切片 → 报告或错误 | 在指定非空物理行全部事件完成后比对快照，并在全部期望满足后执行 EOF finalize。 |
| `OrderBookReplayer::replay_inner` <!-- source-fn: replay_inner@461 --> | 461 | reader、期望、结算开关 → 报告或错误 | 枚举行、跳空白、验证 envelope 版本，逐行应用并比对所有同号期望；任何 IO/解码/断言错误立即终止。未匹配期望返回 `ExpectationLineNotReached`，可选 finalize 后采集最终报告。 |
| `OrderBookReplayer::apply_line` <!-- source-fn: apply_line@531 --> | 531 | 录制行、物理行号、builder → `Result<()>` | 按 kind 解码 REST 或 WS；数组按原顺序逐事件应用，解码错误带 kind 与行号。数组中途失败不会撤销已应用事件。 |
| `OrderBookReplayer::apply_market_event` <!-- source-fn: apply_market_event@573 --> | 573 | WS 事件、行号、builder → `Result<()>` | book 在 Resyncing 时 complete_resync，否则 checked 安装；price_change 走 checked 增量并记 outcome。tick 对错市场/资产记 ignored，匹配但失败记 rejected；last_trade 观察成功计 applied，否则 ignored；BBA/生命周期只记 ignored。 |
| `OrderBookReplayer::apply_rest_snapshot` <!-- source-fn: apply_rest_snapshot@632 --> | 632 | REST 快照、行号、builder → `Result<()>` | 先结算 Pending，再在 Dirty 时以快照时间 begin_resync；Resyncing 时 complete_resync，否则 checked 安装。各阶段变体转换分别记录，同一行可产生多次 transition，转换错误带行号返回。 |
| `ReplayReportBuilder::record_outcome` <!-- source-fn: record_outcome@683 --> | 683 | `&ApplyOutcome` → 无 | Applied 增加 applied，未验证还增加 unverified；Rejected/ Ignored 各增自己的计数，不把档位数累加为事件数。 |
| `ReplayReportBuilder::record_transition` <!-- source-fn: record_transition@696 --> | 696 | 前态标签、后态、行号 → 无 | 前后变体相同直接返回，否则从后态复制确定性原因，追加一基 sequence 的转换记录。 |
| `ReplayReportBuilder::finish` <!-- source-fn: finish@730 --> | 730 | 消费 builder、最终 book → 报告 | 移动统计与转换序列，采集最终同步状态和完整快照，不再应用事件。 |

## 阅读与验证提示

- 本地验证：`cargo test -p pm-orderbook --test replay`；还应结合 `src/lib.rs` 的 Pending、恢复队列及 hash 测试理解状态机。
- 不按 `recv_ts_us` 排序，也没有连接日志输入，不能据回放成功推断实盘全过程同步。`replay_incremental` 的调用者若永不显式结算，末尾可能一直 Pending。
- `LastTradePrice` 分支没有记录 transition；统计语义按本文件分支实现解读，不把 report 当所有底层计数器的等价镜像。
