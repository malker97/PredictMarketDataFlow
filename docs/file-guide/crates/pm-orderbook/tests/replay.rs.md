# `crates/pm-orderbook/tests/replay.rs`

源码：[replay.rs](../../../../../crates/pm-orderbook/tests/replay.rs)；基线：`c676e9e`。

## 职责与关联

[JSONL 回放驱动](../src/replay.rs.md) 的集成测试。以官方 py-clob-client golden summary 为起点，构造两个自洽增量，覆盖完整回放、丢增量检测、REST 恢复及重复输入确定性；不是线上录制分析，也不读取本目录 fixtures。所有 payload 都由本文件生成。

## 主要类型与约束

- 固定 `MARKET`/`ASSET_ID` 只用于测试标识。价格、数量使用 `pm-core` 的定点类型，hash 使用真正 `generate_orderbook_summary_hash`，不是 mock 比较器。
- `Fixture` 保存正常三行流、每行期望快照和一个恢复 REST 行及其期望。初始时间为 123456789，两个增量为后续两个时间，恢复快照再前进一步。
- `ReplaySnapshot` 期望通过直接调用 OrderBook checked 更新构造，再与 JSONL 驱动结果对比，检查深度、best、hash、状态。集成期望与实现共享 hash/state 逻辑，不是独立协议实现；初始固定 golden hash 提供外部向量锚点。
- 丢失增量先进入 Pending，在 EOF 或 REST 行前 finalize 才产生 Dirty(HashMismatch)。因此未验证更新也是 applied，不能把它误算为预先 rejected。
- 测试使用 Cursor 内存输入；断言、解析和序列化错误均会 panic，不会访问外部服务。

## 函数逐项说明

### 测试辅助

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `price` <!-- source-fn: price@17 --> | 17 | 字符串 → Price | 解析测试定点价格，非法值 expect panic，避免隐式浮点舍入。 |
| `size` <!-- source-fn: size@21 --> | 21 | 字符串 → Size | 解析测试定点数量，非法值用明确测试错误文本 panic。 |
| `level` <!-- source-fn: level@25 --> | 25 | price/size 字符串 → BookLevel | 经两个解析 helper 构造一档，不维护盘口或检查价位顺序。 |
| `signed_snapshot` <!-- source-fn: signed_snapshot@32 --> | 32 | 时间、bid/ask 向量 → OrderBookResponse | 填固定市场/资产、最小单量、tick、neg_risk 和 last_trade，计算真实 summary hash 回填；缺失/不合法哈希元数据会 expect panic。 |
| `change` <!-- source-fn: change@54 --> | 54 | 时间、价量、side、hash、最佳价 → PriceChangeEvent | 构造单资产单条目增量，保留传入服务器 hash 和 declared top，所有数值经 helper 解析；不自行验证增量与 hash 一致。 |
| `rest_line` <!-- source-fn: rest_line@78 --> | 78 | recv、REST 快照 → RecordingLine | 序列化快照为 RestBook payload 并使用当前 RecordingLine 构造器，JSON 转换失败 unwrap panic。 |
| `ws_line` <!-- source-fn: ws_line@86 --> | 86 | recv、MarketEvent → RecordingLine | 将 WS 事件序列化后包装 WsEvent envelope，保持指定接收时间，不向网络发送。 |
| `jsonl` <!-- source-fn: jsonl@94 --> | 94 | 记录切片 → String | 按切片顺序序列化每条 envelope 并追加换行，不排序或跳过记录；序列化错误 panic。 |
| `run` <!-- source-fn: run@103 --> | 103 | 记录切片 → ReplayReport | 新建默认单簿 replayer，以 Cursor 回放完整 JSONL，包含 EOF Pending finalize；回放错误 expect panic。 |
| `fixture` <!-- source-fn: fixture@118 --> | 118 | 无 → Fixture | 构造 golden 初始快照及两个 coherent 增量，并断言初始固定 hash；直接 checked 应用增量生成每行期望，另建恢复快照。若增量未即时 verified 或黄金向量变化则断言失败。 |

### 集成测试

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `normal_full_replay_is_synced_after_every_line` <!-- source-fn: normal_full_replay_is_synced_after_every_line@200 --> | 200 | 无 → 测试 | 为三行逐一设置完整快照期望，断言 applied=3、无拒绝/未验证/忽略，只有首行 Resyncing→Synced；再核对最终完整快照。 |
| `dropped_increment_triggers_hash_mismatch_and_dirty` <!-- source-fn: dropped_increment_triggers_hash_mismatch_and_dirty@237 --> | 237 | 无 → 测试 | 删除第一增量后完整回放，断言 applied=2、unverified=1、rejected=0；第二物理行先 Pending，再在 EOF finalize 成 Dirty(HashMismatch)，检查转换次序/原因/行号。 |
| `rest_snapshot_recovers_dirty_through_resyncing_to_synced` <!-- source-fn: rest_snapshot_recovers_dirty_through_resyncing_to_synced@274 --> | 274 | 无 → 测试 | 删除第一增量并追加恢复 REST，在第三行断言完整恢复快照；检查 Pending→Dirty→Resyncing→Synced 均记录于第三行，最后 applied=3、unverified=1 且已同步。 |
| `replaying_identical_input_twice_is_deterministic` <!-- source-fn: replaying_identical_input_twice_is_deterministic@320 --> | 320 | 无 → 测试 | 对同一丢增量后恢复流用全新 replayer 回放两次，逐项并整体比较统计、转换与最终快照；证明 report 不含会让相同输入不等的进程 Instant。 |

## 阅读与验证提示

- 本地命令：`cargo test -p pm-orderbook --test replay`。
- 深入批次/transport gap/严格恢复栅栏请读 [OrderBook 源码](../../../../../crates/pm-orderbook/src/lib.rs) 的单元测试；本文件四个集成测试不覆盖所有输入错误或断线日志语义。
- [hash 分析器](../examples/analyze_hash_failures.rs.md) 用 incremental 逐事件回放，和这里完整 replay 的 EOF finalize 语义不同，不能直接比较末尾失败数。
