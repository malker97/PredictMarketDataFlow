# `crates/pm-orderbook/tests/fixtures/transport-gap-rest-delta.json`

源码：[transport-gap-rest-delta.json](../../../../../../crates/pm-orderbook/tests/fixtures/transport-gap-rest-delta.json)；基线：`c676e9e`。

## 职责与关联

一个 JSON 数组、两条互补资产样本，固定保存捕获的 REST seed 与后继 WS 增量，供 transport gap 恢复回归测试使用。直接调用者为 [OrderBook 单元测试](../../../../../../crates/pm-orderbook/src/lib.rs) 的 `captured_transport_gap_replay_is_independent_of_resync_start_timing`，以及 [多簿协调器测试](../../../../../../crates/pm-marketdata/src/ws/book_set.rs) 中的 transport-gap fixture 测试。它不是可直接喂给 JSONL replayer 的 RecordingLine 流，也不是线上恢复配置。

## 主要类型与约束

- 顶层数组恰好两行，各行 `asset` 标明该测试目标。两行共享同一市场、`gap_floor`、完整双资产 delta，但各有自己的 seed 和 expected_hash；处理一个目标时不能误取另一资产 hash。
- `seed_raw_record_id`、`delta_raw_record_id` 是捕获来源定位元数据，不是重排输入的时间序列号。当前 OrderBook 测试用显式 seed/delta，不按这些编号排序。
- `seed` 是完整 `OrderBookResponse`：bids/asks 保留捕获线序和字符串数值，包含 min_order_size、tick_size、neg_risk、timestamp、hash 与 `last_trade_price=""`。空字符串表示已知空成交价，**不同于字段缺失**，是完整 summary hash 的一部分。
- `gap_floor="1788852517799"` 早于 seed 的 `1788853019376`；delta 为 `1788853019377`。delta 将一资产买价 0.5 与另一资产卖价 0.5 的数量从 seed 的 20 改为 30，附各自 hash 与 best top。
- `expected_hash` 是该行目标资产在 seed+delta 之后的预期完整 hash，不是整个数组 SHA，也不是 seed.hash。
- 调用测试先验证 seed.hash，然后把 seed **仅时间戳改成 gap_floor 并重签**作为模型化的断线前状态；真实捕获的是 seed/delta，不可声称该合成 floor 盘口也来自逐字原始录制。测试两种 begin_resync 时序，断言增量缓冲不发布、complete_resync 复合回放后达到 delta 时间/hash，并解除 gap 标记。
- 该复合恢复结果与单独 seed 不是 reference_replay_equivalent 的单快照根；此样本不授权忽略严格覆盖、队列完整性或乱序栅栏。

## 函数逐项说明

本文件无具名函数。它提供被测试代码反序列化的静态证据，状态变更由调用测试和 OrderBook 恢复方法执行。

## 阅读与验证提示

- 本地命令：`cargo test -p pm-orderbook captured_transport_gap_replay_is_independent_of_resync_start_timing`；跨 crate 协调器可用 `cargo test -p pm-marketdata transport_gap`。
- 修改任何价量字符串、last_trade 空值、档位顺序或时间都可能改变 summary hash，不能把它仅当可自由格式规范化的业务样例。
- 样本证明有限输入下的回归行为，不表示捕获时刻之后系统仍在线、当前服务无缺口或所有断线都可恢复。
