# `crates/pm-orderbook/tests/fixtures/verified-pending-successor.jsonl`

源码：[verified-pending-successor.jsonl](../../../../../../crates/pm-orderbook/tests/fixtures/verified-pending-successor.jsonl)；基线：`c676e9e`。

## 职责与关联

五行 v1 录制样本：前两行为同一市场两个资产的 REST root，后三行为含双资产片段的 WS `price_change`。用于 [OrderBook 单元测试](../../../../../../crates/pm-orderbook/src/lib.rs) 的 `captured_pending_successor_inputs` helper 及 successor/排除条件测试，验证一个未完成旧批不能阻止真正更新的、可完整验证的后继状态。是静态回归输入，不是当前线上状态。

## 主要类型与约束

- 每行包含 `v=1`、`recv_ts_us`、`kind`、`payload`。接收时间是微秒元数据；payload.timestamp 是交易所时间字符串，不能把两者数值大小直接比较为同一时间域或按接收时刻重排。
- 前两行 kind=rest_book，各自 root 的 payload.timestamp 都是 `1788858120148`；bids/asks 的原始线序、字符串数值、hash 和 min/tick/neg_risk 必须完整保留。
- 两 root 的 `last_trade_price` 都是空字符串，即已知 Empty 值而非 missing。哈希依赖完整 summary 元数据，不只是最佳档。
- 第三、四行 WS 使用同一交易所时间 `1788858917001`，对两个资产分别更新 0.14/0.86 与 0.06/0.94 的价位；每资产在两事件中重复同一个 expected hash。双资产 hash 彼此不同是正常现象，不能跨资产判冲突。
- 第五行使用更严格更新的 `1788858917002`，更改 0.03/0.97 价位，并携带各资产新的 hash。核心测试对每个 root 单独应用前三条增量：前两条均 Applied(verified=false)、状态 Pending、verified_view 不可用；第三条完整后继验证成功，时间推进至真正的新时间，未增加 hash_failed，recovery token 不变。
- helper 将前两行分别反序列化为 OrderBookResponse、后三行为 PriceChangeEvent，并非将两资产 REST root 连续覆盖到同一个 replayer。原始 delta 仍保留兄弟资产片段，供完整帧语义使用。
- 当前测试还检查只记录最终后继时间/hash 的验证链条，不为旧批前缀凭空铸造新证明；排除条件测试会克隆修改这些输入验证失败路径，原文件本身仍是捕获样本。

## 函数逐项说明

本文件无具名函数。JSONL 数据只定义输入顺序与期望证据；Pending、后继验证、失败回退等动作属于 OrderBook 实现和测试断言。

## 阅读与验证提示

- 本地命令：`cargo test -p pm-orderbook captured_three_delta_successor_verifies_only_the_real_newer_timestamp`、`cargo test -p pm-orderbook pending_successor_exclusions_retain_old_paths_without_partial_commit`。
- [hash 分析工具](../../examples/analyze_hash_failures.rs.md) 可以读取同类 envelope，但它使用当前完整回放逻辑和反事实解释，历史“失败”标签不能代替这里的当前断言。
- [单簿回放驱动](../../src/replay.rs.md) 不负责为所有资产自动 fan-out；读取此样本时需要识别两条 root 的不同 asset_id，不能把文件名当自动多簿配置。
