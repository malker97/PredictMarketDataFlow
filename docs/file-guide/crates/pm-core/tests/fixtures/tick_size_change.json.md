# `crates/pm-core/tests/fixtures/tick_size_change.json`

源码：[tick_size_change.json](../../../../../../crates/pm-core/tests/fixtures/tick_size_change.json)；基线 `c676e9e`。

## 职责与关联
market WS最小价格增量变化通知样例，event_model.rs验证TickSizeChange变体及新旧tick拼写往返。

## 主要类型与约束
event_type=tick_size_change，包含asset_id、market、timestamp字符串；old_tick_size="0.01"、new_tick_size="0.001"使用Price。该数据说明精度从百分位到千分位，但模型不会验证变化是否合理，也不自动重建订单簿或量化已有档位。

## 函数逐项说明
本文件无具名函数；无订阅、调度或状态写入逻辑。

## 阅读与验证提示
命令：`cargo test -p pm-core --test event_model parses_tick_size_change_fixture_and_roundtrips`。对照types/events.rs与fixtures/README；batch fixture也包含该事件形状，但数组解码是另一测试路径。
