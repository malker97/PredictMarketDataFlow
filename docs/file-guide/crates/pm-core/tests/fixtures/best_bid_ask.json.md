# `crates/pm-core/tests/fixtures/best_bid_ask.json`

源码：[best_bid_ask.json](../../../../../../crates/pm-core/tests/fixtures/best_bid_ask.json)；基线 `c676e9e`。

## 职责与关联
custom market-channel的best_bid_ask事件样例，event_model.rs单事件往返测试验证对应MarketEvent变体。

## 主要类型与约束
event_type=best_bid_ask，market/asset_id指示对象，best_bid="0.73"、best_ask="0.77"、spread="0.04"及字符串timestamp。这里给出相容价差，但Serde模型不自行计算或检查等式；这些价格必须按Price字符串规则解析。

## 函数逐项说明
本文件无具名函数；仅固定数据，不发WS订阅或更新本地订单簿。

## 阅读与验证提示
命令：`cargo test -p pm-core --test event_model parses_best_bid_ask_fixture_and_roundtrips`。对照types/events.rs和fixtures/README；此样本不包含完整深度，不能用于验证订单簿哈希。
