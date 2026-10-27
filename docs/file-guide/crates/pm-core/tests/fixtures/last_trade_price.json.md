# `crates/pm-core/tests/fixtures/last_trade_price.json`

源码：[last_trade_price.json](../../../../../../crates/pm-core/tests/fixtures/last_trade_price.json)；基线 `c676e9e`。

## 职责与关联
WS last_trade_price成交事件样例，event_model.rs验证价格、六位数量、方向与可选交易hash的无损往返。

## 主要类型与约束
event_type=last_trade_price，asset_id/market标识成交对象；price="0.456"，size="219.217767"，fee_rate_bps="0"，side="BUY"，timestamp与transaction_hash为字符串。fee与transaction字段在模型中可选；price是有效Price，区别于book摘要允许显式空串的LastTradePrice状态。

## 函数逐项说明
本文件无具名函数；静态成交载荷不会下单或验证链上交易。

## 阅读与验证提示
命令：`cargo test -p pm-core --test event_model parses_last_trade_price_fixture_and_roundtrips`。查看types/events.rs与price.rs，摘要精度候选另有独立测试，不能把本fixture当作已完成摘要hash验证。
