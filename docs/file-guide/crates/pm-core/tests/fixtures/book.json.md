# `crates/pm-core/tests/fixtures/book.json`

源码：[book.json](../../../../../../crates/pm-core/tests/fixtures/book.json)；基线 `c676e9e`。

## 职责与关联
WS book单对象样例，被event_model.rs的book往返测试使用，同时验证MarketEvent与MarketEventFrame::Single解析。

## 主要类型与约束
event_type=book，包含market、asset_id、字符串timestamp与示例hash。bids两档0.08/33343.4、0.09/163939.58，asks两档0.99/218442.27、0.98/13229.55；价格数量全部JSON字符串。数组不是最佳价优先顺序，模型只保留顺序，不排序。缺少min_order_size/tick_size/neg_risk/last_trade_price等可选元数据。

## 函数逐项说明
本文件无具名函数；静态JSON不执行IO或计算hash，标识符/hash只是测试输入。

## 阅读与验证提示
命令：`cargo test -p pm-core --test event_model parses_book_event_fixture_and_roundtrips`。看types/events.rs的BookEvent与fixtures/README来源说明；往返不验证hash真实性或深度重建。
