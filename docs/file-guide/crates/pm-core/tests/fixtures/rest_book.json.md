# `crates/pm-core/tests/fixtures/rest_book.json`

源码：[rest_book.json](../../../../../../crates/pm-core/tests/fixtures/rest_book.json)；基线 `c676e9e`。

## 职责与关联
GET /book成功响应样例，event_model.rs解析为OrderBookResponse并做JSON/模型双重往返。

## 主要类型与约束
market/asset_id/timestamp/hash标识摘要；bids为0.45×100、0.44×200，asks为0.46×150、0.47×250；min_order_size="1"，tick_size="0.01"，neg_risk=false，last_trade_price="0.45"。无event_type字段，不能按WS单事件直接解码；价格/数量/时间均字符串，负风险为bool。

## 函数逐项说明
本文件无具名函数；只是一份静态响应，不发GET，也不校验示例hash。

## 阅读与验证提示
命令：`cargo test -p pm-core --test event_model parses_rest_book_fixture_and_roundtrips`。与rest_book_empty_last_trade.json对照理解未成交空串；types/rest.rs规定必填元数据与可选末次成交字段。
