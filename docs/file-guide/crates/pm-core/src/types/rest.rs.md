# `crates/pm-core/src/types/rest.rs`

源码：[rest.rs](../../../../../../crates/pm-core/src/types/rest.rs)；基线 `c676e9e`。

## 职责与关联
定义公开CLOB `GET /book`成功响应模型；仅描述JSON，不发HTTP。validator/录制重放消费者可将REST正文解码为该类型，tests/event_model.rs使用两份REST fixture验证。

## 主要类型与约束
`OrderBookResponse`包含market、asset_id、字符串timestamp/hash、Vec<BookLevel> bids/asks、Size min_order_size、Price tick_size及bool neg_risk。`last_trade_price: Option<LastTradePrice>`默认None并在None时省略输出，空串是Some(Empty)，有效字符串是Some(Price)。固定点Serde要求字符串；不在此校验hash真实性、时间新鲜度、档位排序或market与asset对应关系。

## 函数逐项说明
本文件无具名函数，字段Serde派生负责结构编解码；没有自动REST请求或重试。

## 阅读与验证提示
命令：`cargo test -p pm-core --test event_model`；重点看空last_trade_price与缺字段区别。WS BookEvent的同名字段为可选元数据，不能假设REST与WS字段必填规则完全一样。
