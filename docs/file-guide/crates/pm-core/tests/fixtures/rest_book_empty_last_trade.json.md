# `crates/pm-core/tests/fixtures/rest_book_empty_last_trade.json`

源码：[rest_book_empty_last_trade.json](../../../../../../crates/pm-core/tests/fixtures/rest_book_empty_last_trade.json)；基线 `c676e9e`。

## 职责与关联
单行REST book样本，核心是last_trade_price显式空字符串。event_model.rs同时用它验证REST空/缺字段区别，并加event_type后验证WS book同状态往返。

## 主要类型与约束
含market、asset_id、字符串timestamp/hash、min_order_size="5"、tick_size="0.01"、neg_risk=false和双侧多档深度。bids按价格从0.01升到0.5，asks从0.99降到0.51；不要求最佳价在数组首。末档bid数量15、ask数量19.6，所有price/size保留字符串。last_trade_price=""必须得到Some(LastTradePrice::Empty)，而删掉字段才为None；不能把空串按Price严格解析器处理。README提供目录级来源声明，但本文件自身没有可独立核验的采集证明。

## 函数逐项说明
本文件无具名函数；虽然全载荷在一物理行，它是普通REST对象，不是RecordingLine信封，没有recv_ts_us/kind/v。

## 阅读与验证提示
命令：`cargo test -p pm-core --test event_model parses_empty`。关注types/price.rs的LastTradePrice visitor和types/rest.rs的Option Serde规则；测试做结构与字符串值往返，不检验hash或线上实时性。
