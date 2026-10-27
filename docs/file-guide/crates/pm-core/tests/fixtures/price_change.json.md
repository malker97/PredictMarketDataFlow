# `crates/pm-core/tests/fixtures/price_change.json`

源码：[price_change.json](../../../../../../crates/pm-core/tests/fixtures/price_change.json)；基线 `c676e9e`。

## 职责与关联
同一市场WS price_change聚合更新样例，event_model.rs验证两种Side和size零值的解析/往返，生产模型是PriceChangeEvent与PriceChange。

## 主要类型与约束
顶层event_type、market、timestamp及price_changes数组。第一资产BUY：price0.5、size200、best_bid0.5、best_ask1；第二资产SELL：price0.5、size0、best_bid0、best_ask0.5。每项有hash。数值全部用字符串；size0表达删除价位，不是数量增量。模型支持同事件多资产但此JSON不执行删除逻辑。

## 函数逐项说明
本文件无具名函数，无网络或本地状态副作用。

## 阅读与验证提示
命令：`cargo test -p pm-core --test event_model parses_price_change_fixture_and_roundtrips`。对照types/events.rs的可选hash/top-of-book字段；解析测试不证明hash与更新后完整簿一致。
