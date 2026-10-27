# `crates/pm-marketdata/tests/fixtures/rejected-markets.json`

源码：[rejected-markets.json](../../../../../../crates/pm-marketdata/tests/fixtures/rejected-markets.json)，基线 `c676e9e`。

## 职责与关联

手写 Gamma 反例页，供 `tests/market_discovery.rs` 证明能解析的二元市场也可能不属于订阅集合；不涉及真实接口或下单。

## 主要类型与约束

- 顶层 events 含两个事件，无 next_cursor，解析后视为终页。
- 第一条 Ethereum slug 符合加密前缀，Up/Down 与两个 token 合法，但 acceptingOrders=false，必须拒绝。
- 第二条航天发射问题接受订单，Yes/No 与两个 token 合法，但事件/市场 slug 均不匹配四币或最高/最低温前缀，必须拒绝。
- 其他状态字段大多缺失，不是本例拒绝原因；选择器只对显式 active=false、closed=true、enableOrderBook=false 额外排除。本页并未覆盖所有过滤分支，如非二元、缺 condition 或重复 condition。

## 函数逐项说明

本文件无具名函数。数据经 `parse_gamma_page` 成功解析后，`discover_markets` 的预期结果为空；解析失败与业务过滤是不同阶段。

## 阅读与验证提示

对照 `src/discovery.rs::select_market` 与测试 `filters_non_accepting_and_nonmatching_fixture_markets`，可列出 `cargo test -p pm-marketdata --test market_discovery`。保持两条反例各自单一关键失败条件，避免把测试读成真实 Gamma 行为声明。
