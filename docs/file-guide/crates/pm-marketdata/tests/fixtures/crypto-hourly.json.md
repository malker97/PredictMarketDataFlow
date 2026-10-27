# `crates/pm-marketdata/tests/fixtures/crypto-hourly.json`

源码：[crypto-hourly.json](../../../../../../crates/pm-marketdata/tests/fixtures/crypto-hourly.json)，基线 `c676e9e`。

## 职责与关联

手写 Gamma crypto keyset 第一页，供发现集成测试及 Gamma 内嵌分页测试离线解析；不是真实下载响应。

## 主要类型与约束

- 顶层对象含 `events` 数组，仅一个 bitcoin-up-or-down 父事件；`next_cursor="next-page"` 表示仍有后续页面，与本页仅一条事件无关。
- 父事件 active=true、closed=false、带 endDate；子市场 camelCase `conditionId`/`clobTokenIds`/`orderPriceMinTickSize`/`acceptingOrders`/`enableOrderBook`。
- outcomes 和 clobTokenIds 是**字符串内编码的 JSON 数组**，不是原生数组；Up/Down 映射到正负 token。tick 为字符串 0.01，negRisk=false，接受订单与订单簿开关开启。
- 子市场没有 endDate，选择器继承父事件时间；日期是固定测试输入，解析器不会按今天的时钟自动拒绝它。
- 与 `crypto-hourly-page-2.json` 形成短页仍须追 cursor 的两页用例；不证明服务器总是采用这个大小或字段。

## 函数逐项说明

本文件无具名函数。JSON 数据被 `include_str!` 嵌入测试，经 `parse_gamma_page` 和 `discover_markets` 消费；自身无 IO/副作用。

## 阅读与验证提示

对照 `src/discovery.rs` 的字符串数组解码与事件时间继承，以及 `src/gamma.rs::append_page`。可列出 `cargo test -p pm-marketdata --test market_discovery` 和 `cargo test -p pm-marketdata gamma::tests`，两者不联网。
