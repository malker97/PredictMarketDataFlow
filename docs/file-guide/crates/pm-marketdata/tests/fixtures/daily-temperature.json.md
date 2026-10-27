# `crates/pm-marketdata/tests/fixtures/daily-temperature.json`

源码：[daily-temperature.json](../../../../../../crates/pm-marketdata/tests/fixtures/daily-temperature.json)，基线 `c676e9e`。

## 职责与关联

手写温度发现响应，由 `tests/market_discovery.rs` 离线验证裸数组、snake_case、原生数组及事件级分类回退，非真实 Gamma 下载样本。

## 主要类型与约束

- 顶层直接是事件数组，因此无下一页游标；父事件 slug 为 highest-temperature 前缀，active/closed 是字符串 true/false，时间字段为 end_date。
- 子市场 slug 是普通温度问题，不匹配六个来源前缀；选择器先看父事件，因此仍归入 DailyTemperature。保留子市场 slug 与父 event_slug 是两个字段，不是把二者都改写成父 slug。
- condition_id、clob_token_ids、minimum_tick_size、neg_risk、accepting_orders 使用 snake_case；Yes/No 和 token 为原生数组。accepting_orders 的字符串 `1` 解析为 true，tick 为 0.001，neg_risk=true。
- 缺少 enableOrderBook 不等于 false，不会被过滤；子市场缺时间时继承事件 end_date。这里不按本机当前日期过滤。

## 函数逐项说明

本文件无具名函数。纯 JSON 数据只由测试加载，具体宽松布尔、字段别名及选择规则位于 `src/discovery.rs`。

## 阅读与验证提示

对照 `temperature_fixture_inherits_event_slug_and_accepts_snake_case_fields`，可列出 `cargo test -p pm-marketdata --test market_discovery`。该样本不是 online API schema 或当前每日温度市场列表证明。
