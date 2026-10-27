# `crates/pm-marketdata/tests/fixtures/README.md`

源码：[README.md](../../../../../../crates/pm-marketdata/tests/fixtures/README.md)，基线 `c676e9e`。

## 职责与关联

解释同目录 fixture 的来源与可信边界，避免把手写契约样本当真实 Gamma schema 证明。本页是原 README 的讲解，不替换原文件。

## 主要类型与约束

- Gamma 样本均为手写：覆盖原生/JSON 编码的标签和 token 数组、camelCase/snake_case、父温度 slug、拒单与无关市场。
- 两份 crypto fixture 是刻意很短的 keyset 页：第一页有游标，即使短页仍继续；第二页无游标才终止。它们供 Gamma 内嵌分页测试及发现集成测试使用。
- 实际 tag 内容、close/settlement 字段仍需对真实 API 验证，不能由这些样本推断。
- `same-timestamp-rest-prefix.json` 不同：README 声明其 rest 为 2026-07-24 事故时直接 CLOB `/book` 响应，并保留源 SHA-256；另有稍后同时间 WS hash 和一个 ask 数量改动用于重建双状态。这是固定历史证据，不是当前线上健康状态，也不在此联网重新核验来源。

## 函数逐项说明

本文件无具名函数。正文是数据来源及测试契约说明，不执行采集、下载、重放或部署。

## 阅读与验证提示

对照目录内五个 JSON 和 `tests/market_discovery.rs`、`src/gamma.rs`；同时间样本的消费者可用 `rg -n 'same-timestamp-rest-prefix' crates` 查找。可列出 `cargo test -p pm-marketdata --test market_discovery`；此命令验证解析而非外部来源真实性。
