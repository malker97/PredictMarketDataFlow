# `crates/pm-marketdata/tests/fixtures/crypto-hourly-page-2.json`

源码：[crypto-hourly-page-2.json](../../../../../../crates/pm-marketdata/tests/fixtures/crypto-hourly-page-2.json)，基线 `c676e9e`。

## 职责与关联

手写 Gamma crypto 第二页，接在 `crypto-hourly.json` 的 next-page 之后；`src/gamma.rs` 内嵌测试用它证明按游标结束，而非按返回数量结束。

## 主要类型与约束

- 顶层 `{events:[...]}` 只有一个 Ethereum 小时事件，**没有 next_cursor**，反序列化得到 `None`，这是终页信号。
- 事件包含 active=true、closed=false 与 endDate；子市场使用 camelCase 字段，condition/token 为合成测试标识。
- outcomes/clobTokenIds 都是字符串内 JSON 数组，Up/Down 顺序相应映射；tick=0.01、negRisk=false、acceptingOrders/active/enableOrderBook=true、closed=false。
- 合并第一页后实际共两事件；page_limit 默认 500 不代表必须返回 500 个。这里没有真实分页服务、响应时间或后端 tag 的证据。

## 函数逐项说明

本文件无具名函数。它是静态 JSON，由分页测试编译期嵌入并交给纯解析器，既不发网络请求也不自行推进 cursor。

## 阅读与验证提示

对照 `src/gamma.rs` 的 `short_page_with_cursor_advances_using_actual_response`，可列出 `cargo test -p pm-marketdata gamma::tests`。本数据与固定日期无关的解析验证不能推断当前活跃市场。
