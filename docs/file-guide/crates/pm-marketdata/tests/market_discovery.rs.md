# `crates/pm-marketdata/tests/market_discovery.rs`

源码：[market_discovery.rs](../../../../../crates/pm-marketdata/tests/market_discovery.rs)，基线 `c676e9e`。

## 职责与关联

发现纯逻辑集成测试，通过 pm-marketdata 公开导出验证币种解析、slug 分类、Gamma 手写 fixture、订阅差异和健康退避；不启动 HTTP/WS/Redis。

## 主要类型与约束

使用 `include_str!` 编译时嵌入 crypto-hourly、daily-temperature、rejected-markets 三份 fixture。辅助函数创建 `DiscoveredMarket` 与按 condition 索引的 BTreeMap，测试不是在线 Gamma schema 证据，也未覆盖异步 runner 的调度。

## 函数逐项说明

全部测试无参数、返回 `()`，断言或 `expect` 失败会 panic；helper 的输入/返回另列。

| 函数 | 行号 | 输入 → 输出与具体行为 |
|---|---:|---|
| `crypto_symbol_parses_aliases_and_slug_prefixes` <!-- source-fn: crypto_symbol_parses_aliases_and_slug_prefixes@10 --> | 10 | 无 → `()`；检查 BTC、带空白 eth 别名与 solana slug 推断，未知币和温度 slug 不匹配加密币。 |
| `classifies_all_six_slug_prefixes_and_rejects_near_misses` <!-- source-fn: classifies_all_six_slug_prefixes_and_rejects_near_misses@26 --> | 26 | 无 → `()`；逐一验证四币和最高/最低温前缀，dogecoin、其他 Bitcoin 问题、普通温度名称和空串都拒绝。 |
| `parses_and_selects_crypto_fixture_without_network_io` <!-- source-fn: parses_and_selects_crypto_fixture_without_network_io@52 --> | 52 | 无 → `()`；解析第一页并检查 next-page 游标、唯一 BTC 市场、Up/Down token 顺序、精度/负风险及继承 end_time。 |
| `temperature_fixture_inherits_event_slug_and_accepts_snake_case_fields` <!-- source-fn: temperature_fixture_inherits_event_slug_and_accepts_snake_case_fields@69 --> | 69 | 无 → `()`；裸数组无游标，父事件温度 slug 决定来源，snake_case、原生数组和字符串布尔得到预期市场。 |
| `filters_non_accepting_and_nonmatching_fixture_markets` <!-- source-fn: filters_non_accepting_and_nonmatching_fixture_markets@88 --> | 88 | 无 → `()`；反例页虽然能解析，但拒绝不接受订单和无关 slug，最终市场列表为空。 |
| `computes_added_removed_and_changed_subscription_entries` <!-- source-fn: computes_added_removed_and_changed_subscription_entries@94 --> | 94 | 无 → `()`；构造不变、删除、新增及同 condition 元数据变化，断言 diff 三类内容与 changed 前后值准确。 |
| `subscription_set_replaces_atomically_after_successful_input` <!-- source-fn: subscription_set_replaces_atomically_after_successful_input@113 --> | 113 | 无 → `()`；先安装 A 再以 B 替换，断言新增/删除及集合始终一个成员；此处不注入刷新失败。 |
| `exponential_backoff_caps_and_health_resets_on_success` <!-- source-fn: exponential_backoff_caps_and_health_resets_on_success@129 --> | 129 | 无 → `()`；验证 0/2/4/8/10 秒封顶退避，失败写入错误/重试，成功清理失败并记录提供的时间。 |
| `keyed` <!-- source-fn: keyed@155 --> | 155 | 固定长市场数组 → condition 有序表；消耗数组、克隆键并收集，重复 condition 时最后条目胜出。 |
| `market` <!-- source-fn: market@162 --> | 162 | condition、yes token、精度 → 测试市场；生成 no token 与匹配加密 slug，设置 accepting=true、Up/Down 标签，无结束/结算时间。 |

## 阅读与验证提示

阅读 `src/discovery.rs` 与三份 fixture；本地命令 `cargo test -p pm-marketdata --test market_discovery`。没有真实网络请求、分页循环测试、过期时间本地淘汰或 daemon 端到端验证。
