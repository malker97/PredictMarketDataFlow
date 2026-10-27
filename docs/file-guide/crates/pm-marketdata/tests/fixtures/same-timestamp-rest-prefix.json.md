# `crates/pm-marketdata/tests/fixtures/same-timestamp-rest-prefix.json`

源码：[same-timestamp-rest-prefix.json](../../../../../../crates/pm-marketdata/tests/fixtures/same-timestamp-rest-prefix.json)，基线 `c676e9e`。

## 职责与关联

固定的同时间戳 REST/WS 前缀状态回归证据，供 `tests/rest_audit.rs::captured_equal_cutoff_resync_is_reference_stale_without_repair` 重建并验证旧 REST 与稍后 WS 两个完整状态。与目录内手写 Gamma 样本不同，README 声明其中 rest 是 2026-07-24 事故的直接 CLOB `/book` 响应；本次不联网重验其来源。

## 主要类型与约束

- `evidence` 包含 captured_at、source_sha256 和说明；SHA-256 是历史来源摘要，不应理解为当前整个 fixture 文件必须等于此摘要。市场/资产标识为历史数据，不是网络主机或凭证。
- `rest` 是完整 `OrderBookResponse`：market/asset_id、字符串 timestamp/hash、bids/asks 价格数量字符串、min_order_size=5、tick_size=0.01、neg_risk=false，last_trade_price 为空字符串。买卖深度必须完整保留，哈希验证不能只看最佳档。
- `pre_timestamp` 为构建恢复前状态的较早时间。`mirror_hash` 表示同一 REST 时间点稍后验证的 WS 状态，`mirror_ask_0_99_size` 将 ask 0.99 的数量从 REST 的 97022.49 改为 102022.49；其他内容保持时可独立重新计算 mirror hash。
- `verified_ws_hash_chain` 按先 REST 前缀 hash、后 mirror hash 排序，记录同时间下的已验证谱系。时间相等不代表状态相同，更不能自动回滚到先前 hash。
- 消费测试先校验 rest 和 mirror 的真实 summary hash，再从 pre_timestamp、ask=92022.49 的 base 开始恢复，缓冲两次同时间增量并完成 REST resync；随后审计重复旧 REST，应归为 reference_stale，不标持续分歧、不投递修复、不改变 mirror 深度。

## 函数逐项说明

本文件无具名函数。单行 JSON 数据不执行重放，重建/哈希/状态断言全部在消费者 Rust 测试中；不为数据键创建函数标记。

## 阅读与验证提示

对照 `tests/rest_audit.rs` 的 fixture struct 与上述测试、`pm-orderbook` 的 summary hash 和已验证 WS 谱系。可列出 `cargo test -p pm-marketdata --test rest_audit captured_equal_cutoff_resync_is_reference_stale_without_repair`。静态历史证据及离线测试都不证明当前盘口、网络延迟或生产部署状态。
