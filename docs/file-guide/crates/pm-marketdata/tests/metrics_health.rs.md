# `crates/pm-marketdata/tests/metrics_health.rs`

源码：[metrics_health.rs](../../../../../crates/pm-marketdata/tests/metrics_health.rs)，基线 `c676e9e`。

## 职责与关联

验证统一 metrics/health 的公开集成路径：四段延迟分位数与 JSON 兼容字段、真实 WS→orderbook 计数接线、SLO 告警不控制连接、discovery/WS/orderbook 的健康迁移与恢复，以及 Redis publisher 和 registry 共用原子计数器。本文件不启动外部行情源、Redis 服务或 daemon；用本地 book fixture、tracing Layer 和 AlwaysOkRedis 替身。

## 主要类型与约束

- MARKET/YES_ASSET/NO_ASSET 都是固定测试身份。`market` 为 CryptoHourly 双结果市场，tick_size=0.01；`signed_snapshot` 用库 hash 生成函数给构造的盘口计算摘要，非外部签名验证。
- `latency_sample(n)` 让 exchange→receive 和三个单调阶段差值都等于 n 微秒，方便四窗口使用相同的已知分位数断言；saturating 运算避免 fixture 自身溢出。
- `WarnCounter` 是实现 tracing Layer 的 Arc<AtomicU64> 计数器，只数 WARN；作用域 with_default 不安装全局 subscriber，不把日志正文当解析协议。
- `AlwaysOkRedis` 返回立即成功的 boxed future，claim epoch 固定为 1；它仅适配 RedisViewClient 接口，不验证 Lua、连接、TTL、证据 gate 或写入持久性。
- health 数量是整数，Redis fields 为字符串。默认 failure threshold=3；book 初始全 Resyncing 为 Starting，两个已验证 book Healthy，一个 Dirty+一个 Synced 在超时前 Degraded，任一 Dirty 超时或全 Dirty Failed，恢复重建后 Healthy。Duration::ZERO 用于确定性触发超时，而不是测试真实等待一小时。

## 函数逐项说明

### fixture helpers

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `price` <!-- source-fn: price@24 --> | 24 | &str → Price | 解析定点价格，fixture 非法时 expect panic，不使用浮点近似构造价格。 |
| `size` <!-- source-fn: size@28 --> | 28 | &str → Size | 解析定点数量，非法测试文本会 panic，让错误暴露在 fixture 初始化而不是后续 hash 比较。 |
| `level` <!-- source-fn: level@32 --> | 32 | price/size 字符串 → BookLevel | 组合两个解析 helper 建立档位；没有盘口更新或计数副作用。 |
| `market` <!-- source-fn: market@39 --> | 39 | 无 → DiscoveredMarket | 返回固定 condition/yes/no、CryptoHourly、开放下单与 tick/neg-risk 元数据，供 BookSet 建双资产映射。不是 discovery 网络调用。 |
| `signed_snapshot` <!-- source-fn: signed_snapshot@58 --> | 58 | asset_id/timestamp → OrderBookResponse | 构造 bid=0.4/ask=0.6、数量100、last_trade=0.5 等完整快照，再计算并填 summary hash；hash 失败 expect panic，便于真实订单簿验证路径成功。 |
| `latency_sample` <!-- source-fn: latency_sample@75 --> | 75 | sample_us → LatencyObservation | 墙钟 receive=10000+n、exchange=10000，单调时刻 0/n/2n/3n；令四段正常差值相同，dispositions=1，无 I/O。 |

### 延迟、协议接线与告警

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `lock_free_latency_ring_reports_correct_nearest_rank_percentiles_and_json` <!-- source-fn: lock_free_latency_ring_reports_correct_nearest_rank_percentiles_and_json@88 --> | 88 | 无 → () | 容量100写1..100，四段都应 p50=50/p95=95/p99=99 且 seen/window=100；JSON 检查 schema、last_trade_price_ignored 旧键、旧 reconnect 零值和四原因 target_refresh 嵌套字段。另容量5写1..10，确认只保留5个且中位8，累计仍10。 |
| `existing_ws_and_orderbook_counters_are_wired_into_the_unified_snapshot` <!-- source-fn: existing_ws_and_orderbook_counters_are_wired_into_the_unified_snapshot@160 --> | 160 | 无 → () | 带 registry handle 的 MarketWsProtocol 处理真实可验证 book JSON，断言帧/事件/应用/hash 成功计数；再输入未最终验证的 price_change 并 quiet finalize，验证 pending event/flush 与 hash 失败计数各推进。只处理内存事件，不连接 WS。 |
| `slo_breach_only_warns_and_never_disconnects_the_market_ws` <!-- source-fn: slo_breach_only_warns_and_never_disconnects_the_market_ws@221 --> | 221 | 无 → () | 四阶段阈值10µs，先连接/订阅，局部 tracing subscriber 中提交超限观测；断言每段 breach=1、共4 WARN、connection health 与断线计数均不变。证明 metrics 超限是观测，不是重连控制通路。 |
| `WarnCounter::on_event` <!-- source-fn: on_event@271 --> | 271 | event/context → () | 仅当 metadata level==WARN 时 Relaxed 原子加一；忽略其他级别与 context，不解析 message，不阻塞事件发出。 |

### 健康迁移与载荷

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `discovery_health_transitions_starting_healthy_degraded_failed_and_recovers` <!-- source-fn: discovery_health_transitions_starting_healthy_degraded_failed_and_recovers@279 --> | 279 | 无 → () | 默认 discovery 从未成功时 Starting，记录一次 success 后 Healthy，一次 failure Degraded，累计三次 Failed，再 success 回 Healthy；每步重新 evaluate，验证不被历史故障永久锁死。 |
| `market_ws_health_transitions_starting_healthy_degraded_failed_and_recovers` <!-- source-fn: market_ws_health_transitions_starting_healthy_degraded_failed_and_recovers@307 --> | 307 | 无 → () | 用显式 Duration 模拟连接、订阅、跨10秒稳定期，Starting→Healthy；首断线 Degraded，三次未稳定失败 Failed，再稳定运行恢复 Healthy，不实际 sleep 或建 socket。 |
| `orderbook_health_transitions_and_maps_counts_into_t24_health_payload` <!-- source-fn: orderbook_health_transitions_and_maps_counts_into_t24_health_payload@342 --> | 342 | 无 → () | 双 book 初始 Resyncing/Starting，完成可验证 resync 后 Healthy；逐个 mark_dirty 验证混合 Degraded、零时长阈值 Failed及全 Dirty Failed。检查 Redis 第三个 payload 的 state/total/dirty 字符串和 legacy runtime key，最后重新 begin/complete_resync 证明恢复 Healthy。 |

### Redis 接口替身与共享计数

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `AlwaysOkRedis::claim_producer_epoch` <!-- source-fn: claim_producer_epoch@441 --> | 441 | self/source/instance → RedisEpochFuture | 忽略实际身份，返回立即 Ok(1) 的 future，满足 publisher 启动接口；不模拟竞争 fencing 或 epoch 持久化。 |
| `AlwaysOkRedis::write_asset` <!-- source-fn: write_asset@449 --> | 449 | self/asset write → RedisViewFuture | 忽略资产写入载荷并异步返回 Ok，不写 Redis；只为隔离 metrics 测试所需。 |
| `AlwaysOkRedis::write_health` <!-- source-fn: write_health@456 --> | 456 | self/health writes → RedisViewFuture | 对健康批次直接 Ok，不检查 key/TTL/字段；相关 payload 正确性由前一测试显式断言而非这个替身保证。 |
| `AlwaysOkRedis::write_reference_evidence_health` <!-- source-fn: write_reference_evidence_health@463 --> | 463 | self/evidence health write → RedisViewFuture | source gate 写接口空实现返回 Ok；不证明消费者读取 gate 或 per-asset locator 的完整性。 |
| `redis_publisher_reuses_registry_atomic_counters_instead_of_duplicating_them` <!-- source-fn: redis_publisher_reuses_registry_atomic_counters_instead_of_duplicating_them@472 --> | 472 | 无 → async () | spawn_with_metrics 用 AlwaysOkRedis 和空 SharedBookSet，入队一条 discovery health 后，publisher.metrics 与 registry.snapshot.redis 的 intents_received 都应为1。drop handle 后主动 abort task 并断言 JoinError cancelled，避免测试留下后台任务；并未等待真实 Redis 写成功。 |

## 阅读与验证提示

- 被测 [metrics.rs](../../../../../crates/pm-marketdata/src/metrics.rs) 定义整数分位数、阈值与健康分类；协议/共享计数依赖 [ws/protocol.rs](../../../../../crates/pm-marketdata/src/ws/protocol.rs) 与 [redis.rs](../../../../../crates/pm-marketdata/src/redis.rs)。
- 可运行 `cargo test -p pm-marketdata --test metrics_health`，本文档任务未执行。测试不连外部服务，但不代表覆盖了 ring 并发竞争、所有 u64 极值、全 Pending 的健康分支、错误 Redis 实现或周期摘要定时逻辑。
- JSON 中的计数和耗时是整数；Redis health fields 的 `"2"` 与 JSON 的 `2` 类型不同。last_trade_price_ignored 与旧 reconnect 字段用于接口兼容，不能只凭名称推断新的处理流程。
