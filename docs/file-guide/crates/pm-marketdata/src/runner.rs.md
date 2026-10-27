# `crates/pm-marketdata/src/runner.rs`

源码：[runner.rs](../../../../../crates/pm-marketdata/src/runner.rs)，基线 `c676e9e`。

## 职责与关联

将 Gamma 客户端、最后成功订阅集合、健康状态和周期调度组装为发现循环。`main.rs` 启动此任务，接收 `DiscoveryUpdate` 后向主 WS 发 `ApplySubscriptionDiff`。本模块不直接修改订单簿，也不主动关闭主连接。

## 主要类型与约束

- `DiscoveryUpdate::Refreshed` 带完整增删改 diff（允许空）及已恢复健康；`Failed` 只带降级健康。`RunnerError` 唯一终止错误为更新接收端丢弃。
- `DiscoveryRunner` 持有 Gamma、`SubscriptionSet`、`DiscoveryHealth`、成功间隔、失败退避、统一指标和币种白名单；默认四币全选。
- 每轮立即开始发现，完成并成功发送更新后才等待：成功等固定间隔，失败等健康状态计算的指数退避。发送有背压，间隔不是固定墙钟 tick。
- 到期淘汰间接依赖 Gamma 的结束时间窗口与后续**成功整轮刷新**；失败时绝不清空旧订阅。没有本地 end_time 定时器。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `DiscoveryRunner::new` <!-- source-fn: new@56 --> | 56 | 客户端、间隔、退避 → runner | 初始化空订阅、健康与默认独立指标、四币名单；构造不请求 Gamma，也不额外校验间隔。 |
| `with_metrics` <!-- source-fn: with_metrics@70 --> | 70 | 消耗 runner、指标句柄 → runner | 替换默认指标，使发现计数进入进程共享 registry。 |
| `with_crypto_symbols` <!-- source-fn: with_crypto_symbols@77 --> | 77 | 消耗 runner、币种列表 → runner | 原样保存白名单，不在此去重或拒绝空列表；daemon 配置层负责这些限制。 |
| `subscriptions` <!-- source-fn: subscriptions@84 --> | 84 | runner 引用 → 集合引用 | 只读暴露最后成功刷新安装的订阅。 |
| `health` <!-- source-fn: health@90 --> | 90 | runner 引用 → 健康引用 | 返回当前连续失败、上次成功及重试状态，不重新计算健康等级。 |
| `refresh_once` <!-- source-fn: refresh_once@97 --> | 97 | 可变 runner → diff 或 Gamma 错误 | 增加尝试计数并发现全部候选；仅加密来源应用币种白名单，成功替换集合/清失败/记成功时间。失败只更新健康与失败计数，保留旧订阅并原样返回错误。 |
| `run` <!-- source-fn: run@122 --> | 122 | 可变 runner、更新 sender → `Result<()>` | 无限执行刷新，记录日志并发送成功/失败健康快照，再等待相应时长；发送失败或等待时发现接收端关闭即返回 `UpdateReceiverDropped`。正在进行的单轮 HTTP 不会因接收端关闭立即取消，要先完成该轮。 |

## 阅读与验证提示

对照 `gamma.rs` 的有界完整分页、`discovery.rs` 的集合替换和 `main.rs` 的接收端生命周期。可列出 `cargo test -p pm-marketdata --test market_discovery` 验证其依赖的纯逻辑；该测试并不直接覆盖 runner 的异步调度/网络失败路径。
