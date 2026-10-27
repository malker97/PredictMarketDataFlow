# `crates/pm-marketdata/src/target_refresh.rs`

源码：[target_refresh.rs](../../../../../crates/pm-marketdata/src/target_refresh.rs)，基线 `c676e9e`。

## 职责与关联

为 fail-closed 订单簿提供**单资产隔离 WS 初始全量快照**恢复，不重连主 WS，也不改变主连接 generation。resync/REST audit 等生产者通过有界通道提交 `TargetRefreshRequest`，本 worker 获取独立权威快照，重新验证请求令牌、映射、时间下限和谱系后尝试恢复共享簿；可通知 Redis 并记录因果屏障。

这里的 refresh 是恢复快照，不是 Gamma 市场发现刷新或录制 epoch 轮转。

## 主要类型与约束

- `TargetSnapshotClient` 是可注入的一次性快照异步接口，返回 boxed Send Future；`WsTargetSnapshotClient` 是生产实现，`TargetRefreshError` 区分 Transport/Decode/Mapping/MissingSnapshot/Deadline。
- 默认并发 2、全局启动间距 500ms、一次客户端尝试期限 5s、同资产同 generation 冷却 60s，最多读取 64 个 WS message。全局 pacer 等待在 timeout **之外**，因此入队到完成的总时长可超过 5s；冷却记录时间实际在任务排入 jobs 时，早于真正连接开始。
- `WsTargetSnapshotClient::new` 强制 initial_dump=true，即使主订阅关闭初始 dump。隔离连接仅订阅一个资产，遇到第一本 Book 必须资产和 market 同时匹配，否则报错；普通生命周期/价格事件不是目标快照。
- `StartPacer` 用异步 Mutex 分配起始槽，释放锁后睡眠。`TargetRefreshWorker` 用 FuturesUnordered 控制并发、asset→active map 做 single-flight、asset→deferred map 暂存新 generation 请求、asset→(generation,time) 控制冷却。
- 相同活跃请求、同 generation 的不同请求直接 stale；不同 generation 且通过 preflight 的请求可延后，后到同资产 deferred 会替换前一个。新 generation 不受旧 generation 冷却限制，但仍需等待旧活跃任务完成和全局 pacer。
- 提交须主连接允许恢复且 generation 一致，资产仍在、recovery token 仍匹配、映射正确，快照时间覆盖请求 floor 和当前观察水位，且不是已知严格先前 WS 哈希谱系。比较不了的时间按不覆盖处理；相等时间允许，但不能绕过谱系检查。
- 提交仍调用订单簿现有全量快照验证，只有 `Applied {verified:true}` 且最终 Synced 才算成功。请求进行及 commit 期间持有 raw ingress guard；record_reference_barrier 记录 before/after，不意味着隔离 payload 本身在此写入 raw JSONL。
- `TargetRefreshReport` 汇总 received/stale/delivery_failed/succeeded；`CommitOutcome` 只区分成功和 stale，实际验证失败也归入 stale。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `TargetSnapshotClient::fetch_snapshot`（trait） <!-- source-fn: fetch_snapshot@73 --> | 73 | 客户端、asset、market → Future<Book 或错误> | 定义一次隔离初始全量快照接口，借用参数有效期与 Future 一致；trait 本身无默认 IO 实现。 |
| `WsTargetSnapshotClient::default` <!-- source-fn: default@88 --> | 88 | 无 → 客户端 | 使用公共默认 market WS endpoint 和默认订阅选项，不建立连接。 |
| `WsTargetSnapshotClient::new` <!-- source-fn: new@99 --> | 99 | endpoint、订阅选项 → 客户端 | 保存 endpoint，强制开启 initial_dump，避免继承主订阅禁用 dump 导致恢复必然取不到初始簿。 |
| `WsTargetSnapshotClient::fetch_snapshot`（实现） <!-- source-fn: fetch_snapshot@111 --> | 111 | asset、market → boxed Future | 连接并发送单资产初始订阅，处理文本 PING/PONG 及 WS Ping，解析单/批事件并返回首个匹配 Book。传输/JSON/映射失败报对应错误；关闭或 64 帧仍无全量簿报 MissingSnapshot，关闭动作 best-effort，整体 deadline 由 worker 包裹。 |
| `StartPacer::new` <!-- source-fn: new@200 --> | 200 | 间隔 → pacer | 初始化 next_start 为当前 Instant，使首个请求无需额外间隔。 |
| `StartPacer::acquire` <!-- source-fn: acquire@207 --> | 207 | pacer 引用 → `()` | 锁内预约 max(next_start,now)，推进下个槽后释放锁再睡眠；时刻加法溢出时保留当前槽。 |
| `TargetRefreshWorker::new` <!-- source-fn: new@241 --> | 241 | client、共享簿/连接状态 → worker | 用 Arc 保存客户端和默认限制，初始无 Redis/ingress 状态，指标用独立默认 registry；无网络 IO。 |
| `with_metrics` <!-- source-fn: with_metrics@258 --> | 258 | 消耗 worker、指标 → worker | 接入共享指标，后续按请求 cause 归类恢复结果。 |
| `with_redis_publisher` <!-- source-fn: with_redis_publisher@265 --> | 265 | 消耗 worker、publisher → worker | 安装状态变更通知句柄，不直接发布 Redis 命令。 |
| `with_ingress_status` <!-- source-fn: with_ingress_status@272 --> | 272 | 消耗 worker、raw 状态 → worker | 为隔离请求到 commit 结束建立证据 ingress fence；未安装时使用 noop guard。 |
| `with_limits` <!-- source-fn: with_limits@279 --> | 279 | worker、并发/间距/期限/冷却 → worker | 替换时间限制与 pacer，将并发下限夹为 1；其他零时长原样接受，主要供确定性测试。 |
| `run` <!-- source-fn: run@294 --> | 294 | 消耗 worker、请求 receiver → 汇总报告 | 仅 jobs 未满时收请求；去重、冷却和 preflight 后排入隔离任务，超时转 Deadline，完成后 commit 或计交付失败。保留新 generation deferred 并在旧任务完成后重新 preflight；通道关闭后继续排空 jobs/其后续 deferred，不中断已在执行的恢复。 |
| `preflight` <!-- source-fn: preflight@472 --> | 472 | 簿/连接引用、请求 → `Result<(),静态原因>` | 检查允许恢复、generation、资产存在和请求匹配簿令牌，失败不发隔离连接。检查完会释放锁，commit 必须再次检查防竞态。 |
| `commit_snapshot` <!-- source-fn: commit_snapshot@500 --> | 500 | 共享状态、指标/可选发布器、请求、快照 → CommitOutcome | 先持连接读锁并校验映射/时间，再持簿写锁检查 token、水位和严格先前谱系；调用现有完整快照验证、记录指标差值与因果屏障。释放锁后通知 Redis（成功 BookChanged，否则 StateChanged）；成功记 cause 成功指标，任一过期/验证不成功记 stale。 |
| `timestamp_covers` <!-- source-fn: timestamp_covers@601 --> | 601 | 候选时间、下限 → bool | 使用共享时间比较器，只有可比较且大于等于才 true；不可比较 fail-closed。 |
| `record_delivery_failed` <!-- source-fn: record_delivery_failed@608 --> | 608 | 指标、请求、原因 → `()` | 增加对应 cause 的 delivery_failed 计数并记 error；不修复或清除脏簿，REST 延迟恢复仍有效。 |
| `record_stale` <!-- source-fn: record_stale@625 --> | 625 | 指标、请求、原因 → `()` | 增加对应 cause 的 stale 计数并记 warning，保留 fail-closed 状态，不直接调度重试。 |

## 阅读与验证提示

对照 `tests/target_refresh.rs`、`ws` 的 `TargetRefreshRequest::matches_book`、订单簿恢复令牌/谱系验证，以及 `main.rs` 的 writer 存活顺序。可运行 `cargo test -p pm-marketdata --test target_refresh`。测试使用 mock，而生产隔离 WS 的真实连接、心跳/64 帧边界需单独验证；这里不主动重试，冷却后重发依赖上游生产者。
