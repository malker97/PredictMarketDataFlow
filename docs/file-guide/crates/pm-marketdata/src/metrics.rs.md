# `crates/pm-marketdata/src/metrics.rs`

源码：[metrics.rs](../../../../../crates/pm-marketdata/src/metrics.rs)，基线 `c676e9e`。

## 职责与关联

把 discovery、WS、orderbook、recorder、resync、REST audit、Redis 的计数与四段延迟汇集到 schema=1 的 JSON 快照；生产者拿 `MetricsHandle` 原子更新，读侧 registry 收集并排序，避免热路径锁和排序。Redis 发布计数共享 `PublisherCounters`，不是复制两套易漂移指标。显式 health 求值把实际组件状态映射成既有三类 Redis health payload；metrics 的 SLO 警告只观测，不指挥连接重连。

`main.rs` 从 discovery/connection/books 采集状态调用 `RuntimeHealthSnapshot::evaluate`；`report_to` 仅把结果非阻塞交给 Redis publisher。周期摘要任务只记录 registry 普通快照，默认不自动带 health；本文件不启动 HTTP metrics server，也不隐式 spawn 周期任务。

## 主要类型与约束

- `LatencyStage` 固定四阶段：exchange→receive、receive→decode、decode→apply、apply→publish intent；最后一个是入队意图而非 Redis 网络写完。值为整数微秒，exchange 时间在未来记 clock skew，不塞进非负延迟直方图；缺 timestamp 单独计数。
- `MetricsConfig` 默认 source=pm-marketdata、各段窗口 1024、summary_interval=30s、SLO 全禁用；窗口和周期不能为零。`SloThresholds` 的 None 禁用对应阶段警告，严格 `sample > threshold` 才 breach，相等不告警。
- `Counter` 为内部紧凑数组索引，含 discovery、协议、订单簿、队列错误、恢复原因、audit 和时钟诊断。使用 AtomicU64 的 fetch_add，底层到极值仍会环绕；有些函数返回值用了 saturating_add，不代表存储本身是饱和计数器。
- `AtomicLatencyRing` 固定容量，cursor 发 ticket；slot 用 sample+1 区分零值和未写入。编码 saturating_add 意味着 u64::MAX 的样本导出为 MAX-1；窗口在并发下弱一致，不承诺 ticket 与 slot 组成全局时点事务。`samples_seen` 是生命周期累计写数，`window_samples` 只是保留数。
- 分位数是对有序样本的 nearest rank：`ceil(p*n/100)` 的一基排名，再换成索引；空窗口为 None。只在 snapshot 排序，内存有界，不保留全历史原始样本。
- `MetricsSnapshot` 包含 discovery/websocket/orderbook/recorder/resync/rest_audit/redis/latency 和可选 health。health=None 时字段省略。`ResyncMetrics.outcome_synced` 包括 PendingHandoff，不应解读为所有书都已经 Synced；target_refresh 按 ambiguous cutoff、verified replay hash mismatch、persistent REST mismatch、snapshot rollback stall 四原因细分 requested/delivery_failed/succeeded/stale。旧 generation-wide reconnect 字段为兼容保留，文档注释说明正常为零。
- `ProtocolCounters` 序列化兼容字段仍叫 `last_trade_price_ignored`，内部对应 WsLastTradePriceEvents；不能据旧字段名推断现实现忽略所有 last trade 处理。

### health 的整数与状态语义

- `ComponentHealthState` 是 starting/healthy/degraded/failed，不是用浮点分数概括。`HealthPolicy` 默认 discovery/WS 连续失败阈值 3，Dirty 时长阈值 5 分钟；计数阈值使用 `.max(1)`，配置 0 不会让零次失败直接 Failed。
- discovery 从未成功且失败=0 为 Starting，失败=0 且已有成功为 Healthy，失败达到阈值为 Failed，否则 Degraded。
- WS connected+subscribed+stable 优先 Healthy；断开且失败数达到阈值为 Failed；其他失败数=0 为 Starting，否则 Degraded。打开 socket 或发送订阅不等于稳定 healthy，连接着时即使失败计数高也不走“断开 failed”分支。
- orderbook 以 u64 分别数 Synced/Pending/Dirty/Resyncing 并饱和合计，时长导出整数毫秒。总数 0 或全 Resyncing 为 Starting；全部属于 Synced/Pending 为 Healthy（正常 pending batch 不算故障，但也不是 verified）；全 Dirty 或任何 Dirty 已达到时长阈值为 Failed；剩余混合态 Degraded。阈值 Duration::ZERO 使任一 Dirty 即时失败；不是 `longest_dirty_ms` 四舍五入后的值参与判定。
- Redis payload 的整数与 bool 被转换为十进制/true-false 字符串，None 时间写空串；JSON snapshot 中计数仍为 JSON 整数、可选时间为 null。毫秒/微秒转换向下截断并在过大时饱和，系统时间早于 UNIX epoch 归零。

## 函数逐项说明

### 阶段、计数器与 ring

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `LatencyStage::index` <!-- source-fn: index@45 --> | 45 | stage → usize | 四个枚举依次映射为 0–3，选择对应独立窗口；无动态查表或 I/O。 |
| `LatencyStage::as_str` <!-- source-fn: as_str@56 --> | 56 | stage → &'static str | 返回稳定 snake_case 日志/JSON 术语，不使用 Debug 格式作为解析合同。 |
| `SloThresholds::for_stage` <!-- source-fn: for_stage@83 --> | 83 | self/stage → Option<u64> | 取对应可选 Duration，转换成微秒，溢出饱和；None 继续为 None，亚微秒被截断。 |
| `MetricsConfig::default` <!-- source-fn: default@108 --> | 108 | 无 → config | 返回 1024 样本/30 秒/禁用 SLO 的配置，不开始后台任务。 |
| `AtomicCounters::default` <!-- source-fn: default@223 --> | 223 | 无 → counters | 为所有 Counter 索引建立初值 0 的原子数组，避免运行期哈希映射。 |
| `AtomicCounters::increment` <!-- source-fn: increment@231 --> | 231 | counter → u64 | Relaxed fetch_add(1)，返回旧值饱和加一；副作用是原子存储累加，极值下存储仍可能环绕。 |
| `AtomicCounters::add` <!-- source-fn: add@237 --> | 237 | counter/value → () | Relaxed 批量累加给定 delta，供订单簿聚合计数；没有溢出错误或重置逻辑。 |
| `AtomicCounters::load` <!-- source-fn: load@241 --> | 241 | counter → u64 | Relaxed 读取单个有效原子值，不承诺其他计数在同一事件边界。 |
| `AtomicLatencyRing::new` <!-- source-fn: new@254 --> | 254 | capacity → ring | 分配固定容量 AtomicU64 槽、cursor=0；零容量由 registry 配置层拦截，私有函数自身不返回校验错误。 |
| `AtomicLatencyRing::record` <!-- source-fn: record@264 --> | 264 | sample_us → () | fetch_add ticket 取模选择覆盖槽，以 Release 写 sample.saturating_add(1)，使真实零延迟与空槽可区分。不会在热路径排序或分配。 |
| `AtomicLatencyRing::snapshot` <!-- source-fn: snapshot@270 --> | 270 | threshold/breaches → histogram | Acquire 读取 cursor 与槽，过滤零、解码减一、排序，计算 p50/p95/p99，附累计样本和 SLO 信息。采样与写并发时是弱一致视图。 |
| `percentile` <!-- source-fn: percentile@292 --> | 292 | 有序 samples、percentile → Option<u64> | 空数组 None，非空按 nearest rank 的上取整排名选值并限制索引；调用者负责先排序。 |
| `StageMetrics::new` <!-- source-fn: new@307 --> | 307 | capacity → stage metrics | 创建 ring 和初值 0 的 breach 原子计数，一段一份独立状态。 |

### registry 与 producer

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `MetricsRegistry::default` <!-- source-fn: default@330 --> | 330 | 无 → registry | 用默认 config 调 new 并 expect 合法；只有默认配置内部不再合法时才 panic。 |
| `MetricsRegistry::new` <!-- source-fn: new@337 --> | 337 | config → Result registry | 拒绝空窗口和零周期，建立四窗口、计数数组及共享 Redis counters；不 spawn、不写日志、不连接服务。 |
| `MetricsRegistry::handle` <!-- source-fn: handle@356 --> | 356 | self → handle | Arc clone 共享状态，生产者更新对 registry 立即可见，无复制计数器。 |
| `MetricsRegistry::snapshot` <!-- source-fn: snapshot@367 --> | 367 | self → snapshot | 调 snapshot_inner(None) 导出普通弱一致快照，不自动采 live health。 |
| `MetricsRegistry::snapshot_with_health` <!-- source-fn: snapshot_with_health@373 --> | 373 | 已求值 health → snapshot | 把显式 health 附到相同指标读取路径，health 的采集时点由调用者决定。 |
| `MetricsRegistry::snapshot_inner` <!-- source-fn: snapshot_inner@377 --> | 377 | optional health → snapshot | 标注 schema/墙钟时间，逐项装配 discovery、WS、book、queue、恢复、audit、共享 Redis 和四段延迟。各 Counter 到输出字段映射显式展开，不对生产者加锁，也不是一次跨组件原子读取。 |
| `MetricsRegistry::latency_snapshot` <!-- source-fn: latency_snapshot@480 --> | 480 | stage → histogram | 根据阶段索引选 ring，附该阶段阈值和累计 breaches 后读侧计算分位数。 |
| `MetricsHandle::increment` <!-- source-fn: increment@496 --> | 496 | counter → u64 | 转发共享数组 increment，给 discovery/WS/resync 等内部模块统一写指标入口。 |
| `MetricsHandle::redis_counters` <!-- source-fn: redis_counters@500 --> | 500 | self → Arc<PublisherCounters> | 返回相同 Redis 原子计数器的 Arc clone，使 publisher.metrics 与 registry.snapshot.redis 不重复计数。 |
| `MetricsHandle::record_orderbook_delta` <!-- source-fn: record_orderbook_delta@504 --> | 504 | before/after counters → () | 对成功/失败 hash、rejected/unverified、pending event/flush 各取 saturating_sub，累加统一 Counter；after 小于 before 时不把负差变成巨量计数。 |
| `MetricsHandle::record_recording_error` <!-- source-fn: record_recording_error@546 --> | 546 | RecordingHookError → () | QueueFull 与 WriterClosed 分别增加细分 recorder Counter；不重试录制，也不在此改变连接状态。 |
| `MetricsHandle::record_resync_outcome` <!-- source-fn: record_resync_outcome@554 --> | 554 | outcome → () | Synced/PendingHandoff 合并记 outcome_synced，其余 AlreadySynced/MissingAsset/StaleRequest/Exhausted 各自计数；不再发 recovery 命令。 |
| `MetricsHandle::observe_latency` <!-- source-fn: observe_latency@571 --> | 571 | observation → () | exchange 非负值入 ring、负值记 skew、缺失记 missing；另外三个阶段总是记录观测的整数耗时。返回无动作指令，不可能直接要求断线。 |
| `MetricsHandle::record_latency` <!-- source-fn: record_latency@600 --> | 600 | stage/sample_us → () | 先写 ring，无阈值或 sample<=threshold 结束；严格超限增加 breaches 并输出带 component/source/event_type/stage 的 WARN。计数和日志是唯一 SLO 副作用。 |
| `LatencyObserver for MetricsHandle::observe` <!-- source-fn: observe@627 --> | 627 | owned observation → () | trait 适配转借用 observe_latency，不复制额外窗口或引入第二种超限策略。 |
| `MetricsSnapshot::to_json` <!-- source-fn: to_json@827 --> | 827 | self → serde_json Result String | 序列化紧凑 JSON，不写文件/网络；保留 serde 错误供摘要任务记录警告。 |
| `protocol_snapshot` <!-- source-fn: protocol_snapshot@832 --> | 832 | counters → ProtocolCounters | 把协议帧、事件、映射、应用、断线、录制和传输计数逐项投影；特意沿用 last_trade_price_ignored 旧输出键承载内部 last trade event 计数。 |

### health 与周期日志

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `ComponentHealthState::as_str` <!-- source-fn: as_str@879 --> | 879 | state → &'static str | 精确映射四个状态为 starting/healthy/degraded/failed，Redis 与 JSON 共用术语。 |
| `HealthPolicy::default` <!-- source-fn: default@901 --> | 901 | 无 → policy | 返回两类连续失败阈值 3 和 Dirty 5 分钟边界，不把空书判故障。 |
| `RuntimeHealthSnapshot::evaluate` <!-- source-fn: evaluate@975 --> | 975 | discovery/ws/books/policy → health | 调三个分类函数，拷贝失败计数、错误、success/retry 时间及 WS 标志，聚合当前 books；只读求值，不修改健康源或触发恢复。 |
| `RuntimeHealthSnapshot::report_to` <!-- source-fn: report_to@1007 --> | 1007 | publisher → [enqueue result;3] | 按 market_ws、discovery、validation 顺序 try_send 三个 health payload，各返回独立入队结果；不 await Redis，不保证三项都成功。 |
| `RuntimeHealthSnapshot::redis_health_updates` <!-- source-fn: redis_health_updates@1018 --> | 1018 | self → 3组(component,payload) | 构造准确 state 与字段：WS 布尔/重试、discovery 错误/时间、book 分类数/最长 Dirty；所有附加值转字符串，None 时间/错误用空串。无外部写入。 |
| `classify_discovery` <!-- source-fn: classify_discovery@1069 --> | 1069 | health/policy → state | 无成功零失败 Starting，有成功零失败 Healthy；失败达到 max(threshold,1) Failed，其余 Degraded。恢复 success 清失败后可回 Healthy。 |
| `classify_market_ws` <!-- source-fn: classify_market_ws@1082 --> | 1082 | connection health/policy → state | connected/subscribed/stable 优先 Healthy；断开且失败达到至少 1 的阈值 Failed；其余零失败 Starting、有失败 Degraded。仅 connected 不足以 Healthy。 |
| `orderbook_health` <!-- source-fn: orderbook_health@1096 --> | 1096 | books/policy → validation health | 饱和统计四态，取当前 Dirty 最长 Duration；空/全 Resyncing Starting，全 Synced/Pending Healthy，全 Dirty 或任一 Dirty 超时 Failed，其他 Degraded。导出整数毫秒但判超时比较原始 Duration。 |
| `run_periodic_metrics_summary` <!-- source-fn: run_periodic_metrics_summary@1139 --> | 1139 | registry/watch shutdown → async () | 初始 shutdown=true 直接返回，设 Skip ticker 并消耗首次立即 tick，之后按周期记录无 health 的 JSON summary；序列化失败 WARN，watch=true 或发送者关闭即退出。不会补跑堆积 tick 或发 recovery。 |
| `unix_time_ms` <!-- source-fn: unix_time_ms@1179 --> | 1179 | 无 → u64 | 用 system_time_ms 转当前墙钟，给 snapshot 标时，不是单调延迟时钟。 |
| `system_time_ms` <!-- source-fn: system_time_ms@1183 --> | 1183 | SystemTime → u64 | UNIX epoch 之前归零，毫秒向下截断，超 u64 饱和；不返回时钟错误。 |
| `duration_ms` <!-- source-fn: duration_ms@1191 --> | 1191 | Duration → u64 | 转整数毫秒并饱和，保留 health JSON 无浮点语义。 |
| `optional_u64` <!-- source-fn: optional_u64@1195 --> | 1195 | Option<u64> → String | Some 转十进制，None 变空串，用于既有 Redis health 字符串字段协议。 |

## 阅读与验证提示

- 本文件无内嵌测试；[metrics_health 集成测试](../../../../../crates/pm-marketdata/tests/metrics_health.rs) 覆盖 nearest-rank、计数接线、SLO 仅告警、三组件健康恢复及 Redis 计数共享。调用侧见 [main.rs](../../../../../crates/pm-marketdata/src/main.rs)、[WS](../../../../../crates/pm-marketdata/src/ws/mod.rs)、[Redis](../../../../../crates/pm-marketdata/src/redis.rs)。
- 可运行 `cargo test -p pm-marketdata --test metrics_health`；文档任务未执行。`git diff --check` 只能确认文档空白格式，不证明并发 ring 线性一致。
- 快照不应拿相邻计数差一作一致性故障；指标是观测，不是业务事件账本。ring 极端 u64 编码、原子计数环绕、并发弱一致是当前实现边界，不将注释中的 lock-free 宣称扩展为无限精度或强一致统计。
