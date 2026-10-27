# `crates/pm-marketdata/src/resync.rs`

源码：[resync.rs](../../../../../crates/pm-marketdata/src/resync.rs)；基线：`c676e9e`。

## 职责与关联

本文件是 WebSocket 摄取之外的有界 REST 订单簿恢复器：消费 `ResyncRequest`，对同资产请求按版本合并，以全局节拍、并发上限和分轮重试调用 `/book`，最终交给 `pm-orderbook` 的 `complete_resync` 验证及回放。REST 返回成功不代表本地已恢复，只有状态机验证后的 `Synced` 才可作为健康簿使用；未完实时批次可以交还 `Pending`。

`src/main.rs` 把同一 `SharedBookSet`、`SharedConnectionState`、录制器、指标、Redis 发布钩子交给 WS、恢复器和 REST 审计，并让审计与恢复共享 `RestRequestPacer`。`ws/protocol.rs` 产生恢复请求；`rest_audit.rs` 在持续差异成立后也产生请求。这里仅投递目标 fresh snapshot 命令，实际目标快照 I/O 及安装由 `target_refresh.rs` 负责，不在此强制重连整个 WS 会话。

## 主要类型与约束

- `RestBookPayload` 同时保存类型化 `snapshot` 与原始 JSON `raw`，前者验证，后者录制，避免丢失响应字段。`RestClientError` 分运输、HTTP 非成功、解码三类；`RestBookClient` 是可注入的异步只读网络边界。
- `ClobRestClientConfig` 默认超时 15 秒，设置 User-Agent 和 API origin；构建不发请求，`get_book` 才发 GET 并携带 `token_id`。
- `ResyncWorkerConfig` 默认并发 8、每轮共 3 次尝试、100ms 起步指数退避至 2 秒；rollback/模糊截止点类重试额外至少等 500ms。`RestRateLimit` 默认每秒均匀 100 次启动，不是瞬时 burst 令牌桶。
- `RecoveryToken` 的 incarnation 表示簿恢复谱系，revision 表示该谱系的证据版本；`RequestVersion` 还纳入 market、WS generation，**不纳入 trigger**。只有 market、generation、incarnation 都相同才比较 revision，跨 incarnation 不做数值“大小”仲裁，必须服从 live book 权威。
- `PendingRequest` 保存跨轮耗尽计数与 rollback stall 证据；`ActiveRequest` 保存当前轮、至多一个最新替代请求和 watch 通知；`DelayedRequest` 保存跨轮启动时间。`CompletedRound` 将请求版本、实际工作量、supersession 结果送回调度器。
- `RoundSupersession::External` 表示新请求取代旧轮；`Internal` 表示没有外部请求但在途期间同 incarnation 证据推进，需用 continuation token 重新排队。被取代轮累计实际 I/O 指标，不冒充一个最终业务 outcome。
- `ResyncAssetOutcome` 区分真正恢复、Pending 交接、已有健康状态、资产消失、请求失效、轮耗尽。`ResyncRunReport.outcomes` 实际可含同资产多轮 Exhausted 与最终 Synced，不能理解为每资产恰好一项。
- `ExhaustionReconnectCandidate` 虽保留 reconnect 命名，当前效果是 target-scoped refresh：模糊截止点、已验根后回放 hash 失败、同代完整性故障引发的 rollback stall 三类。整个轮的每次失败必须给出相同候选；运输错误、坏 REST hash、混合原因均打断资格。
- rollback stall 需同候选累计至少 3 轮且从首轮证据起至少 15 秒，两条件缺一不可。目标刷新同资产同 generation 成功投递后冷却 60 秒；满/关闭通道不启动冷却，保持 Dirty 并继续 REST 长退避。

### 恢复仲裁与 fail-closed 边界

1. 入队要求 WS 已连接且订阅成功、generation 一致、market 匹配、簿仍为 Dirty/Resyncing，token 必须属于当前 incarnation；同谱系较旧生产者 revision 可先入队，实际尝试前追到当前 revision。
2. `begin_attempt` 将 Dirty 转 Resyncing 并捕获 token；pacer 等待后再检查连接，在途响应安装前还要检查 generation 与**完整 token 相等**。断线、资产重建、新证据均不能被迟到 REST 越过。
3. 成功响应先录制，再检查 asset/market，之后调用状态机。REST 快照旧于已观察水位不能回滚；同时间戳必须满足截止点证明；回放未齐可以 Pending，而不是强判 hash mismatch。
4. 无原始录制 receipt、非自包含回放根、验证不成功，只建立 reference barrier；只有独立 REST 根已验证且与最终簿回放等价、有原始 context 的 Synced 才建立 `VerifiedRoot`。录制失败不等于停止业务恢复，但会撤销参考证据完整性并请求 Redis 全量重校。
5. 每轮耗尽后保持非健康状态；请求通道仍开则按 5、10、20…最多 300 秒跨轮重排。通道关闭会把已有 delayed 提前移到 pending 排空，但不再新增无限耗尽重试。

## 函数逐项说明

### REST 边界与配置

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `RestBookPayload::from_snapshot` <!-- source-fn: from_snapshot@52 --> | 52 | 类型化快照 → `Result<RestBookPayload, RestClientError>` | 序列化快照为 JSON 并保留原对象，供 mock/适配器组成双表示响应；序列化失败映射为 Decode，不修改簿。 |
| `RestBookClient::get_book`（trait 声明） <!-- source-fn: get_book@76 --> | 76 | 借用 client、asset ID → boxed Send future | 约定异步获取一个完整快照与原始 JSON，生命周期受借用约束；返回结构化客户端错误，不允许通过此接口直接修改本地簿。 |
| `ClobRestClientConfig::default` <!-- source-fn: default@94 --> | 94 | 无 → 配置 | 使用默认 CLOB origin、版本化 User-Agent 和 15 秒请求超时；本函数不构建连接、不执行网络请求。 |
| `ClobRestClient::new` <!-- source-fn: new@112 --> | 112 | HTTP 配置 → `Result<Self, RestClientError>` | 拒绝零超时与空 origin，裁剪空白及尾斜杠后构造 `/book` URL，再构建 reqwest client；URL/客户端构建错误统一为 Transport。 |
| `ClobRestClient as RestBookClient::get_book` <!-- source-fn: get_book@136 --> | 136 | asset ID → 响应 future | GET `/book?token_id=…`；非 2xx 返回 HttpStatus，发包/读 body 失败返回 Transport，JSON 或类型化 schema 失败返回 Decode，同时保留完整 raw JSON。 |
| `RestRateLimit::default` <!-- source-fn: default@174 --> | 174 | 无 → 速率配置 | 默认 100 次/秒，按注释留出公开端点预算余量；只是本进程配置，不保证其他调用者也遵守。 |
| `RestRateLimit::spacing` <!-- source-fn: spacing@185 --> | 185 | requests、period → `Result<Duration, ResyncConfigError>` | 用 period/requests 求均匀启动间距；零值报 InvalidRateLimit，结果小于纳秒表示能力报 RateLimitTooFine，防止零间距自旋。 |
| `ResyncWorkerConfig::default` <!-- source-fn: default@215 --> | 215 | 无 → 工作器配置 | 设置并发 8、3 次/轮、100ms 至 2s 指数退避、500ms rollback 下限和默认速率；次数包含第一次而非额外重试数。 |
| `ResyncWorkerConfig::validate` <!-- source-fn: validate@254 --> | 254 | 借用配置 → 间距或配置错误 | 逐项拒绝零并发、零次数、零初始退避、倒置上限和不足 500ms 的 rollback floor，最后验证速率并返回 spacing；构造阶段失败，不留下运行任务。 |

### 请求版本、工作量与节拍

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `PendingRequest::new` <!-- source-fn: new@379 --> | 379 | 请求 → 待处理项 | 将耗尽轮数归零、stall 证据置空；真正新版本替换旧项时重新开始这两条历史，而重复请求不会调用它覆盖旧证据。 |
| `RequestVersion::of` <!-- source-fn: of@396 --> | 396 | 请求引用 → 版本 | 复制 market、connection generation 与 RecoveryToken；不复制 trigger，所以只换故障文案仍可能是完全重复版本。 |
| `RequestVersion::precedes_in_same_lineage` <!-- source-fn: precedes_in_same_lineage@404 --> | 404 | 两个版本 → bool | 仅在 market、generation、incarnation 全相同时判 revision 较小为旧版本；跨谱系不能用 token 数值判断权威，以免 wrap/readd 后旧请求反压新请求。 |
| `coalesce_request` <!-- source-fn: coalesce_request@457 --> | 457 | 请求、live 权威判断、三个队列 → disposition | 依次查 queued、active、delayed：相等为 Duplicate；无权威或同谱系倒退为 Stale；其余替换为新 PendingRequest。active 保存 replacement 并 watch 通知；delayed 新版本立即进入 pending，重复项则保留原截止时间和 stall 证据。 |
| `request_was_superseded` <!-- source-fn: request_was_superseded@523 --> | 523 | watch receiver → bool | 只读当前 watch 值是否 Some，不消费版本；作为发包、应用响应和重试前的低成本停止检查。 |
| `wait_for_retry_or_supersession` <!-- source-fn: wait_for_retry_or_supersession@527 --> | 527 | 延迟、可变 watch → bool | 在固定 retry deadline 与版本变化之间等待，已有替代或收到 Some 返回 true；watch 关闭仍睡完原 deadline 返回 false，不因通道关闭忙循环。 |
| `ResyncRunReport::record_work` <!-- source-fn: record_work@552 --> | 552 | 单轮结果引用 → 无 | 饱和累加 REST 次数、客户端失败、验证失败和录制失败，不插入 outcome；被取代轮仍应计入真实成本。 |
| `ResyncRunReport::record` <!-- source-fn: record@563 --> | 563 | 拥有单轮结果 → 无 | 先累计工作量再追加 outcome；不做资产去重，所以跨轮 Exhausted 都可保留。 |
| `RestRequestPacer::new` <!-- source-fn: new@577 --> | 577 | 速率 → `Result<Self, ResyncConfigError>` | 验证可表示的间距并调用内部构造；可放入 Arc 供审计和恢复共享同一个启动预算。 |
| `RestRequestPacer::from_spacing` <!-- source-fn: from_spacing@582 --> | 582 | 已验证间距 → pacer | 初始化互斥保护的 next_start 为当前 Tokio Instant；私有路径依赖调用方已验证 spacing。 |
| `RestRequestPacer::acquire` <!-- source-fn: acquire@590 --> | 590 | 借用 pacer → 异步完成 | 锁内预留 max(next_start, now) 并推进下一个时隙，锁外睡到预留时间；checked_add 溢出时保留 start，互斥锁不跨 sleep 持有。 |
| `WorkerContext::clone`（Clone 实现） <!-- source-fn: clone@620 --> | 620 | 上下文引用 → 共享副本 | 克隆配置和 hook，Arc 共享 client/pacer，并共享 books、连接、指标及发送器；各 job 并非独立限流器或独立簿。 |

### 工作器构造与调度

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `ResyncWorker::new_assuming_connected` <!-- source-fn: new_assuming_connected@648 --> | 648 | client、books、recording、配置 → 构造结果 | 创建已连接且已订阅的合成 session，再走正常构造；只供确定性 harness，生产不能以此绕过真实 WS gate。 |
| `ResyncWorker::new` <!-- source-fn: new@661 --> | 661 | 客户端、共享簿/连接、hook、配置 → 构造结果 | 先验证配置，再创建本地 pacer、默认指标及无刷新/发布钩子的上下文；不调用 REST、不改簿。 |
| `ResyncWorker::with_target_refresh_sender` <!-- source-fn: with_target_refresh_sender@686 --> | 686 | self、bounded sender → self | 安装目标刷新协调器通道，使符合条件的耗尽轮能非阻塞申请 fresh dump；不立即发命令。 |
| `ResyncWorker::with_metrics` <!-- source-fn: with_metrics@696 --> | 696 | self、指标 handle → self | 替换默认 registry handle，把运行报告对应事件汇入进程指标；不改已有请求/簿。 |
| `ResyncWorker::with_rest_pacer` <!-- source-fn: with_rest_pacer@703 --> | 703 | self、共享 pacer → self | 替换构造时的本地节拍器；生产用它与 REST 审计共享全局预算，而不是各自独享配置额度。 |
| `ResyncWorker::with_redis_publisher` <!-- source-fn: with_redis_publisher@710 --> | 710 | self、发布 handle → self | 安装非阻塞状态/簿变更通知路径；worker 不直接等待 Redis 网络完成。 |
| `ResyncWorker::run` <!-- source-fn: run@716 --> | 716 | self、无界请求 receiver → `ResyncRunReport` | 用 pending/active/delayed 和 FuturesUnordered 维持每资产最多一轮、全局并发上限，优先消费请求并按版本合并；完成时处理 replacement、外部/内部 supersession、终态与耗尽后的目标刷新/长退避。通道关闭将 delayed 提前排空且停止新增耗尽重排；所有队列和 jobs 清空才返回，报告累计实际工作及各轮 outcomes。 |

### 单资产恢复与状态机保护

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `WorkerContext::request_matches_current_authority` <!-- source-fn: request_matches_current_authority@1004 --> | 1004 | 请求 → bool | 持连接读锁检查恢复许可/generation，再检查资产、market、Dirty/Resyncing 与 token 权威；允许当前 incarnation 中不大于 live revision 的排队请求，随后由尝试前刷新追平。 |
| `WorkerContext::process_request` <!-- source-fn: process_request@1032 --> | 1032 | 请求、supersession receiver → 单轮结果和 supersession | 每次先更新同谱系 revision、begin_attempt、等待全局节拍并重查 session，再在 ingress fence 中 REST I/O、录制、映射检查、CAS 安装；运输/映射错误和验证失败分别计数并按状态安全重试。遇新请求可停止旧轮但不会 select 取消已经发出的 REST；同谱系在途证据变化可继续新 token，最后一次遇此变化则返回 Internal 重新排队而非假耗尽。 |
| `WorkerContext::begin_attempt` <!-- source-fn: begin_attempt@1384 --> | 1384 | 请求 → `BeginAttempt` | 在连接读锁与簿写锁下要求 generation、market、完整请求 token 匹配；健康/Pending/消失资产直接返回对应结果，Dirty 以观察水位或簿 timestamp 开始恢复并记录 barrier。begin_resync 失败会 mark_dirty、告警，只有最终 Resyncing 才返回捕获的 generation/token 并发状态通知。 |
| `WorkerContext::refresh_same_episode_revision` <!-- source-fn: refresh_same_episode_revision@1458 --> | 1458 | 可变请求 → bool | 要求当前连接可恢复、generation/market/incarnation 一致且状态仍 Dirty/Resyncing，然后把请求 token 替换为 live token；不修改 book，不跨 incarnation 认领恢复。 |
| `WorkerContext::complete_attempt` <!-- source-fn: complete_attempt@1482 --> | 1482 | 请求、快照、起始 generation/token、可选录制 context → `CompleteAttempt` | 独立构造快照根后，锁内再次校验连接、映射、完整 token 与 Resyncing，先验证运输回放流再执行 complete_resync；精确区分 Synced、Pending 和验证失败，并据状态/计数差生成同质升级候选。计算指标增量和 reference transition：只有有 raw context、独立根验证成功、最终等价且健康时才 VerifiedRoot，否则写 barrier，最后发 BookChanged；跨证据返回可选同谱系 continuation，绝不覆盖新 WS 状态。 |
| `WorkerContext::request_still_needs_resync` <!-- source-fn: request_still_needs_resync@1717 --> | 1717 | 请求 → bool | 复用 live 权威谓词，供调度器在非 Exhausted 结果后决定是否因当前状态仍脏而再排；不是只看上一轮 outcome。 |
| `WorkerContext::terminal_outcome_for_current_state` <!-- source-fn: terminal_outcome_for_current_state@1721 --> | 1721 | 请求、已耗次数 → 可选 outcome | 只读资产及 market，消失/错映射立即终止；当前 Synced 返回 AlreadySynced，Pending 返回交接并保留次数，Dirty/Resyncing 返回 None。用于迟到运输/映射失败不再污染已由 WS 恢复的簿；本函数不校验连接/token，写路径另行验证。 |
| `WorkerContext::finish_exhausted_round` <!-- source-fn: finish_exhausted_round@1749 --> | 1749 | 请求、次数 → 新 token 或终态 | 委托当前 episode 的安全 mark_dirty，使用 round_exhausted barrier 原因；返回 token 让跨轮跟踪继续属于实际 live 谱系。 |
| `WorkerContext::ensure_dirty` <!-- source-fn: ensure_dirty@1757 --> | 1757 | 请求、次数 → 新 token 或终态 | 失败尝试后调用统一 dirty 路径并使用 ensure_dirty 原因；不会自行绕过 Pending、健康簿或 incarnation 检查。 |
| `WorkerContext::mark_dirty_for_current_episode` <!-- source-fn: mark_dirty_for_current_episode@1765 --> | 1765 | 请求、次数、barrier 原因 → token/终态 | 检查连接代、映射、状态和同 incarnation 后 mark_dirty(ExternalMark)，捕获新 token、记录前后状态 barrier 并通知 Redis；若 WS 已健康或 Pending 则只返回终态不写。允许同 incarnation revision 推进而不要求原 revision 相等，具体故障证据的保留由 OrderBook::mark_dirty 决定。 |
| `WorkerContext::retry_delay` <!-- source-fn: retry_delay@1825 --> | 1825 | 失败序号 → Duration | 按配置计算有上限指数退避，第一次失败使用 initial_backoff；没有等待或 I/O。 |
| `WorkerContext::retry_after` <!-- source-fn: retry_after@1833 --> | 1833 | 失败序号、rollback 标志 → 可选延迟 | 到达本轮 max_attempts 返回 None；否则常规指数延迟，rollback 类取其与 500ms 配置 floor 的较大值，floor 可高于常规 max_backoff。 |
| `WorkerContext::log_retry` <!-- source-fn: log_retry@1844 --> | 1844 | 请求、次数、可选等待、错误 → 无 | 输出结构化 warn，含资产/market、当前与最大次数、等待毫秒和错误；无下一次时记录等待为零，不负责实际睡眠。 |
| `WorkerContext::log_exhaustion_requeue` <!-- source-fn: log_exhaustion_requeue@1865 --> | 1865 | 请求、耗尽轮数、长等待、错误 → 无 | 输出跨轮重排 warn，区分每轮尝试上限与已耗尽轮数；不向队列发消息或修改 book。 |
| `WorkerContext::try_escalate_exhaustion` <!-- source-fn: try_escalate_exhaustion@1886 --> | 1886 | 请求、候选、成功刷新时间表 → 升级结果 | 无候选/通道、连接不可恢复、generation 不符、同代冷却中或 live book 不再匹配时不投递；通过检查后带 live token、cause、floor 构建目标刷新请求并 try_send。只有成功才登记冷却；失败记录错误并返回 DeliveryFailed，不能把 book 置健康或停止 REST requeue。 |
| `WorkerContext::notify_asset` <!-- source-fn: notify_asset@2018 --> | 2018 | asset ID、变更类型 → 无 | 有发布器才 best-effort 通知，忽略返回错误；没有安装发布器时无副作用，不执行阻塞 Redis 写入。 |

### 升级证据与时间辅助

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `ExhaustionReconnectCandidate::matches_book` <!-- source-fn: matches_book@2074 --> | 2074 | 当前簿 → bool | 先要求 observed-watermark floor 相同，或 verified-root timestamp/hash 一致，再精确比对 Dirty 原因及截止 hash/时间或期望/实际 hash；rollback stall 还检查 floor、水位和 3 轮/15 秒阈值，PersistentRestMismatch 不是本候选路径。 |
| `PendingRequest::eligible_target_refresh` <!-- source-fn: eligible_target_refresh@2136 --> | 2136 | 可选候选、当前 Instant → 可选合格候选 | 无候选/非 rollback 候选清空 stall 历史；同 rollback 候选增加同质轮数，否则重设 first_seen 与计数。须轮数和 elapsed 双达标才填入累计证据并返回，elapsed 毫秒溢出饱和为 u64::MAX。 |
| `exhaustion_retry_delay` <!-- source-fn: exhaustion_retry_delay@2188 --> | 2188 | 耗尽轮数 → Duration | 使用独立于轮内配置的 5 秒起步、5 分钟封顶指数延迟；不因 max_attempts 小而无界紧密轮询。 |
| `capped_exponential_delay` <!-- source-fn: capped_exponential_delay@2196 --> | 2196 | initial、maximum、失败序号 → Duration | 用 saturating_sub 及最多 31 位移计算倍数，乘法溢出回退 maximum，再取 cap；零/一序号都得到初始倍率。 |
| `receive_timestamp_us` <!-- source-fn: receive_timestamp_us@2205 --> | 2205 | 系统时钟 → u64 微秒 | 记录接收墙钟而非交易所快照时间；早于 Unix epoch 回退零，转换溢出饱和 u64::MAX，不参与 Tokio 重试时钟。 |

### 内嵌测试与 helper

这些测试函数均无参数、返回 `()`，以断言失败表示回归；只在 `cfg(test)` 下编译。

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `tests::rollback_pending` <!-- source-fn: rollback_pending@2219 --> | 2219 | 无 → PendingRequest 与候选 | 构造 generation=1、原始 HashMismatch、水位 1023/REST 1022 的 rollback stall 样本，初始一轮、零 elapsed；供时窗与重复请求证据测试，不调用 REST。 |
| `tests::live_authority_replaces_active_trigger_even_when_numeric_token_wraps` <!-- source-fn: live_authority_replaces_active_trigger_even_when_numeric_token_wraps@2256 --> | 2256 | 无 → `()` | active token 为双 u64::MAX，新 live 权威 token 回到默认值仍必须替换旧 trigger；断言 CoalescedNewer、replacement 内容和 watch 已通知，防止跨 incarnation 数值排序。 |
| `tests::live_authority_replaces_retired_market_even_when_token_collides` <!-- source-fn: live_authority_replaces_retired_market_even_when_token_collides@2303 --> | 2303 | 无 → `()` | market 换代但 token 数值碰撞时注入当前权威请求，断言 active replacement 指向 current-market；证明 market 参与版本身份。 |
| `tests::older_same_lineage_request_cannot_replace_newer_tracked_work` <!-- source-fn: older_same_lineage_request_cannot_replace_newer_tracked_work@2352 --> | 2352 | 无 → `()` | 同 market/generation/incarnation 依次用 revision 8 挑战三个位置的 revision 9；queued、active、delayed 均判 Stale，原 trigger 不变且 active 无 replacement。 |
| `tests::exact_duplicate_keeps_delayed_backoff_and_rollback_evidence` <!-- source-fn: exact_duplicate_keeps_delayed_backoff_and_rollback_evidence@2421 --> | 2421 | 无 → `()` | 构造已有 7 个耗尽轮和 3 个同质 stall 轮、300 秒等待的 delayed 项；仅更换 trigger 的同版本请求即使 current_authority=false 仍为 Duplicate，原截止、计数和完整性触发原因均保留。 |
| `tests::exhausted_round_backoff_starts_at_five_seconds_and_caps_at_five_minutes` <!-- source-fn: exhausted_round_backoff_starts_at_five_seconds_and_caps_at_five_minutes@2470 --> | 2470 | 无 → `()` | 检查第 1/2/6/7 轮为 5/10/160/300 秒及 u32::MAX 仍封顶 300；防止跨轮无界指数溢出。 |
| `tests::rollback_stall_requires_round_count_and_elapsed_window_independently` <!-- source-fn: rollback_stall_requires_round_count_and_elapsed_window_independently@2482 --> | 2482 | 无 → 异步 `()` | 暂停 Tokio 时钟，分别证明两轮即使经过 16 秒仍不足，以及三轮但只过 14 秒仍不足；只操作 helper 证据，不触发网络或命令发送。 |

## 阅读与验证提示

- 调用链优先读 `src/main.rs` 的 worker 接线、`src/ws/protocol.rs` 的 `ResyncRequest`/`TargetRefreshRequest` 定义、`src/target_refresh.rs` 的命令再次仲裁，以及 `pm-orderbook` 的 `begin_resync`/`complete_resync`/`mark_dirty`。
- 对照 `tests/resync_worker.rs` 看活跃替换、延迟唤醒、旧 generation、WS 抢先恢复、Pending 交接和录制 reference root；`tests/rest_audit.rs` 展示另一类请求生产者。
- 可本地运行（本文档任务未执行）：`cargo test -p pm-marketdata --test resync_worker`、`cargo test -p pm-marketdata --lib resync::tests`、`git diff --check`。
- 本文件共 56 个具名函数声明，含 trait 声明、Clone/Default 实现及 7 个测试/helper。并发上限限制的是活跃资产轮，不限制无界输入通道的总体积；通道持续开放且 REST 一直不可验证时 `run` 可以一直不返回。
