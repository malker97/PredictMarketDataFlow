# `crates/pm-marketdata/tests/resync_worker.rs`

源码：[resync_worker.rs](../../../../../crates/pm-marketdata/tests/resync_worker.rs)；基线：`c676e9e`。

## 职责与关联

本文件以真实共享订单簿、WS 协议与可控制 REST mock 验证 `src/resync.rs` 的恢复调度和安全边界。测试既检查业务状态和 hash，也检查尝试次数、启动间距、版本合并/旧轮退出、目标刷新通道、指标、原始录制及 reference journal。

这里的 REST 调用都由 `MockRestClient` 返回，不访问真实服务；`MarketWsProtocol` 只在内存处理构造的事件。两个录制相关场景会在临时目录写 JSONL、旁路 index/causal journal 并显式清理，不改仓库 fixture。目标 fresh snapshot 测试主要断言向协调器成功/失败投递，未在这里实际执行隔离 WS 目标快照下载。

## 主要类型与约束

- `MockResponse` 是 `Result<RestBookPayload, RestClientError>`。`MockRestClient` 按资产存响应 FIFO，记录 `(asset, Tokio Instant)`、当前活跃数与历史最大活跃数；可选 Semaphore 令每次返回需消耗许可。clone 共享全部观测数据。
- `MemoryRecorder` 用 Arc/Mutex 保存完整 RecordingLine，try_record 总成功；用于检验 REST 原始录制，不模拟生产 receipt/落盘保证。
- `shared_books` 每市场创建 yes/no 两个资产并全部标 Dirty；`signed_snapshot` 的“签名”是本地重算 summary hash，不是密码学来源签名。
- 常规 worker 测试配置：10ms 起步、80ms 封顶的轮内退避，rollback 类至少 500ms，1000/s 节拍；生产默认不同，不应把测试参数当配置说明。
- 版本身份是 market + connection generation + RecoveryToken；trigger 不是去重键。同 incarnation 缓存变动可推进 revision，不能简单把旧生产者请求丢弃；响应安装仍需完整起始 token CAS，必要时重开内部轮。
- 目标升级需整个 bounded round 同质；模糊截止点、已验快照后回放 hash 失败、同代 live 完整性触发的 rollback stall 分开计数。rollback stall 同候选至少 3 轮且至少 15 秒；target 成功投递的同资产同代冷却 60 秒，不是永久 latch，不共享给其他资产。
- 已健康 WS 状态、未齐 `Pending` 批次、跨会话响应、重建资产 incarnation 均不可被迟到 REST 覆盖；恢复请求/刷新通道失败保持 fail-closed。Exhausted 是一轮结束，不代表开放输入通道下 worker 永远停止。
- 异步回归普遍以 `yield_now` 等待指标/门控条件，标注 `start_paused` 的场景用 Tokio 虚拟时间推进；部分测试没有外围 timeout，若被测逻辑失去进展可能挂起，不能把循环当生产调度代码。

## 函数逐项说明

### 精确输入与请求构造

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `price` <!-- source-fn: price@29 --> | 29 | 字符串 → Price | 解析精确测试价格；非法值 expect panic，避免用浮点构造影响 summary hash。 |
| `size` <!-- source-fn: size@33 --> | 33 | 字符串 → Size | 解析精确测试数量；非法字面量立即失败，不访问共享状态。 |
| `level` <!-- source-fn: level@37 --> | 37 | 价格、数量文本 → BookLevel | 组合 price/size helper 形成一档，解析失败传播为测试 panic；没有排序或去重副作用。 |
| `market` <!-- source-fn: market@44 --> | 44 | 市场序号 → DiscoveredMarket | 生成 market-index、yes/no 资产及固定小时市场元数据；确保多个测试资产可以独立映射，不做外部发现。 |
| `shared_books` <!-- source-fn: shared_books@63 --> | 63 | 市场数量 → SharedBookSet、资产/market 映射表 | 按序号建目录，提取每市场两资产映射，包装共享簿并 mark_all_dirty(ExternalMark)；建目录失败 panic，所有恢复场景从显式非健康状态开始。 |
| `signed_snapshot` <!-- source-fn: signed_snapshot@80 --> | 80 | market、asset、timestamp、买价 → OrderBookResponse | 构建数量均 100、卖价 0.7、tick 0.01 的完整快照并重算 hash；计算失败 panic，可修改字段而保留旧 hash 来注入坏参考。 |
| `websocket_snapshot` <!-- source-fn: websocket_snapshot@97 --> | 97 | REST 快照引用 → MarketEvent::Book | 拷贝映射、双边档位、timestamp/hash 与元数据为 WS book 事件，便于让 WS 路径抢先恢复；不自行应用事件。 |
| `request` <!-- source-fn: request@112 --> | 112 | books、asset、market → ResyncRequest | 委托 request_for_generation 使用测试默认 generation 1，token 从 live book 获取；不生成固定旧 token。 |
| `request_for_generation` <!-- source-fn: request_for_generation@116 --> | 116 | 共享簿、映射、generation → ResyncRequest | 读目标 RecoveryToken，创建 ExternalMark 完整性触发请求并使用显式连接代；资产不在目录则 panic，供旧/新代竞争测试。 |
| `placeholder_target_request` <!-- source-fn: placeholder_target_request@136 --> | 136 | asset、market → TargetRefreshRequest | 构造 generation 1、零水位、默认 token 的模糊截止点占位命令；只用来填满 bounded channel，不声称它是可安装的真实刷新请求。 |
| `worker_config` <!-- source-fn: worker_config@152 --> | 152 | max_concurrency、max_attempts → ResyncWorkerConfig | 提供 10ms/80ms 轮内退避、500ms rollback floor、1000/s 节拍的加速配置；次数与并发由各场景指定，构造时仍交生产校验。 |

### Mock、录制器与故障预置

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `MockRestClient::new` <!-- source-fn: new@178 --> | 178 | 资产到响应队列的 map → mock | 把响应、调用日志和活跃计数都放进 Arc 共享容器，max_active 初始零且无 gate；此时不消费响应。 |
| `MockRestClient::with_gate` <!-- source-fn: with_gate@188 --> | 188 | self、Semaphore → self | 安装返回前门控；后续一次请求只获得一个许可且 forget 消耗，用于精准制造在途 REST 窗口。 |
| `MockRestClient::call_times` <!-- source-fn: call_times@193 --> | 193 | self → Instant 列表 | 锁内复制所有已启动调用的时间，忽略资产标识，供全局 pacing/退避断言；锁中毒 panic。 |
| `MockRestClient::call_count` <!-- source-fn: call_count@202 --> | 202 | self → usize | 读取调用日志长度，统计含被 gate 阻塞的已启动请求；锁失败 panic。 |
| `MockRestClient::push_response` <!-- source-fn: push_response@209 --> | 209 | asset、响应 → `()` | 锁内给对应资产 FIFO 追加响应，不存在则创建队列；让耗尽后重排场景模拟 REST 终于追上水位。 |
| `MockRestClient as RestBookClient::get_book` <!-- source-fn: get_book@220 --> | 220 | asset ID → boxed future<MockResponse> | 记录启动时刻并增加 active/max_active，等待可选 gate 后弹出该资产响应；缺响应返回 Transport 而非 panic，正常返回前 active 减一。日志/队列锁中毒、gate 被关闭会 panic；没有真实 HTTP。 |
| `MemoryRecorder::lines` <!-- source-fn: lines@266 --> | 266 | self → RecordingLine 副本列表 | 返回共享录制行的克隆快照用于断言 kind/payload；锁中毒 panic，不清空记录。 |
| `MemoryRecorder as RecordingHook::try_record` <!-- source-fn: try_record@275 --> | 275 | 可变 self、录制行 → `Result<(), RecordingHookError>` | 将行压入内存列表并总返回 Ok；共享 clone 的 WS/REST 可见同一个列表，本实现不提供失败注入。 |
| `connected_session` <!-- source-fn: connected_session@284 --> | 284 | 无 → SharedConnectionState | 构造后顺序标 connected/subscribed，生成有效 generation；只模拟 gate，不连接网络。 |
| `response_queue` <!-- source-fn: response_queue@291 --> | 291 | MockResponse 迭代器 → VecDeque | 原顺序收集响应，供每次尝试 FIFO 消费；不做重试或类型转换。 |
| `buffer_recovery_revision` <!-- source-fn: buffer_recovery_revision@295 --> | 295 | books、映射、timestamp → RecoveryToken | 写锁下给非健康簿输入无广告 hash 的价格更新，借恢复缓冲推进 evidence revision 后返回 live token；不要求更新成为可交易视图。 |
| `prepare_stale_advertised_equal_cutoff` <!-- source-fn: prepare_stale_advertised_equal_cutoff@319 --> | 319 | books、映射 → 自洽权威快照 | 先恢复 timestamp 100，再输入两条带相同陈旧广告 hash 的 110/111 更新，使簿从 Pending 失败转 Dirty 且保留一条恢复缓存；返回重新计算 hash 的 111 快照，供 equal-cutoff 模糊证明反复失败，预置过程逐步断言状态。 |
| `prepare_verified_replay_hash_mismatch` <!-- source-fn: prepare_verified_replay_hash_mismatch@388 --> | 388 | books、映射 → cutoff 快照 | 生成已验证 110 根、携带陈旧广告 hash 的 111 tail 及 112 boundary，在 Resyncing 缓存三条后 complete_resync；断言根验证成功计数 +1、回放失败 +1、Dirty::HashMismatch 且缓存保留 3，再返回该合法 cutoff 供同质失败轮使用。 |

### 基础恢复、证明与退避回归

以下回归函数均无参数，返回异步 `()`；expect/断言失败表示回归，除录制场景外只操作内存状态。

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `successful_resync_uses_t13_hash_path_and_records_rest_book` <!-- source-fn: successful_resync_uses_t13_hash_path_and_records_rest_book@497 --> | 497 | 无 → `()` | 单个自洽 REST 响应恢复 Dirty 簿，关闭请求通道后排空；断言一次尝试 Synced、T1.3 成功 hash 计数为 1，且唯一内存记录为 RestBook、payload asset 正确，不能绕过验证路径。 |
| `self_contained_recorded_rest_resync_establishes_reference_root` <!-- source-fn: self_contained_recorded_rest_resync_establishes_reference_root@542 --> | 542 | 无 → `()` | 在临时文件建真实旋转录制器与 causal journal 并装入 books，完成一份自包含 REST 恢复；断言 lineage Complete、generation=1、root raw ID=1，以及 journal 中 rest_resync/verified_root/rest context，关闭 writer 后清理 raw、index、journal 三文件。 |
| `rest_status_and_decode_failures_retry_then_stop_dirty_at_the_bound` <!-- source-fn: rest_status_and_decode_failures_retry_then_stop_dirty_at_the_bound@624 --> | 624 | 无 → `()` | 按 503、Decode、429 三次失败，输入关闭后只执行本轮三次；验证 rest_attempts/rest_failures 均 3、Exhausted attempts=3，簿保持 Dirty，不因网络可达或次数耗尽假恢复。 |
| `hash_failure_retries_and_never_fakes_a_clean_transition` <!-- source-fn: hash_failure_retries_and_never_fakes_a_clean_transition@670 --> | 670 | 无 → `()` | 两次 REST JSON/类型均成功但广告 hash 错，断言 verification_failures=2 和两次耗尽，最终 Dirty::HashMismatch；区分语义验证失败与客户端解码错误。 |
| `new_asset_deltas_before_rest_recover_from_proof_carrying_buffer` <!-- source-fn: new_asset_deltas_before_rest_recover_from_proof_carrying_buffer@716 --> | 716 | 无 → `()` | Dirty 新资产先缓存 timestamp 1000/1001 且各带正确 hash 的增量，观察水位升至 1001；虽然唯一 REST 基线仅 1000，证明携带的同/后时间戳回放仍一次恢复至最新 hash，零验证失败。 |
| `disconnect_invalidates_buffered_proof_before_rest_worker_recovery` <!-- source-fn: disconnect_invalidates_buffered_proof_before_rest_worker_recovery@806 --> | 806 | 无 → `()` | 先缓存可证明的 1001 更新，再经协议 on_disconnected 生成恢复请求，REST 只给 1000；断言该旧代缓冲已丢弃但水位 1001 保留，旧基线无法恢复、一次验证失败 Exhausted，不能跨运输断线复用旧证明。 |
| `failed_higher_snapshot_raises_the_retry_floor` <!-- source-fn: failed_higher_snapshot_raises_the_retry_floor@886 --> | 886 | 无 → `()` | 初始健康时间 100 后标脏，响应依次为坏 hash 的 200、合法但低于已见水位的 150、合法 200；前两次都失败，第三次 Synced 且 timestamp/best bid/hash 正确，证明失败高快照仍提高时间水位而非仅指重试睡眠。 |
| `equal_timestamp_old_snapshot_retries_until_hash_matches` <!-- source-fn: equal_timestamp_old_snapshot_retries_until_hash_matches@941 --> | 941 | 无 → `()` | 断线后缓存带目标 hash 的 110 更新，REST 连续两次给同 timestamp 的旧内容、第三次才匹配；断言两次验证失败、三次恢复，调用间隔均至少 500ms，不能把同时间戳直接当新鲜证明。 |
| `persistent_stale_snapshot_requeues_then_recovers_when_rest_catches_up` <!-- source-fn: persistent_stale_snapshot_requeues_then_recovers_when_rest_catches_up@1024 --> | 1024 | 无 → `()` | 保持请求通道开放，三次 timestamp 99 低于本地 100 引发 rollback 并以 500ms 间隔耗尽；检查 worker 未退出、另一资产仍健康及 dirty 健康计时，再追加 101 响应、推进 5 秒跨轮等待，得到 Exhausted 后 Synced 两条 outcome 和一致指标。 |
| `rejected_fresh_session_request_recovers_through_current_generation_rest` <!-- source-fn: rejected_fresh_session_request_recovers_through_current_generation_rest@1148 --> | 1148 | 无 → `()` | WS 双资产恢复后断线重订阅，目标新会话收到旧 99 快照被拒、兄弟 100 被接受；协议只重发目标 Disconnected 请求且 generation 为当前，真实 gate 的 REST 101 一次修复目标，兄弟保持健康，无 stale 计数。 |
| `snapshot_rollback_stall_requires_three_rounds_and_fifteen_seconds` <!-- source-fn: snapshot_rollback_stall_requires_three_rounds_and_fifteen_seconds@1248 --> | 1248 | 无 → `()` | 原始 HashMismatch 后水位 1023、REST 持续合法 1022，每轮一次；在 5 秒的第二轮不能刷新，累计 15 秒第三轮才发唯一命令，断言 cause 原始故障、水位/REST 时间、3 轮及 elapsed≥15000，session 未变且仍 Dirty。 |
| `live_noop_hash_mismatch_to_rollback_stall_keeps_siblings_and_session_unchanged` <!-- source-fn: live_noop_hash_mismatch_to_rollback_stall_keeps_siblings_and_session_unchanged@1376 --> | 1376 | 无 → `()` | 四资产 WS 初始化后，目标同价同量 noop 却广告坏 hash，经 quiet finalize 形成真实 IntegrityFault 与水位 1023；REST rollback 三轮/15 秒触发目标刷新，但协议 session、协议 counters 与三个兄弟的 Synced 都不受影响。 |

### 模糊截止点目标刷新回归（t23d）

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `t23d_eligible_ambiguous_rounds_request_each_target_and_keep_requeue` <!-- source-fn: t23d_eligible_ambiguous_rounds_request_each_target_and_keep_requeue@1528 --> | 1528 | 无 → 异步 `()` | 为同市场两个资产预置模糊 equal-cutoff，各跑同质三次失败；断言两条不同 asset 的 AmbiguousResyncCutoff 命令、请求指标=2、delivery_failed=0、两簿仍 Dirty 且 worker 继续等待跨轮，关闭输入后才排空。 |
| `t23d_full_command_channel_does_not_latch_and_next_round_retries` <!-- source-fn: t23d_full_command_channel_does_not_latch_and_next_round_retries@1629 --> | 1629 | 无 → 异步 `()` | 先用占位命令填满容量 1 的刷新队列，首轮投递失败；消费占位后推进 5 秒，下一轮应成功发送，最终失败/成功各 1、跨轮重排 2，证明发送失败不会误记成功冷却。 |
| `closed_target_refresh_channel_stays_fail_closed_and_keeps_requeueing` <!-- source-fn: closed_target_refresh_channel_stays_fail_closed_and_keeps_requeueing@1716 --> | 1716 | 无 → 异步 `()` | 直接 drop target receiver，模糊失败首轮及 5 秒后下一轮均投递失败；断言 requested=0、delivery_failed=2、重排=2 且书仍 Dirty，关闭输入后报告保留失败数，不能因控制通道断开放行健康视图。 |
| `t23d_new_connection_generation_reenables_target_refresh` <!-- source-fn: t23d_new_connection_generation_reenables_target_refresh@1796 --> | 1796 | 无 → 异步 `()` | 第一轮成功刷新，同代下一轮因冷却不再发；模拟断线/连接/订阅并发送新 generation 请求，新版本应立即重新获得刷新资格，最终两次 requested，冷却不能跨 generation 永久锁死。 |
| `t23d_same_generation_target_refresh_retries_after_cooldown` <!-- source-fn: t23d_same_generation_target_refresh_retries_after_cooldown@1897 --> | 1897 | 无 → 异步 `()` | 同代初次成功后按 5/10/20 秒跨轮推进仍只有一条命令，再推进 40 秒累计超出 60 秒冷却后允许第二次；验证是可到期资产冷却而不是一次性 latch。 |
| `t23d_transport_hash_and_rollback_rounds_do_not_target_refresh` <!-- source-fn: t23d_transport_hash_and_rollback_rounds_do_not_target_refresh@1969 --> | 1969 | 无 → 异步 `()` | 并发注入运输失败、坏 REST hash、ExternalMark 触发的普通旧快照三种单轮耗尽；三者都继续重排但 target 队列空，模糊/回放 hash requested 与 delivery_failed 均零，普通 rollback 不能冒充合格 live stall。 |
| `t23d_round_crossing_connection_generations_is_not_eligible` <!-- source-fn: t23d_round_crossing_connection_generations_is_not_eligible@2074 --> | 2074 | 无 → 异步 `()` | 模糊轮第一次验证失败后改变连接 generation 并关闭输入，再推进 rollback 等待；只允许最初一次 REST、无目标命令/请求计数，旧轮不能跨代凑出升级资格。 |

### 已验证根之后回放 hash 失败回归（t23f）

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `t23f_verified_replay_hash_round_targets_once_and_executes_delayed_requeue` <!-- source-fn: t23f_verified_replay_hash_round_targets_once_and_executes_delayed_requeue@2139 --> | 2139 | 无 → 异步 `()` | 合法 cutoff 连续三次根验证成功而 tail 回放失败，断言各成功/失败 hash 计数为 3、仅一条 replay-hash target 命令、旧 reconnect 指标保持零，Dirty 缓存三条未丢；追加 113 REST 并等跨轮 5 秒后恢复，报告为 Exhausted+Synced。 |
| `t23f_bad_rest_hash_mixed_into_round_prevents_target_refresh` <!-- source-fn: t23f_bad_rest_hash_mixed_into_round_prevents_target_refresh@2258 --> | 2258 | 无 → 异步 `()` | 三次响应中间修改 cutoff 数量却不更新 hash，使两次“根成功后回放失败”混入一次坏根；断言验证失败 3、成功根计数仅 2、无 target 命令和升级计数，避免以部分样本推断整个轮同质。 |
| `t23f_mixed_ambiguous_and_replay_hash_attempts_prevent_target_refresh` <!-- source-fn: t23f_mixed_ambiguous_and_replay_hash_attempts_prevent_target_refresh@2322 --> | 2322 | 无 → 异步 `()` | 一个轮依次收到自洽但模糊 112 快照与合法 cutoff 后回放失败，两者升级原因不同；最终虽两次验证失败且 Dirty::HashMismatch，模糊/回放两类 requested 都零、队列空，不能只依据最后原因升级。 |
| `t23f_full_command_channel_does_not_latch_replay_hash_target_refresh` <!-- source-fn: t23f_full_command_channel_does_not_latch_replay_hash_target_refresh@2392 --> | 2392 | 无 → 异步 `()` | 首轮 replay-hash 候选遇已满容量 1 的目标队列失败，取走占位再推进 5 秒；第二轮成功，delivery_failed/requested 各 1、跨轮重排=2，验证这一路也只在成功投递后冷却。 |
| `t23f_different_assets_do_not_share_one_generation_latch` <!-- source-fn: t23f_different_assets_do_not_share_one_generation_latch@2479 --> | 2479 | 无 → 异步 `()` | 同代分别让一个资产模糊、另一个回放 hash 失败，顺序执行后必须收到两个不同 asset 命令；两类 requested 各 1，即使共享 generation/worker 也不共享一个全局升级锁。 |
| `t23f_replay_hash_round_crossing_generations_is_not_eligible` <!-- source-fn: t23f_replay_hash_round_crossing_generations_is_not_eligible@2554 --> | 2554 | 无 → 异步 `()` | 第一次 replay-hash 验证失败后换代，关闭输入并推进等待；旧代只能产生一次 REST，后续不再调用或投递目标，报告 replay_hash_target_refresh_requested=0。 |

### 版本化合并、活跃替换和全局预算

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `queued_and_inflight_assets_are_deduplicated_under_the_concurrency_cap` <!-- source-fn: queued_and_inflight_assets_are_deduplicated_under_the_concurrency_cap@2610 --> | 2610 | 无 → 异步 `()` | 四资产各发两份相同请求，以 gate 等待两请求活跃再全部放行；断言每资产只 REST 一次、重复数等于资产数、最大活跃恰 2、每结果 Synced，覆盖 queued/inflight 两位置去重及并发上限。 |
| `active_newer_version_stops_old_round_before_retry_and_uses_current_request` <!-- source-fn: active_newer_version_stops_old_round_before_retry_and_uses_current_request@2662 --> | 2662 | 无 → 异步 `()` | 卡住旧 100 REST，缓存 timestamp 250 推进 revision 并发送带新 trigger 的 live 请求，再放行旧/新 300 响应；只发生两次 REST、coalesced_newer=1、rounds_superseded=1，最终只有新轮一次尝试的 Synced outcome，旧轮不再耗自身重试。 |
| `transport_failure_adopts_buffered_same_incarnation_revision_before_retry` <!-- source-fn: transport_failure_adopts_buffered_same_incarnation_revision_before_retry@2712 --> | 2712 | 无 → 异步 `()` | 首次在途请求将返回 Transport，期间无新外部请求但缓冲推进同 incarnation revision；放行后必须安全采纳新 token 并第二次 300 恢复，Synced attempts=2，不能因旧 revision 将整段恢复丢掉。 |
| `queued_request_survives_same_incarnation_buffer_revision` <!-- source-fn: queued_request_survives_same_incarnation_buffer_revision@2754 --> | 2754 | 无 → 异步 `()` | 先捕获请求再缓存 250，直到 worker 启动才送旧 revision；应非 stale、实际尝试前刷新 revision，一次 REST 300 恢复，验证通道排队延迟不等于恢复权威丢失。 |
| `newer_version_wakes_delayed_five_ten_and_three_hundred_seconds_then_drains_on_close` <!-- source-fn: newer_version_wakes_delayed_five_ten_and_three_hundred_seconds_then_drains_on_close@2791 --> | 2791 | 无 → 异步 `()` | 分别构造耗尽 1/2/7 轮进入 5/10/300 秒等待，推进缓冲 revision 后发新请求再发旧请求并关闭输入；新版本必须不足 1 秒唤醒成功、旧版本计 stale，实际 calls=耗尽轮数+1，coalesced_newer/stale 各 1，不能继续睡旧长退避。 |
| `exact_duplicate_preserves_five_then_ten_second_exhaustion_cadence` <!-- source-fn: exact_duplicate_preserves_five_then_ten_second_exhaustion_cadence@2865 --> | 2865 | 无 → 异步 `()` | 首轮运输失败后发仅 trigger 改变的同 token 请求，4.999 秒不得再请求、满 5 秒第二轮，随后 9.999 秒仍不得请求、满 10 秒恢复；断言 duplicate=1、coalesced_newer=0 和实际调用间隔，重复不重置退避。 |
| `retired_and_readded_asset_rejects_old_high_token_before_current_request` <!-- source-fn: retired_and_readded_asset_rejects_old_high_token_before_current_request@2922 --> | 2922 | 无 → 异步 `()` | 捕获旧请求后按 subscription diff 移除再加回同市场，确认 incarnation/token 不同；旧请求先到也必须 stale，当前请求只需一次 REST 成功，不按旧 token 数值或 asset 同名错误继承权威。 |
| `global_rate_limiter_evenly_paces_request_starts` <!-- source-fn: global_rate_limiter_evenly_paces_request_starts@2975 --> | 2975 | 无 → 异步 `()` | 四资产并发、速率配置 100ms 内 2 次，关闭输入后排空；排序全部调用开始时间，任意相邻至少 50ms，证明限制全 worker 启动而非仅每资产独立退避。 |

### WS 与在途 REST 的仲裁、Pending 交接

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `ws_increment_during_inflight_resync_is_buffered_and_replayed` <!-- source-fn: ws_increment_during_inflight_resync_is_buffered_and_replayed@3021 --> | 3021 | 无 → 异步 `()` | Dirty→Resyncing 后卡住 200 REST，WS 输入 250 更新应返回 NotSynced 但缓存一条并推进证据；释放两份 REST 后旧轮内部 superseded=1、实际两次请求而最终新轮 Synced attempts=1，hash/最佳买价为回放后的 250，缓存清空。 |
| `ws_snapshot_and_verified_delta_supersede_inflight_rest_response` <!-- source-fn: ws_snapshot_and_verified_delta_supersede_inflight_rest_response@3145 --> | 3145 | 无 → 异步 `()` | 在途 REST 150 前，WS 完整快照 200 和已验证增量 250 抢先恢复；迟到响应只能返回 AlreadySynced、零 verification_failures，最后 timestamp、best bid、计算 hash 和 last_verified_hash 都保持 WS 最新值。 |
| `ws_recovery_makes_inflight_rest_error_obsolete_without_exhaustion` <!-- source-fn: ws_recovery_makes_inflight_rest_error_obsolete_without_exhaustion@3255 --> | 3255 | 无 → 异步 `()` | 将首个 REST 503 卡住，期间 WS 200 恢复健康再释放错误；rest_failures 仍记 1 反映真实成本，但 outcome 必须 AlreadySynced、无验证失败/耗尽重排，不因旧网络错误再次标脏健康簿。 |
| `pending_ws_batch_supersedes_inflight_rest_without_being_dirtied` <!-- source-fn: pending_ws_batch_supersedes_inflight_rest_without_being_dirtied@3334 --> | 3334 | 无 → 异步 `()` | WS 200 根加 250 批次第一片使本地 Pending，再释放旧 REST 150；应 PendingHandoff attempts=1、不增加 hash failure，保留第一档和未齐状态，随后补第二片并 quiet finalize 才 Synced，REST 不得破坏 WS 未完批。 |
| `pending_ws_batch_makes_inflight_mapping_failure_obsolete` <!-- source-fn: pending_ws_batch_makes_inflight_mapping_failure_obsolete@3434 --> | 3434 | 无 → 异步 `()` | 在途 REST 返回 wrong asset/market，但期间 WS 已恢复到未齐 Pending；映射失败计 rest_failures=1，却必须交接 Pending、无验证失败/重排，后续第二片完成并校验最终 hash，不能因迟到错映射抹掉活批。 |
| `disconnected_connection_gate_never_starts_rest_or_restores_synced` <!-- source-fn: disconnected_connection_gate_never_starts_rest_or_restores_synced@3537 --> | 3537 | 无 → 异步 `()` | 为 Dirty 资产提供合法响应但 gate 从未连接；请求在接收权威检查阶段 stale、mock calls=0、outcomes 空，簿不能变 Synced，证明非运行轮结果与输入丢弃计数的区别。 |
| `stale_generation_request_is_terminal_and_worker_drains_without_spinning` <!-- source-fn: stale_generation_request_is_terminal_and_worker_drains_without_spinning@3573 --> | 3573 | 无 → 异步 `()` | 先捕获 generation 请求再断线重连，用新 gate 启动 worker 处理旧请求；一秒 timeout 内必须排空，无 REST/重排/outcome，仅 requests_stale=1，避免陈旧请求进入无限回圈。 |
| `rest_response_from_an_old_connection_generation_is_never_installed` <!-- source-fn: rest_response_from_an_old_connection_generation_is_never_installed@3615 --> | 3615 | 无 → 异步 `()` | REST 开始后 gate 换代，未发送新请求便释放旧响应；断言只有一次调用、StaleRequest outcome、零耗尽重排、簿非 Synced，迟到有效 hash 也不能越过 session fence。 |
| `recovery_retries_on_the_new_generation_after_rejecting_old_response` <!-- source-fn: recovery_retries_on_the_new_generation_after_rejecting_old_response@3664 --> | 3664 | 无 → 异步 `()` | 旧 REST 在途时换代并投递新 generation 请求，释放两次 gate；断言两次 REST、coalesced_newer=1、superseded=1，只有新轮一次 Synced，最终 hash 正确，既拒旧响应又允许新代恢复。 |
| `new_fault_supersedes_inflight_rest_and_retries_from_current_fence` <!-- source-fn: new_fault_supersedes_inflight_rest_and_retries_from_current_fence@3728 --> | 3728 | 无 → 异步 `()` | REST 150 在途期间再次 mark Disconnected 并缓存带 hash 的 250，释放旧响应后原 Dirty 原因/水位/缓存均不被覆盖；等至少 500ms 再放行新 250，最终 Synced attempts=2、零 verification_failures 且缓存清空，证据过期不是 hash 失败。 |
| `incomplete_replay_batch_hands_off_pending_without_false_mismatch` <!-- source-fn: incomplete_replay_batch_hands_off_pending_without_false_mismatch@3840 --> | 3840 | 无 → 异步 `()` | REST 200 在途时只缓存 250 批次第一片，token 改变导致旧轮内部 superseded 后再取同根，回放未齐应 PendingHandoff 而非 Exhausted；断言无重排/假 hash 失败，补第二片并 quiet finalize 得最终 Synced hash。 |

### 录制克隆与旋转回归

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `cloned_recorder_unifies_ws_and_rest_lines_and_rotates_whole_records` <!-- source-fn: cloned_recorder_unifies_ws_and_rest_lines_and_rotates_whole_records@3946 --> | 3946 | 无 → 异步 `()` | 在临时路径以极小轮转阈值创建 AsyncJsonlRecorder，两 clone 分别写 WS 与 REST，等待 flush 后用新 run ID 重新打开再写一条 WS；读取 base/旋转段和三条 index，校验整行 kind、物理行定位、raw_sha1、旧 run 连续 raw ID 与新 run 从 1 开始，最后删除三段及 index。 |

## 阅读与验证提示

- 建议先读基础成功与坏 hash，再读 `active_newer_version…`、`queued_request_survives…`、`ws_increment_during…`，分别理解外部 replacement、同谱系排队 revision 与内部 continuation；对应生产 `coalesce_request`、`refresh_same_episode_revision`、`complete_attempt`。
- 三类 target cause 对照 `src/resync.rs` 的同质轮判定、`PendingRequest::eligible_target_refresh` 的双阈值、`try_escalate_exhaustion` 的成功冷却；目标响应的后续验证需另看 `src/target_refresh.rs`，这些测试不证明真实服务一定给出 fresh snapshot。
- 可运行（文档任务未执行）：`cargo test -p pm-marketdata --test resync_worker`；单测筛选可用 `cargo test -p pm-marketdata --test resync_worker snapshot_rollback_stall_requires_three_rounds_and_fifteen_seconds`。
- 本文件共 69 个具名函数：24 个构造/helper/mock/trait 方法与 45 个独立回归。局部闭包 `frame`、iterator/map 和 async 块没有 Rust 具名 fn 声明，已在所属场景说明其组片/调度用途，不额外伪造 source-fn 标记。
