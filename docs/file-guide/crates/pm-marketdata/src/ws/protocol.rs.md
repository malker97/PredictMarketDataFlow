# `crates/pm-marketdata/src/ws/protocol.rs`

源码：[protocol.rs](../../../../../../crates/pm-marketdata/src/ws/protocol.rs)，基线 `c676e9e`。

## 职责与关联

市场频道的内存协议状态机：构造订阅、维护连接 generation/backoff、将 JSON 逐事件映射到 book、标脏及导出带版本 resync 请求、记录 reference transitions、合并 Redis publication intent。`io.rs` 负责真实网络和存活 timer；本文件不执行 socket/REST/Redis await，journal 与 publisher 接口均为非阻塞意图。

WS 与 REST 共用 `SharedBookSet`；每次变更在 book 写锁内捕获 before/after、recovery token 与 journal transition，释放锁后再排 resync/发布意图。`SharedConnectionState` 是单独的代数门，REST 提交必须与其协调，避免旧会话恢复覆盖新流。读写 guard 为同步锁，调用方不应持锁等待外部 I/O。

## 主要类型与约束

- `SubscriptionOptions` 默认 initial_dump=true、level=2、custom_feature_enabled=true；只允许 level 1–3。初订阅含 type=market，动态 unsubscribe 仅 operation/assets_ids，不携带订阅选项。
- `ConnectionSession` 的 generation 在 connect/disconnect 都饱和递增，只有 connected 且初订阅成功才 permits_recovery。`SharedConnectionState` 用 Arc/RwLock 原子读取，锁中毒恢复内部值。
- `ConnectionBackoff` 保存连接/订阅起点、失败次数和最后 delay。连接成功或重新发送订阅成功不会重置失败；只有订阅持续达到 stable_period 的观察才重置。`ConnectionHealth` 不等于 book hash 健康。
- `fresh_session_snapshot_assets` 是每资产一次成功恢复权限：新代 connect 初始化，新增订阅也加入；无效 first dump 不消耗，只有已验证 apply 才移除。首个有效 dump 可仲裁断代的同时间戳冲突；同代普通 snapshot 不能无限重获该权力。
- `ResyncRequest` 带 asset/market/trigger/generation/recovery_token，队内按资产去重，但版本比较必须包括 market，防 token 巧合相同的目录替换。trigger 覆盖断连、完整性、未知/损坏、结算和持久 REST audit 分歧。
- `TargetRefreshRequest` 是隔离 one-shot fresh dump 的授权数据，不是主 WS 控制命令；floor 精确指向 verified root 的 timestamp/hash 或 observed watermark。cause 有 ambiguous cutoff、verified replay hash mismatch、persistent REST mismatch、rollback stall；后者常量门槛 3 轮且 15000ms。
- `EventDisposition` 对每个业务/控制分支显式报告：Book、PriceChange、TickSize、LastTrade、已知忽略、结算、映射缺失/不符、解析失败、Unknown、Control、状态转换失败。`FrameReport` 保留 wire 顺序及 intent enqueue 耗时。
- `ProtocolCounters` 使用饱和计数；`last_trade_price_ignored` 是兼容旧指标字段，当前实际会暂存成交候选，不应据字段名判断事件被丢弃。
- `ActiveReferenceFrame` 绑定 raw receipt、generation、frame/event ordinal；每事件多资产再分 asset ordinal。没有 raw context 仍可能更新 live book，但不能冒充独立 verified reference root。
- `pending_frame_publications` 在整帧处理完成后每资产只发一个最终 change，避免 publisher 看到数组中间态。quiet-finalize 是同代确定性转换，可无新增 raw receipt 延伸已完整 lineage。

## 函数逐项说明

### 订阅与连接状态

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `Default for SubscriptionOptions::default` <!-- source-fn: default@36 --> | 36 | 无 → options | 返回完整 initial dump、level 2 与自定义通知开启的设置，不发送订阅。 |
| `normalized_assets` <!-- source-fn: normalized_assets@90 --> | 90 | id 迭代器 → Result Vec | 转 String、过滤 trim 后为空的值，再用 BTreeSet 去重排序；非空 id 本身不 trim。全部为空返回 EmptyAssets。 |
| `validate_subscription_options` <!-- source-fn: validate_subscription_options@109 --> | 109 | options → Result () | 仅验证 level 1–3，非法返回 InvalidLevel；布尔字段无限制。 |
| `initial_subscription_message` <!-- source-fn: initial_subscription_message@120 --> | 120 | ids/options → Result JSON String | 校验 level 和非空资产，序列化 type=market 与全部初始选项；编码错误透传 Encode。 |
| `subscription_update_message` <!-- source-fn: subscription_update_message@140 --> | 140 | operation/ids/options → Result String | 同样验证及排序；subscribe 带三个选项，unsubscribe 通过 None 跳过这些字段；即使 unsubscribe 仍验证 level。 |
| `ConnectionSession::permits_recovery` <!-- source-fn: permits_recovery@190 --> | 190 | session → bool | 必须 connected && subscribed；generation 数值本身不授权恢复。 |
| `SharedConnectionState::new` <!-- source-fn: new@204 --> | 204 | 无 → Self | 默认断开且 generation=0 的共享门。 |
| `SharedConnectionState::snapshot` <!-- source-fn: snapshot@210 --> | 210 | self → session 副本 | 持一次 read guard 拷贝一致的三个字段，不分散读取。 |
| `SharedConnectionState::read` <!-- source-fn: read@215 --> | 215 | self → read guard | 保持 session 稳定供原子恢复提交；中毒仍取得内部 guard，guard drop 后生命周期可继续推进。 |
| `SharedConnectionState::on_connected` <!-- source-fn: on_connected@222 --> | 222 | self →新 session | 写锁内 generation+1，connected=true、subscribed=false，先取消旧会话权限再等发送成功。 |
| `SharedConnectionState::on_subscribe_success` <!-- source-fn: on_subscribe_success@234 --> | 234 | self → session | 仅 connected 时把 subscribed=true，不递增 generation；断开时调用不会授权。 |
| `SharedConnectionState::on_disconnected` <!-- source-fn: on_disconnected@246 --> | 246 | self →新 session | generation+1 并清 connected/subscribed，撤销在途恢复权，即使当前已断开也推进代数。 |
| `ConnectionBackoff::new` <!-- source-fn: new@274 --> | 274 | policy/stable_period → Self | 保存策略并将时间/失败状态初始化为空零；本构造不验证 stable_period。 |
| `ConnectionBackoff::on_connected` <!-- source-fn: on_connected@288 --> | 288 | now → () | 记录建连时刻并清订阅/stable 标志，不清失败数与旧 delay。 |
| `ConnectionBackoff::on_subscribe_success` <!-- source-fn: on_subscribe_success@299 --> | 299 | now → () | 已连接才记录 subscribed_since 与 subscribed；不重置累计失败，阻止重连风暴回到最短退避。 |
| `ConnectionBackoff::observe_alive` <!-- source-fn: observe_alive@309 --> | 309 | now → bool | 未订阅/已 stable/时长不足返回 false，逆向时间按零处理；达到 stable_period 时清失败与 delay、置 stable，单连接只返回一次 true。 |
| `ConnectionBackoff::on_failure` <!-- source-fn: on_failure@328 --> | 328 | now → delay | 先尝试观察稳定，再清 live 标志、饱和增加失败数并调用 policy 计算/保存 delay。 |
| `ConnectionBackoff::on_intentional_disconnect` <!-- source-fn: on_intentional_disconnect@341 --> | 341 | now → () | 可结算 stable 后清 live 标志，但不新增失败或新 delay。 |
| `ConnectionBackoff::health` <!-- source-fn: health@351 --> | 351 | self → health | 由是否存在 connected_since 与各标志生成快照；不会主动观察时间。 |
| `ResyncTrigger::same_generation_live_integrity_fault` <!-- source-fn: same_generation_live_integrity_fault@400 --> | 400 | trigger → Option &DirtyReason | 仅 IntegrityFault 且属于 live_ingest 白名单才返回原因；断连、audit、外部标脏等不能拿来授权 rollback-stall 升级。 |
| `TargetRefreshCauseKind::delivery_failed_counter` <!-- source-fn: delivery_failed_counter@443 --> | 443 | kind → Counter | 为四种 cause 精确选择交付失败指标桶，无计数副作用。 |
| `TargetRefreshCauseKind::succeeded_counter` <!-- source-fn: succeeded_counter@454 --> | 454 | kind → Counter | 选择相应 target-refresh 成功桶；调用者负责递增。 |
| `TargetRefreshCauseKind::stale_counter` <!-- source-fn: stale_counter@463 --> | 463 | kind → Counter | 选择授权过期指标桶，保持不同升级原因可观测。 |
| `TargetRefreshFloor::timestamp` <!-- source-fn: timestamp@493 --> | 493 | floor → &str | 无论 root 或 watermark 都借出 timestamp，root hash 不在此检查。 |
| `TargetRefreshCause::kind` <!-- source-fn: kind@550 --> | 550 | cause → kind | 丢弃详细证据只提取稳定分类，供日志/metrics 使用。 |
| `TargetRefreshRequest::matches_book` <!-- source-fn: matches_book@580 --> | 580 | book → bool | 同 market、Dirty/Resyncing、精确 recovery token 与 floor 同时成立才有效；Synced 或 evidence revision 改变即过期。 |

### 协议构造、生命周期与帧入口

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `MarketWsProtocol::new` <!-- source-fn: new@773 --> | 773 | books/backoff/stable → Self | 把独占 book 包为 SharedBookSet，再委托 new_shared。 |
| `MarketWsProtocol::new_shared` <!-- source-fn: new_shared@779 --> | 779 | shared books/策略/稳定期 → Self | 保留同一 live set，创建默认 registry、空 resync/fresh/publication 状态和 generation-zero gate；不发请求。 |
| `MarketWsProtocol::with_metrics` <!-- source-fn: with_metrics@804 --> | 804 | metrics → Self | builder 替换 sink；既有计数不会自动回灌，宜在 ingest 前安装。 |
| `MarketWsProtocol::set_metrics` <!-- source-fn: set_metrics@810 --> | 810 | metrics → () | 可变替换同一 sink，不重置本地 counters。 |
| `MarketWsProtocol::with_redis_publisher` <!-- source-fn: with_redis_publisher@816 --> | 816 | publisher → Self | 安装可选非阻塞物化视图意图出口，不启动 Redis I/O。 |
| `MarketWsProtocol::set_redis_publisher` <!-- source-fn: set_redis_publisher@822 --> | 822 | publisher → () | 替换 hook，后续通知使用新句柄。 |
| `MarketWsProtocol::install_reference_journal` <!-- source-fn: install_reference_journal@827 --> | 827 | journal → () | 拿 book 写锁安装证据 store；内部会初始化全部 lineage，不是追补历史。 |
| `MarketWsProtocol::set_diagnostic_sample_every` <!-- source-fn: set_diagnostic_sample_every@832 --> | 832 | every → () | 将采样间隔至少设为 1，防零取模并控制诊断量。 |
| `MarketWsProtocol::books` <!-- source-fn: books@837 --> | 837 | self → read guard | 读取同一共享多资产状态，持有 guard 会阻塞写者。 |
| `MarketWsProtocol::books_mut` <!-- source-fn: books_mut@842 --> | 842 | self → write guard | 通过内部同步性独占修改 book；外部改动仍须遵守证据写入不变式。 |
| `MarketWsProtocol::shared_books` <!-- source-fn: shared_books@848 --> | 848 | self → SharedBookSet | 克隆锁句柄供 resync/publisher 使用，不复制 book。 |
| `MarketWsProtocol::shared_connection_state` <!-- source-fn: shared_connection_state@854 --> | 854 | self →共享代数门 | 返回同一 Arc gate，防 REST 提交跨会话。 |
| `MarketWsProtocol::connection_health` <!-- source-fn: connection_health@860 --> | 860 | self → health | 获取 backoff health；不触发稳定期结算。 |
| `MarketWsProtocol::counters` <!-- source-fn: counters@866 --> | 866 | self → &counters | 借用本地协议计数，不等价于整个 metrics registry。 |
| `MarketWsProtocol::finalize_quiet_batches` <!-- source-fn: finalize_quiet_batches@874 --> | 874 | quiet duration → usize | 在写锁内筛选 pending age 达阈值的 book 并 finalize，记录 counters 与无 raw 的同代 quiet transition；新 Dirty 写 barrier 并捕获 resync token。释放锁后导出请求/BookChanged，返回结算批次数；expect 仅依赖同锁 asset 列表不变。 |
| `MarketWsProtocol::apply_subscription_diff` <!-- source-fn: apply_subscription_diff@945 --> | 945 | discovery diff → Result update | 原子更新集合并取得冻结 retired evidence；删除 fresh 权限、为新 asset 增加权限，交 publisher 退休归档并通知新增状态。任意非空 discovery diff 请求全量发布同步，即使 asset diff 为空；验证错误向上传播。 |
| `MarketWsProtocol::on_connected` <!-- source-fn: on_connected@976 --> | 976 | now → () | 先推进共享代，全部 reference 写 connection_generation_started barrier；fresh 集重置为当前资产，publisher 全量同步，再记录 backoff connected。不在此标所有 book Dirty。 |
| `MarketWsProtocol::on_subscribe_success` <!-- source-fn: on_subscribe_success@994 --> | 994 | now → () | 计初订阅成功、通知 backoff/gate；session 可恢复时才绑定 transport replay owner，不清失败数。 |
| `MarketWsProtocol::on_subscription_update_success` <!-- source-fn: on_subscription_update_success@1006 --> | 1006 | self → () | 仅增加动态订阅消息成功计数，不推进代数或重置 backoff。 |
| `MarketWsProtocol::observe_connection_alive` <!-- source-fn: observe_connection_alive@1011 --> | 1011 | now → bool | 委托 backoff 的一次 stable 判定，没有网络探测。 |
| `MarketWsProtocol::on_disconnected` <!-- source-fn: on_disconnected@1016 --> | 1016 | now → retry delay | 计断连、先推进 gate 取消旧授权并清 fresh 权限；按旧代冻结 transport gap、标脏/写 barrier，在锁内捕获新代 resync token。锁外通知与排队，最后记录失败计算 delay。 |
| `MarketWsProtocol::on_intentional_disconnect` <!-- source-fn: on_intentional_disconnect@1038 --> | 1038 | now → () | 断代、清 fresh、全局写 intentional_disconnect barrier 并请求 publisher 全量同步；不把 book 公共状态全部 dirty，也不增加失败数。 |
| `MarketWsProtocol::observe_latency` <!-- source-fn: observe_latency@1052 --> | 1052 | observation → () | 只递增 latency observation 计数，故极端 exchange age 无权改变连接。 |
| `MarketWsProtocol::record_recording_failure` <!-- source-fn: record_recording_failure@1057 --> | 1057 | self → () | 计 raw hook 失败，撤销 transport-gap proof 并给全部资产写 raw_recording_gap barrier，触发 publisher 全量同步；保持连接和健康 book 的公开 sync 状态。 |
| `MarketWsProtocol::record_resync_delivery_failure` <!-- source-fn: record_resync_delivery_failure@1073 --> | 1073 | self → () | 仅计 resync channel 关闭导致交付失败，不再次标脏。 |
| `MarketWsProtocol::record_binary_frame` <!-- source-fn: record_binary_frame@1078 --> | 1078 | self → () | 计收到 binary，是否可 decode 由 io 层决定。 |
| `MarketWsProtocol::handle_control` <!-- source-fn: handle_control@1083 --> | 1083 | Ping/Pong/EmptyBatch → report | 计控制消息并返回单条 Control disposition，不改 book、不代发 PONG，真实控制响应归 io 层。 |
| `MarketWsProtocol::handle_json_parse_failure` <!-- source-fn: handle_json_parse_failure@1092 --> | 1092 | 原始坏 JSON → report | 开启帧发布合并，全体保留 verified floor 地 dirty、撤销 replay 并写 barrier，捕获 MalformedEvent(None) 请求；按采样日志截断文本，最终发合并意图并报告 ParseFailed，不要求断连。 |
| `MarketWsProtocol::handle_json_value` <!-- source-fn: handle_json_value@1134 --> | 1134 | JSON → report | 用 receipt=None 的统一入口；适合纯测试，但不能凭空提供 raw root。 |
| `MarketWsProtocol::handle_recorded_json_value` <!-- source-fn: handle_recorded_json_value@1139 --> | 1139 | JSON/可选 raw receipt → report | 把 writer 赋予的 audit join key 送统一路由，不在这里重写 raw 文件。 |
| `MarketWsProtocol::handle_json_value_with_receipt` <!-- source-fn: handle_json_value_with_receipt@1147 --> | 1147 | payload/receipt → report | 计帧并校验 transport replay 的 session/receipt，分配 frame ordinal 与 active context；数组按 wire 顺序逐元素计数/分派并合并发布，空数组单独返回 EmptyBatch 控制。处理后清 active context，避免下一帧误用旧 receipt。 |
| `MarketWsProtocol::reference_context` <!-- source-fn: reference_context@1188 --> | 1188 | asset ordinal → Option WS context | 必须有 active frame 与 raw receipt，组合 generation/frame/event/asset 序号；缺任一上下文返回 None。 |
| `MarketWsProtocol::resync_connection_generation` <!-- source-fn: resync_connection_generation@1199 --> | 1199 | self → u64 | 帧内用 active 捕获代，否则用共享 gate 的最新代，保证同帧请求归属一致。 |
| `MarketWsProtocol::handle_unsupported_transport_message` <!-- source-fn: handle_unsupported_transport_message@1207 --> | 1207 | label → report | 对不可 decode 二进制/低层消息全局 continuity-gap dirty 与 reference barrier，生成 UnknownEvent 请求及 Unknown disposition，采样警告；不自行断开连接。 |
| `MarketWsProtocol::drain_resync_requests` <!-- source-fn: drain_resync_requests@1246 --> | 1246 | self → Vec request | 按队列顺序取尽请求，移除相应 pending asset 标记，交给外部 worker。 |

### 业务事件与故障路由

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `MarketWsProtocol::handle_event_value` <!-- source-fn: handle_event_value@1254 --> | 1254 | JSON/输出 dispositions → () | 只接受七类已知 event_type，未知/缺类型走未知路径，已知 typed decode 失败定向 dirty 与计数。Book/Price/LastTrade 委托专用处理；tick 写锁内 apply/journal、捕获新故障；best_bid_ask 校验映射后明确忽略，new_market 委托 discovery 不改目录，resolved 以 assets_ids 或 market fallback 撤销目标连续性并导出结算 resync。 |
| `MarketWsProtocol::handle_book` <!-- source-fn: handle_book@1447 --> | 1447 | typed snapshot/输出列表 → () | 检查 asset-market 后，在锁内按 fresh+Dirty/Resyncing 走 complete_ws_session_snapshot，同代 Resyncing 走 complete_resync，其余普通 apply；转换错误撤销 replay 并 dirty。仅 verified apply 消耗 fresh 权限，失败保留具体新 integrity trigger 或回退 Disconnected 请求；journal 优先延伸兼容 lineage，否则只允许有 raw、自包含且等价的新 verified root，同代恢复含 replay 不能以单快照当根，其他情况写明确 barrier。 |
| `MarketWsProtocol::handle_price_change` <!-- source-fn: handle_price_change@1621 --> | 1621 | event/输出列表 → () | 收集去重排序目标，为每资产映射校验、checked apply、指标与 journal transition；新 dirty 写 barrier/resync，其他按 rejected/verified/pending 分类，再通知 BookChanged。空 price_changes 被当 malformed，使该 market 资产失去连续性并排请求；该空分支自身未调用 notify_assets，不应假定总有即时单资产通知。 |
| `MarketWsProtocol::handle_last_trade_price` <!-- source-fn: handle_last_trade_price@1734 --> | 1734 | last-trade event/输出列表 → () | 校验发起 asset 后遍历 market 双方 book，observe 成功才记录 PendingMutation 与 affected；通知 StateChanged，不直接改深度或确立 hash。候选（含互补结果）待以后 hash-bearing event 验证，遗留 ignored 指标仍计事件。 |
| `MarketWsProtocol::record_apply_outcome` <!-- source-fn: record_apply_outcome@1793 --> | 1793 | ApplyOutcome → () | Applied 计成功并按 verified 计未验证，Rejected 计拒绝，Ignored 计 mapping_mismatches；不再次 apply。 |
| `MarketWsProtocol::mapping_matches` <!-- source-fn: mapping_matches@1810 --> | 1810 | event_type/asset/market/输出列表 → bool | asset 缺失报告 MappingMissing；相符返回 true。market 不符则定向连续性 barrier/dirty、捕获 malformed resync、通知状态与采样日志，追加 MappingMismatch 并返回 false，禁止错误市场 mutate。 |
| `MarketWsProtocol::record_ignored_asset` <!-- source-fn: record_ignored_asset@1871 --> | 1871 | event/asset/market/输出列表 → () | 仍做完整映射校验；合法才追加 IgnoredKnown，已知忽略不等于绕过安全校验。 |
| `MarketWsProtocol::record_mapping_miss` <!-- source-fn: record_mapping_miss@1886 --> | 1886 | event/可选 asset/输出列表 → () | 计 mapping miss，采样输出诊断并追加 MappingMissing；不为未订阅 asset 新建 book。 |
| `MarketWsProtocol::handle_unknown_or_malformed` <!-- source-fn: handle_unknown_or_malformed@1908 --> | 1908 | JSON/可选 event type/输出列表 → () | 未知计数，缺类型用稳定占位；统计显式未映射目标，对可定位资产 dirty/barrier 并排 UnknownEvent 请求，采样 JSON，追加 Unknown。无目标且无已知 market 不会任意污染全部 book。 |
| `MarketWsProtocol::mark_targets_dirty` <!-- source-fn: mark_targets_dirty@1942 --> | 1942 | JSON/reason/trigger → (assets,requests) | 优先用显式 target_assets，仅当集合为空才从 market 推断；在写锁内标 continuity gap 与 reference barrier、捕获 token，锁外合并状态通知。 |
| `MarketWsProtocol::count_unmapped_targets` <!-- source-fn: count_unmapped_targets@1971 --> | 1971 | event/target set → () | 一次读锁得到已知集合，再为每个未知 target 计 miss/采样日志；不直接追加 disposition 或改变 book。 |
| `MarketWsProtocol::enqueue_resync_requests` <!-- source-fn: enqueue_resync_requests@1997 --> | 1997 | request 迭代器 → () | 按输入顺序逐一送单请求去重入口。 |
| `MarketWsProtocol::enqueue_resync_request` <!-- source-fn: enqueue_resync_request@2006 --> | 2006 | request → () | 查同 asset 队项，版本不同覆盖为新请求但保持队位，同版本保留旧 trigger；不存在则记 pending set 并 push_back，避免重复恢复作业。 |
| `MarketWsProtocol::notify_asset` <!-- source-fn: notify_asset@2022 --> | 2022 | asset/change → () | 帧内覆盖 BTreeMap 的最终 change；帧外直接 try 通知可选 publisher，忽略 hook 返回错误，不做同步 Redis。 |
| `MarketWsProtocol::notify_assets` <!-- source-fn: notify_assets@2030 --> | 2030 | id 迭代器/change → () | 逐个委托 notify_asset，自动适配帧内合并。 |
| `MarketWsProtocol::begin_frame_publications` <!-- source-fn: begin_frame_publications@2040 --> | 2040 | self → () | debug_assert 不允许嵌套帧合并，再建空 map；debug 下违反调用纪律会 panic。 |
| `MarketWsProtocol::finish_frame_publications` <!-- source-fn: finish_frame_publications@2045 --> | 2045 | self → elapsed 微秒 | take 并清 map，对每资产发送最终意图，测量仅 enqueue 阶段；无 hook 仍返回该阶段耗时，转换溢出取最大值。 |
| `MarketWsProtocol::increment_counter` <!-- source-fn: increment_counter@2056 --> | 2056 | Counter →新本地值 | 显式映射 WS counter 字段、饱和加一并递增统一 metrics；传入非 WS counter 会 unreachable panic。 |
| `MarketWsProtocol::should_sample` <!-- source-fn: should_sample@2092 --> | 2092 | 累计 count → bool | 第一次和采样间隔整数倍为真；间隔在 setter 中约束非零。 |

### 自由函数与内嵌测试

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `newly_dirty_reason` <!-- source-fn: newly_dirty_reason@2097 --> | 2097 | book/转换前 kind → Option reason | 仅前态不是 Dirty 且后态 Dirty 才返回原因，避免每次已脏输入重复触发；fresh dump 失败的 fallback 另在 handle_book 实现。 |
| `same_request_version` <!-- source-fn: same_request_version@2106 --> | 2106 | 两请求 → bool | 精确比较 market/generation/recovery_token，不比较 trigger；asset 去重由调用者先保证。 |
| `capture_resync_request` <!-- source-fn: capture_resync_request@2112 --> | 2112 | books/asset/trigger/generation → Option request | 从已锁定 book 读取 market/token 组装请求，asset 缺失返回 None，避免锁外采样竞态。 |
| `capture_resync_requests` <!-- source-fn: capture_resync_requests@2128 --> | 2128 | books/id slice/trigger/generation → Vec | 每资产克隆 trigger 并调用单请求捕获，过滤已不存在资产，保持输入顺序。 |
| `dirty_reason` <!-- source-fn: dirty_reason@2142 --> | 2142 | book → Option reason | 只对 SyncState::Dirty 克隆原因；Pending/Resyncing/Synced 均 None。 |
| `target_refresh_floor_matches` <!-- source-fn: target_refresh_floor_matches@2149 --> | 2149 | book/floor → bool | VerifiedRoot 要求 timestamp 相同且 calculate_hash 成功等值；ObservedWatermark 要求 resync watermark 精确相同，不是大于等于。 |
| `live_integrity_fault` <!-- source-fn: live_integrity_fault@2164 --> | 2164 | reason → bool | 仅 HashMismatch、StaleEvent、MissingHash、HashUnavailable、ConflictingHashes、ResyncBufferOverflow 为 live fault；外部标脏与恢复失败不授权 rollback stall。 |
| `target_assets` <!-- source-fn: target_assets@2176 --> | 2176 | JSON → BTreeSet ids | 合并 asset_id、assets_ids、clob_token_ids 与 price_changes 内 asset_id，只采字符串并排序去重；不在此从 market 推断。 |
| `sample_text` <!-- source-fn: sample_text@2202 --> | 2202 | raw 文本 → String | 按 Unicode 字符取最多 256 个，若仍有剩余加省略号，避免切断 UTF-8 字节。 |
| `tests::rollback_stall_accepts_only_live_ingest_integrity_faults` <!-- source-fn: rollback_stall_accepts_only_live_ingest_integrity_faults@2218 --> | 2218 | 单元测试 → () | 验证 MissingHash 可返回 live fault，而 ExternalMark、SnapshotRollback、AmbiguousResyncCutoff 均不可；断言失败 panic，无外部 I/O。 |
| `tests::prechannel_version_identity_includes_market_even_when_token_collides` <!-- source-fn: prechannel_version_identity_includes_market_even_when_token_collides@2240 --> | 2240 | 单元测试 → () | 构造同 asset/generation/token、不同 market 请求，断言版本不相同，防目录退休后误复用旧请求。 |

## 阅读与验证提示

搭配 `io.rs` 看实际入站 deadline、控制应答与 recording guard；搭配 `book_set.rs` 看 lineage 与 finite transport-gap replay，不要混淆 fresh-session authority、同代 replay 与 target-scoped fresh refresh。`crates/pm-marketdata/src/resync.rs` 消费版本化请求，`tests/ws_client.rs` 覆盖 first dump 失败重试、尾批次和证据 barrier。

可运行 `cargo test -p pm-marketdata --test ws_client` 及 `cargo test -p pm-marketdata ws::protocol::tests`（本次未执行）。解析失败/未知事件不会必然断连；无法定位目标的未知事件与完全无效 JSON 采取不同影响范围。以上均描述当前 checkout，不推断线上状态。
