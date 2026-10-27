# `crates/pm-marketdata/tests/ws_client.rs`

源码：[ws_client.rs](../../../../../crates/pm-marketdata/tests/ws_client.rs)，基线 `c676e9e`。

## 职责与关联

WebSocket 全链路集成测试：通过 crate 公共 API 验证订阅构造、discovery 热更新、连接 generation/backoff、fresh-session 恢复、逐事件 disposition、入站 liveness、有限 shutdown、raw v1 recording/sidecar 和 reference causal lineage。它不是生产 daemon；transport 全为内存替身，不需要真实 WebSocket 或 Redis 服务。部分测试创建临时文件并启动真实异步 writer，以覆盖 accepted/persisted、关闭顺序和拒绝崩溃残尾等磁盘边界。

## 主要类型与约束

- `MARKET_A`、YES/NO asset 是固定测试身份。`signed_snapshot` 使用正式 summary hash 算法产生可验证 book，避免仅 mock hash 通过。
- `InMemoryTransport` 记录 connect 次数和 sent 消息，按 VecDeque 提供入站；队列耗尽保持 pending，不是假 EOF，避免测试被意外重连污染。
- `ControlledOperation` 明确区分 Connect、初订阅、动态订阅、退订、PING、文本/控制 PONG、Close、Receive。`ControlledTransport` 可只让指定操作永久 pending，其余用 channel 观察；receive 使用取消安全 recv。
- `MemoryLatencyObserver`/`MemoryRecordingHook` 收集内存样本，后者只实现基础 try_record，默认不生成 receipt；完整 reference 证明测试必须使用 AsyncJsonlRecorder。
- `start_paused` 测试使用 Tokio 虚拟时间验证 deadline；真实临时 writer 测试用普通 Tokio runtime，不能将两类时间语义混为一谈。
- proof 测试同时查看 live verified 状态与 lineage complete，二者不是同一条件。新代或 raw/journal 缺口需要 barrier；同代普通 full book 可延伸保留元数据的根；包含缓存重放的恢复不能冒充单快照独立根。
- 全部测试/helper 的 unwrap、expect、assert 是测试失败出口；临时目录/文件通常在正常结尾清理，panic 时不承诺清理。

## 函数逐项说明

### fixture helpers 与纯协议测试

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `price` <!-- source-fn: price@33 --> | 33 | 字符串 → Price | 使用正式解析器，非法测试价格 expect panic，保持精确十进制语义。 |
| `size` <!-- source-fn: size@37 --> | 37 | 字符串 → Size | 解析测试数量，非法值立即 panic 而非静默取默认。 |
| `level` <!-- source-fn: level@41 --> | 41 | price/size 字符串 → BookLevel | 组合上述两个解析 helper，构造买卖档位。 |
| `market` <!-- source-fn: market@48 --> | 48 | condition/YES/NO id → DiscoveredMarket | 构造 CryptoHourly、可交易、固定 tick/neg-risk 元数据；生成测试 slug/question，不访问 discovery 服务。 |
| `signed_snapshot` <!-- source-fn: signed_snapshot@67 --> | 67 | condition/asset/time/bids/asks → OrderBookResponse | 补齐最小订单、tick、neg-risk、last-trade 等 summary 字段后调用正式 hash 算法；不可哈希即 panic，供恢复与增量终态对照。 |
| `book_event_value` <!-- source-fn: book_event_value@91 --> | 91 | REST 形状 snapshot → JSON | 序列化对象并插入 event_type=book，保留 summary 元数据，让同一 fixture 进入 WS typed 路由。 |
| `protocol_with_market` <!-- source-fn: protocol_with_market@100 --> | 100 | 无 → protocol | 建双资产 BookSet，退避 1–64s、stable=30s，初始不主动连接。 |
| `install_initial_books` <!-- source-fn: install_initial_books@110 --> | 110 | &mut protocol → () | 为双方安装 timestamp=1000 的有效双边 book，逐个断言单 Book disposition 且 verified=true；用于后续故障前可信根。 |
| `connection_generation_changes_only_at_transport_boundaries` <!-- source-fn: connection_generation_changes_only_at_transport_boundaries@131 --> | 131 | 测试 → () | 断言初始 0、connect 1、subscribe 仍 1、disconnect 2、reconnect 3；只有当前连接完成初订阅才可恢复。 |
| `builds_initial_and_dynamic_subscription_messages_from_sorted_assets` <!-- source-fn: builds_initial_and_dynamic_subscription_messages_from_sorted_assets@158 --> | 158 | 测试 → () | 用重复乱序 id 检查去重排序、初订阅 type/options、动态 subscribe 选项与 unsubscribe 仅 operation/assets_ids 的精确 JSON。 |
| `book_set_manages_multiple_books_and_consumes_t21_diff` <!-- source-fn: book_set_manages_multiple_books_and_consumes_t21_diff@186 --> | 186 | 测试 → () | discovery 两 condition 得四 book，再替换一个 condition；检查 removed/added 精确集合、保留资产与新资产 Resyncing。 |
| `hot_reload_consumes_t21_changed_event_and_replaces_asset_ids` <!-- source-fn: hot_reload_consumes_t21_changed_event_and_replaces_asset_ids@210 --> | 210 | 测试 → () | 同 condition 改 YES/NO id 与 tick，确认 diff.changed 被消费，旧资产退订新资产加入且市场元数据更新。 |
| `incident_994_reconnect_storm_resubscribe_success_does_not_reset_backoff` <!-- source-fn: incident_994_reconnect_storm_resubscribe_success_does_not_reset_backoff@231 --> | 231 | 测试 → () | 模拟 994 次短命连接及成功订阅，失败数持续增长、delay 封顶 64s；第 995 条持续订阅 30s 才清零，随后失败回到 1s，回归防重连风暴。 |
| `disconnect_marks_all_affected_books_dirty_and_queues_resync` <!-- source-fn: disconnect_marks_all_affected_books_dirty_and_queues_resync@269 --> | 269 | 测试 → () | 四资产连接后断开，断言首个 retry=1s、全部 Dirty(Disconnected)，drain 得四个有序恢复请求。 |
| `first_full_dump_of_new_generation_recovers_dirty_books_and_only_that_dump_arbitrates` <!-- source-fn: first_full_dump_of_new_generation_recovers_dirty_books_and_only_that_dump_arbitrates@301 --> | 301 | 测试 → () | 重连后相同时间戳的新 full dump 可恢复双方并接受替代 hash；再次同代标脏后冲突 dump 被拒绝且原 hash 保留，证明 first-dump 权限不是永久仲裁。 |
| `rejected_fresh_session_dump_requeues_only_that_asset_in_current_generation` <!-- source-fn: rejected_fresh_session_dump_requeues_only_that_asset_in_current_generation@375 --> | 375 | 测试 → () | 先排出旧代断连请求，再在新代给 YES 回滚 dump、NO 合法 dump；只有 YES 重排 Disconnected，携带当前 generation 与精确 token，NO 保持 Synced。 |
| `fresh_session_failure_preserves_a_new_specific_integrity_fault` <!-- source-fn: fresh_session_failure_preserves_a_new_specific_integrity_fault@450 --> | 450 | 测试 → () | 初 dump hash 故意错误，虽有 Applied verified=false 结果，resync trigger 必须是具体 HashMismatch，而非被 fresh fallback 改成笼统 Disconnected。 |
| `invalid_first_dump_preserves_authority_until_one_verified_recovery` <!-- source-fn: invalid_first_dump_preserves_authority_until_one_verified_recovery@484 --> | 484 | 测试 → () | 分别用旧时间戳和坏 hash 破坏重连首 dump，断言仍可接受后来的合法恢复；成功后同时间戳冲突被拒绝并保留已验证 hash，授权只花一次。 |
| `normal_dump_after_rest_recovery_consumes_retained_fresh_authority` <!-- source-fn: normal_dump_after_rest_recovery_consumes_retained_fresh_authority@568 --> | 568 | 测试 → () | fresh 回滚失败后手动 REST complete_resync，随后普通合法 WS dump 也必须消费残留 fresh 权限；再标脏送冲突 dump 不能覆盖 REST 恢复根。 |
| `every_documented_event_type_has_an_explicit_disposition` <!-- source-fn: every_documented_event_type_has_an_explicit_disposition@642 --> | 642 | 测试 → () | 在初 book 后逐一发送 verified price_change、tick、best_bid_ask、last_trade、new_market、resolved；检查各自 disposition 与计数，特别 last-trade 影响双方，best/new 明确忽略，结算列双方受影响。 |
| `last_trade_notification_candidates_reach_the_next_market_hash` <!-- source-fn: last_trade_notification_candidates_reach_the_next_market_hash@766 --> | 766 | 测试 → () | 在 NO 收到 0.82 成交，随后 YES 增量 hash 使用互补候选 0.180；断言成功验证且保留 wire 字符串精度、hash failure=0，覆盖市场级 metadata 候选。 |
| `unknown_parse_failure_and_mapping_miss_are_counted_and_never_silent` <!-- source-fn: unknown_parse_failure_and_mapping_miss_are_counted_and_never_silent@830 --> | 830 | 测试 → () | 发送定向未知、缺字段 price_change、未订阅 best_bid_ask，检查 Unknown/ParseFailed/MappingMissing 与受影响目标，三个计数各为 1。 |
| `targeted_unknown_event_invalidates_buffered_rollback_proof` <!-- source-fn: targeted_unknown_event_invalidates_buffered_rollback_proof@892 --> | 892 | 测试 → () | 在 dirty book 缓存 timestamp=1001 增量，再送定向未知事件；之后 timestamp=1000 REST root 不能借旧缓存恢复，返回 SnapshotRollback，buffer/watermark 仍保留作为观测而非有效 proof。 |
| `extreme_latency_is_observed_but_cannot_disconnect` <!-- source-fn: extreme_latency_is_observed_but_cannot_disconnect@958 --> | 958 | 测试 → () | 注入极大 exchange age 与本地耗时，断言连接 health 完全不变、只计一条 latency observation、disconnect=0，锁定观测与控制分离。 |

### transport trait impl 与异步 helper

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `WsTransport for InMemoryTransport::connect` <!-- source-fn: connect@987 --> | 987 | 忽略 endpoint → future Ok | 只增加 connected 次数，不打开 socket。 |
| `WsTransport for InMemoryTransport::send` <!-- source-fn: send@997 --> | 997 | outbound → future Ok | 把消息追加 sent 向量，供精确检查发送顺序与 Close。 |
| `WsTransport for InMemoryTransport::receive` <!-- source-fn: receive@1007 --> | 1007 | self → future Result Option | 有队列帧立即返回 Some，队列空返回永久 pending，保证 driver 只能由命令/timer 退出而非伪 EOF。 |
| `WsTransport for ControlledTransport::connect` <!-- source-fn: connect@1039 --> | 1039 | 忽略 endpoint → future Result | 先发送 Connect 观测；若该操作被配置 stalled 则永久 pending，否则成功，观测接收者不存在会 unwrap panic。 |
| `WsTransport for ControlledTransport::send` <!-- source-fn: send@1053 --> | 1053 | outbound → future Result | 区分文本 PING/PONG、JSON operation 与控制/Close 并通知观测；匹配 stalled 后 pending，否则成功。订阅 JSON 无效会 panic，故只适用于受控测试。 |
| `WsTransport for ControlledTransport::receive` <!-- source-fn: receive@1081 --> | 1081 | self → future Result Option | 在取消安全 mpsc recv 完成后发送 Receive 观测，再返回消息或 EOF；timer/command select 不会提前消费尚未得到的帧。 |
| `controlled_transport` <!-- source-fn: controlled_transport@1094 --> | 1094 | 可选 stalled operation → (transport,incoming,observed) | 创建两条 unbounded channel，分别用于注入帧与观察操作，返回三者以协调异步测试。 |
| `observe_operation` <!-- source-fn: observe_operation@1114 --> | 1114 | observed/expected → async () | 在 60s timeout 内跳过非目标操作直到目标出现；通道关闭或超时 panic，避免错误测试永久挂起。 |
| `next_disconnect` <!-- source-fn: next_disconnect@1125 --> | 1125 | resync receiver → async () | 31s 内跳过其他触发直到 Disconnected；验证 30s 入站期限能 fail-closed，关闭通道或超时 panic。 |
| `synced_test_books` <!-- source-fn: synced_test_books@1133 --> | 1133 | 无 → BookSet | 先用协议 helper 安装双方可信 book，再克隆读锁内集合；让 liveness 测试能证明原本健康资产被 dirty。 |

### liveness、退出与 driver hooks

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `inbound_deadline_dirties_silent_books_and_bounds_a_stalled_ping` <!-- source-fn: inbound_deadline_dirties_silent_books_and_bounds_a_stalled_ping@1141 --> | 1141 | 暂停时间测试 → async () | 覆盖普通静默与 25s 时发出的 stalled PING；发送自身 15s 到期本可等到 40s，但必须在 30s 入站期限断连，撤销 session 并使全部 book Disconnected，然后 Shutdown 收尾。 |
| `quiet_pongs_and_old_valid_market_payloads_keep_the_connection_alive` <!-- source-fn: quiet_pongs_and_old_valid_market_payloads_keep_the_connection_alive@1181 --> | 1181 | 暂停时间测试 → async () | 每 29s 注入文本/控制 PONG、PING 和 timestamp=1 的合法旧业务 JSON；同 generation 保持 permits_recovery 且无 resync，证明 liveness 不按 exchange 新鲜度判定。 |
| `malformed_inbound_traffic_does_not_reset_liveness` <!-- source-fn: malformed_inbound_traffic_does_not_reset_liveness@1217 --> | 1217 | 暂停时间测试 → async () | 分隔 8s 注入坏 JSON、非 UTF-8 binary、Other；即使仍有字节流量，也在开始后 30s 导出断连，错误帧不能续命。 |
| `shutdown_completes_when_any_transport_operation_stalls` <!-- source-fn: shutdown_completes_when_any_transport_operation_stalls@1249 --> | 1249 | 暂停时间测试 → async () | 遍历 connect/初订阅/退订/动态订阅/ping/两种 pong/close 的永久 pending，按操作先触发再发 shutdown；断言 Close 最多 1s、其他最多 15s 退出，覆盖命令在非 select I/O 内无法即时处理时的有限等待。 |
| `stalled_send_shutdown_flushes_raw_and_journal_and_closes_epoch` <!-- source-fn: stalled_send_shutdown_flushes_raw_and_journal_and_closes_epoch@1316 --> | 1316 | 临时 epoch 测试 → async () | 创建 exclusive raw/journal，录一条 book 后让文本 PONG 卡住并 shutdown；按 daemon 顺序停 producer、flush journal、drop raw clone/await writer、用 reports 关闭 epoch。检查 causal accepted=persisted、清单三文件及 raw 恰有一条业务帧，控制 PING 不录入，最后删目录。 |
| `in_memory_transport_hot_reload_sends_t21_unsubscribe_and_subscribe_diff` <!-- source-fn: in_memory_transport_hot_reload_sends_t21_unsubscribe_and_subscribe_diff@1402 --> | 1402 | driver 测试 → async () | 预排 diff 与 shutdown，运行后检查一次连接、内存资产已替换、初订阅计数 1/动态 2；网络文本顺序必须初订阅旧集→unsubscribe 旧集→subscribe 新集，末帧 Close。 |
| `daemon_health_hook_observes_live_subscription_and_intentional_shutdown` <!-- source-fn: daemon_health_hook_observes_live_subscription_and_intentional_shutdown@1458 --> | 1458 | watch hook 测试 → async () | 后台运行内存 client，在 1s 内等待 subscribed health，断言 connected；发送 shutdown 后 watch 变为 disconnected/unsubscribed，验证 daemon 可见生命周期而非仅初始快照。 |
| `in_memory_transport_exports_unknown_event_resync_hook_without_real_websocket` <!-- source-fn: in_memory_transport_exports_unknown_event_resync_hook_without_real_websocket@1503 --> | 1503 | hook 测试 → async () | 注入定向 future_increment，延迟发 Shutdown；从 resync hook 取出精确 asset/market/UnknownEvent 触发，验证 transport→protocol→外部恢复 channel 无需真网络。 |
| `quiet_timer_finalizes_last_multi_event_batch_without_resync` <!-- source-fn: quiet_timer_finalizes_last_multi_event_batch_without_resync@1548 --> | 1548 | timer 测试 → async () | 初 book 后发送两个同 timestamp/hash 的增量，用 2ms quiet timer 与 20ms shutdown 留结算窗口；最终 Synced、两个 batch event、一次 flush、无 hash failure 且 resync 队列空，覆盖末批没有下一事件边界时的 finalize。 |
| `LatencyObserver for MemoryLatencyObserver::observe` <!-- source-fn: observe@1637 --> | 1637 | observation → () | 追加完整样本到向量，用于退出后检查分段时钟次序。 |
| `RecordingHook for MemoryRecordingHook::try_record` <!-- source-fn: try_record@1648 --> | 1648 | line → Ok () | 将解析后的 RecordingLine 存入内存，不执行磁盘 I/O，也不覆盖默认 receipt=None。 |

### recording、sidecar 与 causal journal 测试

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `in_memory_transport_records_v1_jsonl_payload_and_segmented_latency` <!-- source-fn: in_memory_transport_records_v1_jsonl_payload_and_segmented_latency@1655 --> | 1655 | driver 测试 → async () | 注入一条 book 并延迟退出，解构 client 检查一条 v1 WsEvent payload 与一条 latency，apply≥decode 且 publication intent≥apply；这是内存 hook，不验证落盘 durability。 |
| `async_jsonl_recorder_writes_t14_v1_without_blocking_the_caller` <!-- source-fn: async_jsonl_recorder_writes_t14_v1_without_blocking_the_caller@1708 --> | 1708 | 临时文件测试 → async () | try_record_with_receipt 接收一条记录，drop producer 后 await writer，再检查 raw v/recv/kind 与 sidecar schema/run/id/gap=0/segment=0/line=1/40字符 SHA-1；清理 raw/index，验证 join key 未改变原 raw schema。 |
| `cloned_raw_receipts_follow_physical_writer_order` <!-- source-fn: cloned_raw_receipts_follow_physical_writer_order@1754 --> | 1754 | 双线程 Tokio 测试 → async () | 32 个 recorder clone 并发 enqueue，各任务成功后 drop 主句柄并等待 flush；读取 sidecar 断言物理顺序 raw ids 恰为 1..32，覆盖 mutex 包住编号与入队，不要求 ordinal 任务顺序。 |
| `causal_lineage_tracks_max_raw_id_when_lock_order_differs_from_raw_order` <!-- source-fn: causal_lineage_tracks_max_raw_id_when_lock_order_differs_from_raw_order@1806 --> | 1806 | 临时 writer 测试 → async () | 手工建立 raw id=2 的 verified root，再追加 id=1 的 mutation，检查 root/tail/max 分别 2/1/2，证明 causal 锁顺序不可假定 raw id 单调。另写一个固定 run 后 reopen 同 run 必须 AlreadyExists，关闭各 writer 并删文件。 |
| `evidence_writers_refuse_crash_truncated_jsonl_tails` <!-- source-fn: evidence_writers_refuse_crash_truncated_jsonl_tails@1931 --> | 1931 | 临时文件测试 → async () | 分别制造无换行 raw、index、journal 尾巴，三个 open 都必须 InvalidData；再 abort raw writer，下一次 enqueue 必须 WriterClosed 且 gap_epoch=1，覆盖异步 writer 死亡向 proof gate 传播。 |
| `rest_root_before_fresh_dump_allows_normal_ws_mutation_but_not_a_new_generation` <!-- source-fn: rest_root_before_fresh_dump_allows_normal_ws_mutation_but_not_a_new_generation@1995 --> | 1995 | journal 测试 → async () | 在 fresh WS dump 前手工提交带 REST raw context 的 verified root；随后省略 summary 元数据的普通 WS full book 延伸原 root，tail 前进但 root seq 不变。断连换代后合法新 dump 必须建立新 root/generation，不能续旧代；关闭 writers 后清目录。 |
| `reference_lineage_extends_normal_ws_books_and_journals_real_barriers` <!-- source-fn: reference_lineage_extends_normal_ws_books_and_journals_real_barriers@2143 --> | 2143 | journal 测试 → async () | 带 receipt 的自包含 book 建根，recording failure 变 raw_recording_gap incomplete，后续合法 book 重建；last-trade 写 PendingMutation，继承元数据的普通 full book 延伸原根而非伪独立根。最后无 receipt book 和断连产生真实 barrier，读落盘 journal 逐项断言 source/disposition/reason 并清文件。 |
| `reference_lineage_rejects_a_transition_that_skips_an_unjournaled_state` <!-- source-fn: reference_lineage_rejects_a_transition_that_skips_an_unjournaled_state@2375 --> | 2375 | journal 测试 → async () | 建根后直接经 books_mut 安装 hidden snapshot、不记 journal，再路由合法增量；live apply 仍 verified，但 lineage 必须因 before != tail 成为 mutation_before_state_did_not_match_lineage_tail，防绕过锁内证据链。有意退出、flush 后删文件。 |
| `same_session_resync_replay_cannot_replace_lineage_with_snapshot_only_root` <!-- source-fn: same_session_resync_replay_cannot_replace_lineage_with_snapshot_only_root@2499 --> | 2499 | journal 测试 → async () | 建 timestamp=600 根后同代 dirty/resync，先缓存 620 delta，再收 610 full book，恢复后 live 终态应为 620 且 verified；reference 仍 incomplete，落盘中该 snapshot receipt 对应 ws_recovery_snapshot_not_direct_root barrier，禁止把含重放终态错误归因于单个快照。 |

## 阅读与验证提示

阅读 `crates/pm-marketdata/src/ws/io.rs` 对照 stalled send、liveness 与 ingress guard，阅读 `ws/protocol.rs` 对照 first-dump 权限、事件归属和帧内发布合并，阅读 `ws/book_set.rs` 对照 raw/journal checkpoint 与 lineage 的 before-tail 校验。有限 transport-gap owner 的额外矩阵测试在 book_set.rs 内嵌模块，不在本集成文件重复定义。

可运行：`cargo test -p pm-marketdata --test ws_client`；针对并发序列可用 `cargo test -p pm-marketdata --test ws_client cloned_raw_receipts_follow_physical_writer_order`。本次仅静态文档校验，未执行 cargo tests。没有真实网络、REST 或 Redis 集成结果，不应据本文件推断线上连接健康；部分异步测试用真实毫秒 sleep，因此其耗时与虚拟时间测试不同。
