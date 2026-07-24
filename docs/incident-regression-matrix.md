# T3.3 Incident 回归闭环矩阵

## 范围与判定口径

本矩阵逐条对应 `docs/marketdata-incident.md` 的
“根因 → 新架构回归测试用例（供 T3.3）”8 项清单。当前产品 workspace 由根
`Cargo.toml` 与 `cargo metadata --offline --no-deps` 确认为 `pm-core`、
`pm-orderbook`、`pm-marketdata`、`pm-validator` 四个 crate；`reference/` 下的旧
Python runtime 与 executor 仅是事故证据，不是 workspace 产品代码。

状态采用任务卡规定的三态：

- **已覆盖**：现有自动化测试已经直接断言该事故机制的当前架构安全契约，不再新增重复
  测试。
- **需要补充新测试**：存在当前产品入口，但现有测试缺少事故断言。本次盘点没有此状态。
- **架构性消除**：触发事故所必需的入口或状态在当前产品架构中不存在；强行构造测试只会
  测试虚构 API。矩阵同时给出静态复核方法及相邻安全边界的已有测试。

## 现有测试盘点

以下数字来自 `cargo test --offline -- --list` 的默认 feature 测试清单：

| Crate | 单元测试目标 | `tests/` 集成测试 | 默认测试数 |
|---|---|---|---:|
| `pm-core` | `src/lib.rs`：0 | `event_model.rs`：13；`recording_format.rs`：2 | 15 |
| `pm-orderbook` | `src/lib.rs`：50 | `replay.rs`：4 | 54 |
| `pm-marketdata` | `src/lib.rs`：15；`src/main.rs`：2 | `market_discovery.rs`：7；`metrics_health.rs`：7；`redis_materialized_view.rs`：14；`resync_worker.rs`：16；`ws_client.rs`：15 | 76 |
| `pm-validator` | `src/lib.rs`：0；`src/main.rs`：4 | `validator.rs`：23 | 27 |
| **合计** |  |  | **172** |

`pm-marketdata/tests/redis_materialized_view.rs` 另有一个
`redis-integration` feature gated 且 `#[ignore]` 的真实 Redis smoke test；它不属于默认
离线清单，也不参与本次 incident 判定。

## 8 项闭环矩阵

| Case / 事故机制 | 状态 | 对应测试文件与测试函数，或架构性消除理由 | 闭环断言 | 验证方式 |
|---|---|---|---|---|
| **MD-SLO-01-unattainable-threshold-circuit-breaker**<br>不可达延迟阈值造成 fatal reconnect，订阅成功又清空 backoff | **已覆盖** | `crates/pm-marketdata/tests/metrics_health.rs`：`slo_breach_only_warns_and_never_disconnects_the_market_ws`；`crates/pm-marketdata/tests/ws_client.rs`：`incident_994_reconnect_storm_resubscribe_success_does_not_reset_backoff` | 当前契约不把 SLO breach 变成连接控制或伪造 `unhealthy_latency` 状态：四段超限只计数并 WARN，connection health 不变，disconnect counter 为 0。994 轮短命的 connect + subscribe-success 不清 failure counter，退避增长并封顶 64 秒；只有订阅后稳定存活满 30 秒才复位，下一次失败才回到 1 秒。当前 workspace 没有交易执行层，因此不存在由延迟样本直接放行交易的旁路。 | `cargo test --offline -p pm-marketdata --test metrics_health slo_breach_only_warns_and_never_disconnects_the_market_ws -- --exact`<br>`cargo test --offline -p pm-marketdata --test ws_client incident_994_reconnect_storm_resubscribe_success_does_not_reset_backoff -- --exact` |
| **MD-PROBE-02-probe-samples-do-not-poison-live-window**<br>candidate probe replay 预填满 live latency/health 窗口 | **架构性消除** | `pm-marketdata::ws::MarketWsClient` 每轮只建立一条 live transport；`process_market_text` 仅对这条连接实际收到的 frame 录制并生成 latency observation。产品代码没有候选连接选择、probe frame 缓存、retained connection merge 或 handoff replay。相邻边界由 `crates/pm-marketdata/tests/ws_client.rs` 的 `in_memory_transport_records_v1_jsonl_payload_and_segmented_latency` 固定为“一条真实 inbound frame → 一条 raw record + 一条 latency observation”。 | 没有 probe 或合成样本可注入 live window，因而旧系统的“3 × 1,000 probe replay 令首轮 health 立即 fatal”没有可达路径；SLO 本身又不返回 disconnect action。 | `! rg -n 'sampled_frames|connection_epoch|probe_replay|retained_connection' crates/pm-marketdata/src/ws`<br>`cargo test --offline -p pm-marketdata --test ws_client in_memory_transport_records_v1_jsonl_payload_and_segmented_latency -- --exact` |
| **MD-RECOVERY-03-disconnect-marks-dirty-until-verified-rebase**<br>断线恢复没有 dirty/resync/verified barrier | **已覆盖** | `crates/pm-marketdata/tests/ws_client.rs`：`disconnect_marks_all_affected_books_dirty_and_queues_resync`；`crates/pm-marketdata/tests/resync_worker.rs`：T1.3c 的 `ws_increment_during_inflight_resync_is_buffered_and_replayed`、`incomplete_replay_batch_hands_off_pending_without_false_mismatch`、`failed_higher_snapshot_raises_the_retry_floor`、`equal_timestamp_old_snapshot_retries_until_hash_matches`，T1.3d 的 `ws_snapshot_and_verified_delta_supersede_inflight_rest_response`、`pending_ws_batch_supersedes_inflight_rest_without_being_dirtied`、`new_fault_supersedes_inflight_rest_and_retries_from_current_fence`、`ws_recovery_makes_inflight_rest_error_obsolete_without_exhaustion`、`pending_ws_batch_makes_inflight_mapping_failure_obsolete`；`crates/pm-orderbook/src/lib.rs`：`tests::resync_epoch_rejects_older_snapshot`、`tests::resync_equal_timestamp_hash_cutoff_replays_only_later_batches`、`tests::pending_handoff_preserves_hash_proof_when_marked_dirty`、`tests::failed_replay_is_transactional_and_preserves_the_full_recovery_queue`、`tests::resync_cutoff_never_hides_out_of_order_depth_arrivals`、`tests::resync_buffer_overflow_fails_closed_and_keeps_latest_watermark`、`tests::tick_size_recovery_requires_verified_metadata_without_advancing_depth_time`、`tests::strictly_newer_verified_snapshot_can_supersede_tick_fence_value`、`tests::websocket_snapshot_without_tick_metadata_cannot_bypass_recovery_fence`；`crates/pm-marketdata/tests/redis_materialized_view.rs`：`verified_snapshot_is_written_only_while_book_is_synced`、`protocol_dirty_transition_updates_top_sync_state_and_reason`、`tick_size_recovery_fence_publishes_fail_closed_top_without_snapshot` | 断线立即标 Dirty 并逐 asset 排队；Dirty/Resyncing 期间完整 WS depth/LTP event 进入每资产 1,024 上限队列，tick metadata 另用常数空间 timestamp/value fence。REST/WS snapshot 先验 hash，再证明 tick fence，并以 `(timestamp, full-summary hash)` 定位同毫秒 queue cutoff 后按接收序 replay；旧 REST completion（含 transport/decode/mapping failure）遇到更先进的 Synced/Pending 状态只能 obsolete handoff，遇到新 Dirty fault 必须按当前 fence 重试。重复旧 snapshot、不可比较/逆序 timestamp 或无法证明的 depth/tick cutoff 均保持 fail-closed。snapshot + replay 在 candidate clone 上事务执行，失败不污染 live book；未闭合尾批保持 Pending。失败/overflow/retry floor 单调，只有 verified snapshot + metadata proof + replay 最终 Synced 才发布 verified snapshot。 | `cargo test --offline -p pm-marketdata --test ws_client disconnect_marks_all_affected_books_dirty_and_queues_resync -- --exact`<br>`cargo test --offline -p pm-marketdata --test resync_worker ws_snapshot_and_verified_delta_supersede_inflight_rest_response -- --exact`<br>`cargo test --offline -p pm-marketdata --test resync_worker ws_recovery_makes_inflight_rest_error_obsolete_without_exhaustion -- --exact`<br>`cargo test --offline -p pm-marketdata --test resync_worker pending_ws_batch_makes_inflight_mapping_failure_obsolete -- --exact`<br>`cargo test --offline -p pm-marketdata --test resync_worker new_fault_supersedes_inflight_rest_and_retries_from_current_fence -- --exact`<br>`cargo test --offline -p pm-orderbook --lib tests::tick_size_recovery_requires_verified_metadata_without_advancing_depth_time -- --exact`<br>`cargo test --offline -p pm-marketdata --test redis_materialized_view tick_size_recovery_fence_publishes_fail_closed_top_without_snapshot -- --exact` |
| **MD-GATE-04-stale-or-unhealthy-event-cannot-signal**<br>stale/recovering event 可进入交易 signal | **架构性消除** | 四个 workspace crate 中没有 signal producer、strategy、executor、order client 或交易 signal schema；MarketData 的最外层产品输出是带 `sync_state` 的 Redis materialized view。当前可验证边界已由 `verified_snapshot_is_written_only_while_book_is_synced`、`protocol_dirty_transition_updates_top_sync_state_and_reason` 以及 `pm-orderbook` 的 `tests::stale_increment_is_rejected_and_marks_dirty` 覆盖。 | stale event 先被 orderbook 拒绝并 dirty；Dirty/Resyncing top 明示不可用且不附 verified snapshot。由于不存在“crossing → signal”入口，事故要求中的“前者零 signal、后者恰好一个带 age/hash/epoch/health 的 signal”在当前架构不可构造，也不会出现恢复中间态对交易可见的路径。未来若引入交易 signal crate，该 case 必须在该 crate 恢复为直接自动化测试。 | `! rg -n 'TradingSignal|trade_signal|place_order|OrderClient' crates --glob '*.rs'`<br>`cargo test --offline -p pm-orderbook --lib tests::stale_increment_is_rejected_and_marks_dirty -- --exact`<br>`cargo test --offline -p pm-marketdata --test redis_materialized_view protocol_dirty_transition_updates_top_sync_state_and_reason -- --exact` |
| **MD-REPLAY-05-multi-connection-replay-is-idempotent-and-ordered**<br>多候选 replay 的重复、同毫秒乱序、旧 epoch 与 gap | **架构性消除** | live client 不建立或合并多条 candidate connection，也不把前一连接的 sampled frames handoff 到新连接；断线边界直接 dirty 并转入 REST verified rebase。离线 `OrderBookReplayer` 只按单一 JSONL 物理行序消费。相邻不变量已有 `crates/pm-orderbook/tests/replay.rs` 的 `dropped_increment_triggers_hash_mismatch_and_dirty`、`rest_snapshot_recovers_dirty_through_resyncing_to_synced`、`replaying_identical_input_twice_is_deterministic`，以及 WS raw-recording 测试覆盖。 | 旧系统“把三条连接的帧 merge/replay 到同一个 live book”没有实现入口，因此旧 epoch、跨连接重复和 merge 排序均不可达。单流漏帧会因 hash mismatch dirty；同一 raw JSONL 两次独立回放产生完全相同的 apply/reject/transition/final snapshot 报告；恢复只接受 verified REST snapshot。 | `! rg -n 'sampled_frames|connection_epoch|probe_replay|candidate_connection' crates/pm-marketdata/src/ws`<br>`cargo test --offline -p pm-orderbook --test replay dropped_increment_triggers_hash_mismatch_and_dirty -- --exact`<br>`cargo test --offline -p pm-orderbook --test replay replaying_identical_input_twice_is_deterministic -- --exact` |
| **EX-ERROR-06-stage-taxonomy-retry-and-idempotency**<br>client `Err` 被压成同一 outcome，且失败前长期 claim once | **架构性消除** | workspace 没有 executor crate、order-client trait、下单 API、attempt record 或 idempotency claim。事故中的这些实现只存在于 `reference/polymarket-executor/`，该目录不是 Cargo workspace member，也不进入当前产品构建。 | 当前产品无法执行 token parse/build/sign/HTTP post、无法 claim order idempotency key，也无法产生 execution attempt，因此旧 executor 的错误阶段归并和 14 天 claim 占用路径不可复现。若 executor 作为产品 crate 回归，必须在其任务中重新启用本 case，而不是在 MarketData crate 虚构 mock。 | `cargo metadata --offline --no-deps --format-version 1`（workspace members 仅四个 `pm-*` crate）<br>`! rg -n 'error_stage|retry_count|correlation_id|idempotency' crates --glob '*.rs'` |
| **EX-RESULT-07-response-success-is-not-called-posted**<br>`Ok(success=false)` 被误记为 `posted` | **架构性消除** | 与 EX-ERROR-06 相同，当前 workspace 没有 `place_order` response、`AttemptRecord`、order journal 或 `posted` outcome 分类；旧分类器只在非 workspace 的 `reference/polymarket-executor/` 中。 | 当前产品无法产生 `Ok(success=true)`、`Ok(success=false)` 或 order-client `Err` 三种执行结果，也不存在把它们错误折叠为 `posted` 的持久化路径。 | `cargo metadata --offline --no-deps --format-version 1`<br>`! rg -n 'remote_rejected|client_error|order_success|place_order|AttemptRecord' crates --glob '*.rs'` |
| **E2E-08-marketdata-rejection-and-execution-error-stay-distinct**<br>观察层混淆 MarketData gate rejection 与 execution error | **架构性消除** | 当前 workspace 只有 MarketData/orderbook/validator 边界，没有交易 signal、order client、execution attempt、共享交易 trace 或 root-cause category，因此无法在同一产品进程内形成这两类事件的因果链。MarketData 侧 fail-closed 已由 MD-RECOVERY-03/MD-GATE-04 所列现有测试固定；execution 侧不存在。 | unhealthy/stale 数据最多进入明确的 Dirty/Resyncing、reject disposition 与 validator 记录，不能调用不存在的 order client；也不会生成可与 MarketData rejection 混淆的 execution error。若未来增加 signal/executor，必须以共享 trace 的双分支测试重新打开本 case。 | `cargo metadata --offline --no-deps --format-version 1`<br>`! rg -n 'trace_id|root_cause_category|place_order|TradingSignal' crates --glob '*.rs'`<br>`cargo test --offline` |

## 新增测试判定

T1.3c/T1.3d 为 MD-RECOVERY-03 新增/强化了 recovery 自动化测试，覆盖 in-flight delta
replay、Pending handoff、retry floor、重复旧 snapshot、事务 rollback、LTP arrival order、
queue cutoff、逆序 timestamp、WS recovery 抢先于 REST response，以及 tick metadata
proof/fence。T1.3d 新增 12 个默认测试，inventory 从 149 增至 161。其余 7 项判定未变：
MD-SLO-01 已由既有测试直接闭环；另 6 项
缺少事故成立所必需的产品入口，继续按任务卡记录为架构性消除，不为不存在的
probe/signal/executor API 制造 mock 覆盖。T3.1b/T3.1c 分别为 validator 分类边界与双时钟
freshness 增加 5/11 个测试，只更新上述 inventory，不改变 8 项 incident case 的闭环判定。
