# `crates/pm-marketdata/tests/target_refresh.rs`

源码：[target_refresh.rs](../../../../../crates/pm-marketdata/tests/target_refresh.rs)，基线 `c676e9e`。

## 职责与关联

隔离单资产恢复的集成测试：通过真实协议/订单簿与可注入 `TargetSnapshotClient` 模拟快照获取，验证恢复范围、时间/谱系/令牌安全、冷却、single-flight、generation 切换及 ingress fence。测试不连接生产 WS 或 Redis。

## 主要类型与约束

- `BookEvidence` 保存状态、时间、计算哈希、买卖深度，用于证明拒绝恢复没有破坏既有证据；`MockResponses` 按资产存储 FIFO 响应。
- `MockTargetClient` 的响应 map 用同步 Mutex、调用次数用 AtomicUsize；`BlockingTargetClient` 用 Notify 精确控制请求开始/返回时机，制造提交前状态变化。
- 快照用真实 summary hash 算法生成，不靠随意的 hash 字符串冒充完整簿。测试 worker 常用零间距/零冷却和 1s deadline；显式冷却测试保留 60s，两个测试使用暂停 Tokio 时钟推进时间。
- 所有测试无参数、返回 `()`，断言、解析、锁或任务失败通常经 expect/unwrap 引发 panic。仅 ingress fence 测试在 OS 临时目录写 raw/index JSONL，并于结束删除，未使用仓库录制数据。

## 函数逐项说明

### 数据及 mock helper

| 函数 | 行号 | 输入 → 输出 | 具体行为与失败 |
|---|---:|---|---|
| `price` <!-- source-fn: price@22 --> | 22 | 文本 → Price | 调用严格价格解析，测试常量非法时 expect panic。 |
| `size` <!-- source-fn: size@26 --> | 26 | 文本 → Size | 调用数量解析，非法测试值 panic。 |
| `level` <!-- source-fn: level@30 --> | 30 | 价格/数量文本 → BookLevel | 组合前两个解析 helper，保持定点类型而非浮点。 |
| `market` <!-- source-fn: market@37 --> | 37 | 索引 → DiscoveredMarket | 生成 market-i、yes/no 资产、加密 slug 与精度，订单可接受，无 end_time。 |
| `signed_snapshot` <!-- source-fn: signed_snapshot@56 --> | 56 | market、asset、时间、bid size → REST 簿 | 委托 `signed_snapshot_at`，固定 bid price 为 0.3。 |
| `signed_snapshot_at` <!-- source-fn: signed_snapshot_at@65 --> | 65 | 身份、时间、买价/量 → 带 hash REST 簿 | 构造单买单卖、精度/最小量/成交价，调用真实 summary hash；无法生成哈希时 panic。 |
| `websocket_snapshot` <!-- source-fn: websocket_snapshot@88 --> | 88 | REST 簿引用 → BookEvent | 复制身份、深度、时间、hash 和验证所需可选元数据，构造 WS 全量事件。 |
| `protocol_with_snapshots` <!-- source-fn: protocol_with_snapshots@103 --> | 103 | REST 快照列表 → MarketWsProtocol | 从 market 数字后缀去重构建市场集合，模拟连接/订阅成功，逐个送 WS Book 并断言 verified；身份格式或初始验证错误 panic。 |
| `initial_snapshots` <!-- source-fn: initial_snapshots@141 --> | 141 | 市场数、时间 → 快照列表 | 每市场生成 yes/no 两本、初始 bid size 100 的签名簿。 |
| `persistent_mismatch_request` <!-- source-fn: persistent_mismatch_request@153 --> | 153 | 协议、冲突 REST 簿 → 请求 | 读取本地验证时间/hash，将簿标成持续 REST 分歧并取 recovery token；请求 floor 为原验证根，带当前连接 generation。标记失败会断言 panic。 |
| `snapshot_rollback_request` <!-- source-fn: snapshot_rollback_request@197 --> | 197 | 协议、旧 REST、观察水位 → 请求 | 标脏并注入更高水位增量，开始 resync，断言旧 REST 被 SnapshotRollback 拒绝；以观察水位作 floor，附三轮/15s 回滚停滞原因和当前 token。 |
| `book_evidence` <!-- source-fn: book_evidence@264 --> | 264 | 协议、asset → BookEvidence | 从本地簿复制状态、时间、哈希与完整深度，资产不存在或无法哈希时 panic。 |
| `MockTargetClient::with_responses` <!-- source-fn: with_responses@286 --> | 286 | 资产/结果迭代器 → mock | 按资产将响应推入 VecDeque，初始调用数为零。 |
| `MockTargetClient::call_count` <!-- source-fn: call_count@299 --> | 299 | mock 引用 → usize | SeqCst 读取共享调用计数，供测试证明未启动多余连接。 |
| `MockTargetClient::fetch_snapshot` <!-- source-fn: fetch_snapshot@305 --> | 305 | asset、忽略的 market → boxed Future | 增调用数并从对应队列弹首个结果；缺响应返回注入 Transport 错误，锁中毒 panic，不执行真实 IO。 |
| `BlockingTargetClient::fetch_snapshot` <!-- source-fn: fetch_snapshot@616 --> | 616 | 忽略的身份参数 → boxed Future | 增计数、通知 started，再等 release 返回固定快照；用于可重复地控制 fetch 与状态变更的交错。 |

### 异步测试

| 函数 | 行号 | 行为与断言 |
|---|---:|---|
| `isolated_equal_timestamp_refresh_recovers_only_target_without_main_ws_churn` <!-- source-fn: isolated_equal_timestamp_refresh_recovers_only_target_without_main_ws_churn@327 --> | 327 | 同时间的新全量簿成功修复一个 yes 资产；其余三资产证据、主连接会话与协议计数全不变，成功指标准确且只调用一次客户端。 |
| `incident_older_self_valid_snapshots_preserve_verified_depth_and_stay_dirty` <!-- source-fn: incident_older_self_valid_snapshots_preserve_verified_depth_and_stay_dirty@387 --> | 387 | 两个自洽但更旧的簿不能覆盖新验证状态，保留原深度与 Dirty 状态；两次 fetch 均归为 stale，不改变主连接。 |
| `rollback_stall_refresh_recovers_only_snapshot_covering_observed_watermark` <!-- source-fn: rollback_stall_refresh_recovers_only_snapshot_covering_observed_watermark@460 --> | 460 | 两个回滚停滞请求中，时间 1023 覆盖水位的恢复，1022 旧簿拒绝；peer 状态、主 WS 会话及计数不变，成功/stale 各一。 |
| `isolated_session_still_rejects_known_strict_prior_lineage` <!-- source-fn: isolated_session_still_rejects_known_strict_prior_lineage@530 --> | 530 | 建立同时间 110→120 的已验证 WS 哈希链，随后返回 prior 状态；即使时间满足 floor 也必须拒绝并保持原证据。 |
| `isolated_request_holds_raw_ingress_fence_through_commit` <!-- source-fn: isolated_request_holds_raw_ingress_fence_through_commit@631 --> | 631 | 临时创建 recorder，在阻塞 fetch 中看到 started=1/completed=0，放行成功提交后 completed=1；关闭 writer 并删除临时 raw/index 文件。 |
| `live_buffer_mutation_during_fetch_rejects_stale_snapshot_without_losing_evidence` <!-- source-fn: live_buffer_mutation_during_fetch_rejects_stale_snapshot_without_losing_evidence@693 --> | 693 | fetch 期间注入 live delta 改 recovery token、增加 buffer；返回快照因 token 过期拒绝，保留一条缓冲、旧验证深度及 Dirty 状态。 |
| `dirty_to_resyncing_transition_during_fetch_preserves_authority_token` <!-- source-fn: dirty_to_resyncing_transition_during_fetch_preserves_authority_token@764 --> | 764 | fetch 中仅 begin_resync 不改变权威 token；放行后仍可成功恢复，避免把纯恢复状态转换误当新证据。 |
| `duplicate_same_asset_request_is_single_flight` <!-- source-fn: duplicate_same_asset_request_is_single_flight@809 --> | 809 | 排两份完全相同请求并阻塞首个，断言只 fetch 一次、成功一次、重复 stale 一次。 |
| `same_generation_non_duplicate_cannot_bypass_asset_cooldown` <!-- source-fn: same_generation_non_duplicate_cannot_bypass_asset_cooldown@848 --> | 848 | 同 generation 请求即使更改 cause 的 REST hash，也不能绕过活跃 single-flight/冷却；只一次 fetch，旧快照与第二请求分别 stale。 |
| `active_old_generation_defers_current_generation_request_without_cooldown_delay` <!-- source-fn: active_old_generation_defers_current_generation_request_without_cooldown_delay@904 --> | 904 | 旧请求活跃时模拟主 WS 换代，再发新 generation；新请求延后，旧结果 stale，随后无需旧代 60s 冷却即执行新请求并成功，总共两次 fetch。 |
| `stale_snapshot_can_retry_after_same_generation_cooldown` <!-- source-fn: stale_snapshot_can_retry_after_same_generation_cooldown@960 --> | 960 | 暂停时钟：旧快照首次 stale、冷却内重复也 stale且不 fetch；推进 60s 后相同请求可获取新快照成功，累计三请求两 fetch。 |
| `new_generation_bypasses_previous_generation_cooldown` <!-- source-fn: new_generation_bypasses_previous_generation_cooldown@1038 --> | 1038 | 暂停时钟，首个旧结果 stale 后换代，不推进 60s 即允许当前 generation 请求成功；冷却作用域不是永久按资产封锁。 |
| `stale_generation_and_retired_asset_are_rejected_before_transport` <!-- source-fn: stale_generation_and_retired_asset_are_rejected_before_transport@1100 --> | 1100 | 一份旧 generation 请求与一份已退订资产请求均被 preflight 拒绝，客户端调用数零、stale 指标为二。 |
| `isolated_transport_failure_keeps_target_dirty_and_is_attributed` <!-- source-fn: isolated_transport_failure_keeps_target_dirty_and_is_attributed@1149 --> | 1149 | 注入 Transport 错误，delivery_failed 归因持续 REST 分歧；不算 stale/成功，目标完整证据和 Dirty 原因保留。 |

## 阅读与验证提示

本地命令 `cargo test -p pm-marketdata --test target_refresh`。重点对照生产 `src/target_refresh.rs` 的两次 token 检查及订单簿完整快照验证。这些 mock 测试不覆盖生产网络协议、真实 Deadline/64-message 预算、Redis 发布或完整进程停机；无在线调用证明。
