# `crates/pm-marketdata/src/ws/book_set.rs`

源码：[book_set.rs](../../../../../../crates/pm-marketdata/src/ws/book_set.rs)，基线 `c676e9e`。

## 职责与关联

管理 discovery condition 与 outcome asset 的一对多映射、每个 asset 的 `OrderBook`，并把原子 book 状态转换与 reference causal journal 绑定。`MarketWsProtocol` 在接收事件时调用，REST resync 和 Redis publisher 通过 `SharedBookSet` 访问同一份状态。这里没有网络 await；内嵌测试会使用临时磁盘 writer。

book 的变更、before/after 捕获、causal record 入队必须在同一写锁内；raw receipt 顺序不等于 book 锁顺序，故 lineage 分别维护 tail raw id 与 max raw id。证据不完整不等于公开账本必然 Dirty；例如 recording failure 可以只撤销 replay/proof 权限。

## 主要类型与约束

- `BookSetUpdate` 是排序后的 removed/added asset 差集；`BookSetError` 区分 asset 跨 condition 冲突、重复添加、缺失删除及过期 changed 版本。
- `BookSet` 的 books/markets 都用 `BTreeMap`；迭代稳定，订阅 diff 先验证候选全集再替换，不会把验证失败的候选安装到 live set。
- `SharedBookSet` 包装 `Arc<RwLock<BookSet>>`；中毒锁恢复内部值。锁只保护内存转换；REST 请求期间调用方必须释放写锁，不能持锁 await。
- `ReferenceEvidenceStore` 保存可选 journal、全局 causal sequence、global invalidation epoch、各资产 lineage、transport replay owner。未安装 journal 时不伪造证据。
- replay owner 是 `(Option<generation>, run_id, raw_gap_epoch)`；generation 为 `None` 表示可信流已断开、等待下一次成功初始订阅，而不是任意新流均可信。raw/journal writer 必须都存活。
- `RetiredReferenceAsset` 冻结删除之前的 book、lineage、全局 epoch 和 retirement checkpoint；保留活 journal 只为等待落盘并归档，不重新插入 live catalog。publisher ingress fence 还要求没有进行中的接收窗口。

## 函数逐项说明

### 证据、共享锁与构建

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `RetiredReferenceAsset::root_causal_seq` <!-- source-fn: root_causal_seq@37 --> | 37 | 冻结对象 → `Option<u64>` | 返回退休前 lineage 根序号；没有根时返回 None，不读取 live book。 |
| `RetiredReferenceAsset::fenced_reference_evidence` <!-- source-fn: fenced_reference_evidence@45 --> | 45 | fence 起始毫秒 → evidence | 以退休 accepted 边界截断 persisted causal seq，同时更新活 writer/raw checkpoint；只有 causal/raw 完整持久化、ingress 结束且 gap 未变才附 fence，不能借后续记录扩张退休根。 |
| `BookSetUpdate::is_empty` <!-- source-fn: is_empty@76 --> | 76 | diff → bool | removed 和 added 同时为空才为真；metadata 变化但 asset 不变仍可为空。 |
| `SharedBookSet::new` <!-- source-fn: new@150 --> | 150 | BookSet →共享句柄 | 创建 Arc 与同步 RwLock；克隆句柄共享而非复制 live book。 |
| `SharedBookSet::read` <!-- source-fn: read@157 --> | 157 | self → read guard | 获取同步读锁；中毒时取回 guard，仍保留之前状态，guard 生命周期决定锁占用。 |
| `SharedBookSet::write` <!-- source-fn: write@164 --> | 164 | self → write guard | 独占访问内存 book 与 evidence；同样容忍中毒，不替调用方恢复业务不变式。 |
| `From<BookSet> for SharedBookSet::from` <!-- source-fn: from@172 --> | 172 | BookSet → Self | 委托 new，便于所有权转换，不执行 I/O。 |
| `BookSet::new` <!-- source-fn: new@180 --> | 180 | 无 →空集合 | 初始化空 books/markets 与默认 evidence store，未安装 journal。 |
| `BookSet::from_markets` <!-- source-fn: from_markets@189 --> | 189 | market 迭代器 → Result | 按 condition 建图再验证 asset；重复 condition 在收集时覆盖，跨 condition asset 冲突返回错误，新 book 从 Resyncing 开始。 |
| `BookSet::from_subscriptions` <!-- source-fn: from_subscriptions@201 --> | 201 | SubscriptionSet → Result | 克隆最新 discovery market 集，复用 from_markets 的映射检查。 |
| `BookSet::from_market_map` <!-- source-fn: from_market_map@205 --> | 205 | market map、可选旧 books → Result | 遍历双方资产，发现重复 asset 立即返回 AssetCollision；仅在 asset 与 market 均匹配时保留旧 book，否则新建。返回对象 evidence 默认，diff 调用者另行转移。 |
| `BookSet::install_reference_journal` <!-- source-fn: install_reference_journal@238 --> | 238 | journal → () | 安装 run 身份并重置 causal seq/global epoch；各现存 asset 初始化为 awaiting_verified_ws_root。应在 live mutation 前安装，替换不是续接旧证明。 |
| `BookSet::reference_evidence` <!-- source-fn: reference_evidence@260 --> | 260 | asset → Option evidence | 在同一 book 访问期间克隆 lineage 与 journal checkpoint；缺 journal/lineage 返回 None，本接口不附 publisher ingress fence。 |
| `BookSet::can_extend_reference_ws_book` <!-- source-fn: can_extend_reference_ws_book@273 --> | 273 | asset、WS context、前后状态 → bool | 要求完整非零根、tail 精确等于 before、同 run/generation/gap，前后已验证且 recovery incarnation/revision 不变；允许普通 full book 继承 wire 未包含的元数据，但不能跨恢复根延伸。 |
| `BookSet::fenced_reference_evidence` <!-- source-fn: fenced_reference_evidence@300 --> | 300 | asset、锁前起始时间 → Option evidence | 两次读取 ingress seq 包围 lineage/checkpoint；只有两次一致且 started=completed 才加 fence。调用方须先采样时间再拿读锁，避免抢占窗口错误发布。 |
| `BookSet::reference_global_invalidation_epoch` <!-- source-fn: reference_global_invalidation_epoch@327 --> | 327 | self → u64 | 返回全局失效锁存值；publisher 可据此全量删除证明，而非等待闲置 asset 的下一条通知。 |
| `BookSet::reference_writers_healthy` <!-- source-fn: reference_writers_healthy@333 --> | 333 | self → Option bool | 有 journal 才返回判断；journal 与 raw writer 都存活才为 true，不代表 accepted 全部落盘。 |
| `BookSet::reference_raw_gap_epoch` <!-- source-fn: reference_raw_gap_epoch@340 --> | 340 | self → Option u64 | 提取 journal checkpoint 所含 raw gap epoch，供 publisher 安全门比较。 |
| `BookSet::reference_evidence_failure_notify` <!-- source-fn: reference_evidence_failure_notify@351 --> | 351 | self → Option Arc Notify | 克隆 journal 的失败通知，缺 journal 返回 None，供异步消费者被证据失败唤醒。 |
| `BookSet::record_reference_ws_mutation` <!-- source-fn: record_reference_ws_mutation@361 --> | 361 | asset、ReferenceTransition → () | 无 journal 则不处理；分配 causal seq 并非阻塞入队，队满/关闭使全部 lineage 不完整并提升 global epoch。VerifiedRoot 要求 raw run 匹配且 after 已验证；barrier 撤销单资产证明，其余转换必须兼容 run/generation/gap 且 before 等于旧 tail，quiet-finalize 可在同代无 raw context 延伸；更新 tail 与 max raw id，不按 raw id 排序 causal 链。 |
| `BookSet::record_reference_barrier` <!-- source-fn: record_reference_barrier@512 --> | 512 | asset/source/before/after/reason → () | 组装无 context 的 Barrier transition，委托统一入队及失效逻辑；不自行改变 book 状态。 |
| `BookSet::record_reference_barriers_for_all` <!-- source-fn: record_reference_barriers_for_all@536 --> | 536 | source/reason → () | 先提升全局 epoch，再对全部 book 捕获相同前后状态并写 barrier；这是生命周期证明边界，不是深度修改。 |
| `BookSet::invalidate_reference_lineage` <!-- source-fn: invalidate_reference_lineage@552 --> | 552 | asset/run/reason → () | 将该资产 descriptor 替换成 incomplete，清除可用根尾证明。 |
| `BookSet::bump_reference_global_invalidation_epoch` <!-- source-fn: bump_reference_global_invalidation_epoch@559 --> | 559 | self → () | 饱和递增全局 epoch，避免普通整数溢出 panic。 |

### 查询、连续性与订阅

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `BookSet::len` <!-- source-fn: len@568 --> | 568 | self → usize | 返回资产 book 数，不是 condition 数。 |
| `BookSet::is_empty` <!-- source-fn: is_empty@574 --> | 574 | self → bool | 检查 books 是否为空，供客户端决定是否需要连接。 |
| `BookSet::get` <!-- source-fn: get@580 --> | 580 | asset → Option &OrderBook | 只查当前映射，未订阅资产返回 None。 |
| `BookSet::get_mut` <!-- source-fn: get_mut@585 --> | 585 | asset → Option &mut OrderBook | 提供直接可变 book 引用；调用方若绕过 journal 改状态，后续 tail 校验会使证明不完整。 |
| `BookSet::iter` <!-- source-fn: iter@590 --> | 590 | self →有序迭代器 | 将 String key 暴露为 &str，按 asset 字典序借用 book。 |
| `BookSet::iter_mut` <!-- source-fn: iter_mut@597 --> | 597 | self →可变有序迭代器 | 按相同顺序提供可变 book，受 self 可变借用约束。 |
| `BookSet::markets` <!-- source-fn: markets@605 --> | 605 | self → &market map | 返回 condition 级 discovery 元数据，不复制或发起发现。 |
| `BookSet::asset_ids` <!-- source-fn: asset_ids@611 --> | 611 | self → Vec String | 克隆 BTreeMap keys，结果排序且唯一，用于稳定订阅。 |
| `BookSet::assets_for_market` <!-- source-fn: assets_for_market@617 --> | 617 | condition → Vec String | 从 market 元数据取得其 asset_ids；不存在返回空，不遍历推测归属。 |
| `BookSet::mark_all_dirty` <!-- source-fn: mark_all_dirty@625 --> | 625 | DirtyReason →受影响资产 | 对每个 book 调 mark_dirty；不额外写 reference barrier 或撤销 replay proof，不能代替连续性 gap 接口。 |
| `BookSet::current_raw_stream` <!-- source-fn: current_raw_stream@634 --> | 634 | self → Option(run,gap) | 仅在 journal 和 raw writer 存活时返回当前 stream 身份。 |
| `BookSet::invalidate_transport_gap_replay` <!-- source-fn: invalidate_transport_gap_replay@640 --> | 640 | self → () | 仅对具有 transport-gap replay 的 book 撤销 resync replay proof，不直接把健康 book 改成 Dirty。 |
| `BookSet::subscribe_transport_replay` <!-- source-fn: subscribe_transport_replay@650 --> | 650 | 成功订阅 generation → () | 比较旧 owner（断开等待或同代）及 run/gap，不兼容先撤销有限 gap proof，再登记当前成功订阅；不能由仅 connect 成功调用。 |
| `BookSet::validate_transport_replay_stream` <!-- source-fn: validate_transport_replay_stream@667 --> | 667 | generation → bool | 要求 owner=该代且当前 raw stream 一致；失败即撤销旧 replay proof，REST 提交前可用来捕获 I/O 期间 gap。 |
| `BookSet::validate_transport_replay_frame` <!-- source-fn: validate_transport_replay_frame@682 --> | 682 | 可选代、receipt → () | 同时要求订阅归属有效、receipt 非零且 run/gap 匹配；缺证据也 fail-closed，不让帧继续提供旧 gap 的恢复证明。 |
| `BookSet::mark_transport_disconnected_with_reference` <!-- source-fn: mark_transport_disconnected_with_reference@705 --> | 705 | 旧 generation →资产列表 | 可信 stream 时冻结旧 frontier/清队列并保留有限 gap 权限，owner 置 None 等重订阅；不可信则先硬撤销 proof。所有 book 标断连、全局 epoch 递增并记录 main_ws_disconnected barrier。 |
| `BookSet::mark_all_dirty_after_continuity_gap` <!-- source-fn: mark_all_dirty_after_continuity_gap@752 --> | 752 | reason →资产列表 | 全部撤销 replay proof，保留 verified floor 地标 dirty；不记录 journal，with_reference 版本负责证据。 |
| `BookSet::mark_all_dirty_after_continuity_gap_with_reference` <!-- source-fn: mark_all_dirty_after_continuity_gap_with_reference@763 --> | 763 | reason/source/barrier →资产列表 | 捕获前态、执行全局 gap 变更并在非空时提升全局 epoch；为每个映射资产写前后 barrier。 |
| `BookSet::mark_assets_dirty` <!-- source-fn: mark_assets_dirty@791 --> | 791 | asset 迭代器/reason →资产列表 | 仅 dirty 已映射资产，BTreeSet 去重排序返回；未知 id 忽略，不生成 journal。 |
| `BookSet::mark_assets_dirty_after_continuity_gap` <!-- source-fn: mark_assets_dirty_after_continuity_gap@808 --> | 808 | asset 集/reason →资产列表 | 对子集撤销 replay proof 并保留 verified floor 地 dirty；去重返回，不伤及未指向 sibling。 |
| `BookSet::mark_assets_dirty_after_continuity_gap_with_reference` <!-- source-fn: mark_assets_dirty_after_continuity_gap_with_reference@830 --> | 830 | 子集/reason/source/barrier →资产列表 | 先克隆输入并捕获 mapped before，再变更与记录逐资产 barrier；区别于全局版本，不主动提升全局 epoch。 |
| `BookSet::apply_subscription_diff` <!-- source-fn: apply_subscription_diff@870 --> | 870 | SubscriptionDiff → Result update | 调用带退休证据版本但丢弃 archive 返回值，保留原有简化 API。 |
| `BookSet::apply_subscription_diff_with_retired_evidence` <!-- source-fn: apply_subscription_diff_with_retired_evidence@880 --> | 880 | diff → Result(update,retired map) | 验证 removed/changed/added 与 asset 唯一性，候选构建成功后冻结 removed 原始权限，dirty 并记录 asset_retired barrier；把 journal/seq/epoch/owner 与保留资产 lineage 转移到候选，新资产 incomplete，最终 swap 安装。任何显式验证错误都在 live mutation 前返回。 |

### 内嵌测试

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `transport_replay_tests::finite_gap_queue_requires_subscribed_generation_and_unchanged_raw_stream` <!-- source-fn: finite_gap_queue_requires_subscribed_generation_and_unchanged_raw_stream@1031 --> | 1031 | Tokio 测试 → () | 在临时目录创建 raw/journal 并读 transport-gap fixture，覆盖有效流、connect/初订阅失败后重试、错代、未订阅、缺 receipt、错 run/gap、recording failure、未公告换代及 REST 提交前 raw gap。只有合法归属允许旧快照加 delta 恢复；断言失效会改变 recovery token、后续 disconnect 不能复活硬失败，同时纯 recording proof 撤销不改变健康 book；关闭 writer 后清目录，失败断言/unwrap 会 panic。 |

## 阅读与验证提示

与同目录 `protocol.rs` 的 on_connected/on_disconnected/handle_book 配合理解：新代 first dump 权限与 transport 有限 gap replay 是不同的授权域。`crates/pm-marketdata/src/reference_evidence.rs` 定义 journal、raw checkpoint 和 fence；`resync.rs` 使用共享 book 与 connection gate 做恢复提交，publisher 的归档只能消费冻结权限。

可用本地命令：`cargo test -p pm-marketdata transport_replay_tests`、`cargo test -p pm-marketdata --test ws_client`。本次文档只核对静态覆盖与链接，不运行这些测试。同步锁容忍中毒并不证明 panic 后状态天然正确；writer accepted checkpoint 也不能直接冒充已完成的持久化证明。
