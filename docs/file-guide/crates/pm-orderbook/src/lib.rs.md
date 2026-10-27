# `crates/pm-orderbook/src/lib.rs`

源码：[crates/pm-orderbook/src/lib.rs](../../../../../crates/pm-orderbook/src/lib.rs)。基线：`c676e9ed2206d6aa315b78fce7623ed139521f43`（`c676e9e`）。

## 职责与关联

本文件实现单个 outcome asset 的内存聚合订单簿及其完整性状态机：接收完整 REST/WS snapshot、WS 深度增量、tick-size 与 last-trade 通知，保留固定点数值和 wire 拼写，计算官方 summary hash，决定哪些盘口可以用于 fail-closed 读取。这里没有网络请求、数据库或文件写入；时钟读取用于状态持续时间及短期证明期限。`tests` 是内嵌单元测试，不是线上事件入口。

- 数据定义来自 [pm-core/types/events.rs](../../../../../crates/pm-core/src/types/events.rs)、[rest.rs](../../../../../crates/pm-core/src/types/rest.rs)、[price.rs](../../../../../crates/pm-core/src/types/price.rs)。`BookSnapshot` 适配 REST `OrderBookResponse` 与 WS `BookEvent`，不会凭空补造未知的 hash 元数据。
- [replay.rs](../../../../../crates/pm-orderbook/src/replay.rs) 是本 crate 导出的回放模块；其恢复路径调用 `begin_resync` / `complete_resync`，语义等价检查还依赖本文件的隐藏事件状态，而不只是当前 hash。
- 上层 [pm-marketdata/ws/book_set.rs](../../../../../crates/pm-marketdata/src/ws/book_set.rs) 管理多资产 book 与会话边界。[target_refresh.rs](../../../../../crates/pm-marketdata/src/target_refresh.rs) 在异步抓取前后核对连接 generation、目标映射、恢复 token 和时间 floor，再使用 `complete_ws_session_snapshot` 提交隔离订阅的完整簿。[reference_evidence.rs](../../../../../crates/pm-marketdata/src/reference_evidence.rs) 捕获恢复证据及 token；本文件本身不持有跨线程锁，也不执行 CAS 原子指令。

### 事件与安全读取的主线

1. 空簿默认 `Resyncing { epoch: "" }`，初始 token 为 `(1,0)`。完整快照安装后必须通过 hash；无 floor 的初始快照可保留 opaque timestamp 作为诊断根，但之后同样的 opaque 字符串也不能证明时间覆盖。
2. 正常增量只修改匹配 market/asset 的档位；同一帧所有匹配条目必须给出一致非空 hash。一次就吻合则 `Synced`；否则先进入正常 `Pending`，不立即把同批碎片当丢包。同 timestamp 但不同 final hash 也构成批边界。显式 flush 或边界负责最终校验；缺 hash、元数据不足、过时事件及最终不匹配分别走明确失败路径。
3. `Pending` 不是可交易状态，即使其全部碎片已经到齐也需结算。严格更新且自证成功的 live successor 可在副本中越过无法验证的旧 Pending，但必须没有恢复证据/fence；不改旧 timestamp 来伪造证明，也不对恢复 replay 开放此例外。
4. `Dirty` 保留可观察的盘口，但 `verified_view` 拒绝。重复 mark 保留首个 reason 与起点；期间深度/成交整帧按到达顺序入有界队列，并修订恢复证据。`begin_resync` 仅允许从 Dirty 进入，epoch 不会抹除既有较高或不可比边界。
5. `complete_resync` 在 clone 上安装、自证、确定 cutoff、回放。旧快照仅在完整且未失效队列能恢复到明确最新 `(timestamp,hash)` 时例外通过，且必须结算到 Synced；普通 replay 尾批可以是 Pending。失败不泄漏候选档位/元数据，原簿吸收计数和更严格 fence，并保留完整队列。
6. 断连的有限例外由 `mark_transport_disconnected` 显式建立：清掉旧会话队列/lineage，固定 gap 前沿；使用旧于当前 resync epoch 的 seed 时，seed 必须严格晚于 gap floor，后续队列连续且能证明目标。硬失效、乱序、溢出或 tick fence 不会被再次断连降级为可 replay。
7. 新 WS 会话的自证完整簿可建立新连续性根，因而可裁决同 timestamp 不同 hash；普通 REST 恢复不能借此绕过已验证 floor。两条路径仍不允许时间倒退或不可比边界。

## 主要类型与约束

| 类型/字段组 | 含义与约束 |
| --- | --- |
| `Price`、`Size`、`BookLevel` | 来自 pm-core，使用 `u64`、比例 `1_000_000` 的固定点，不使用浮点。Price 为 `[0,1]`；数量零删除档位。数值相同的键在 `set_level` 中先移除再插入，以换成最新 wire 拼写。 |
| `bids/asks: BTreeMap<Price,Size>` | 按数值升序存储；深度读取买侧逆序、卖侧正序。hash 另用 `bid_hash_order/ask_hash_order` 保留最近快照推断的方向，不能把深度读取顺序直接当 hash 顺序。单档/等价价格无法推断时沿用同品种旧方向，否则买降卖升。 |
| `BookSnapshot` | 只读共同接口，借用字符串/档位，复制可选元数据。REST 的 hash/min size/tick/neg-risk 可返回 Some，但空 hash 仍会在校验时视作缺失；last trade 仍可未知。 |
| `HashPayload`、`BookHashError` | 紧凑 JSON 的固定字段序为 market、asset_id、timestamp、hash（强制空串）、bids、asks、min_order_size、tick_size、neg_risk、last_trade_price；再 SHA-1 转小写 hex。保留数字字符串与数组顺序。缺必要字段是 `MissingField`，序列化失败是 `Serialization`。这是协议一致性校验，不是数字签名。 |
| `LastTradePrice` 与候选集合 | `Some(Empty)` 是已观察的 `""`，能参与 hash；`None` 是未知。事件价格及其二元互补价形成 summary 候选（规范整数拼写，小数至少补足三位，所需更高精度保留），允许同 market 兄弟资产提供候选，但只由匹配的完整 hash 授权提交。数值等价不代表 wire 等价。 |
| `SyncState` / `SyncStateKind` | Synced 持最近已验证 hash；Pending 持批 timestamp/final hash/最近更新 Instant；Dirty 持首个 reason/since；Resyncing 持 epoch。只有 Synced 能创建 `VerifiedBookView`。 |
| `ApplyOutcome` / `ApplyRejection` | Ignored（非目标）、Applied（条目数与是否验证）、Rejected（修改档位前拒绝）。恢复时 Rejected/NotSynced 仍可能入队、推进 fence、修改 token；不是完全无副作用。快照安装失败也可能返回 Applied/false，必须看状态。 |
| `BatchFinalizeOutcome` / `TransitionError` | 批结算分 NoPending、Verified、Failed；显式状态转换错误与事件完整性失败分开。`complete_resync` 的 `Ok` 不代表已同步。 |
| `DirtyReason` | 包括 HashMismatch、StaleEvent、Disconnected、SnapshotRollback、ExternalMark、PersistentRestMismatch、MissingHash、HashUnavailable、ConflictingHashes、ResyncBufferOverflow、AmbiguousResyncCutoff、UncoveredResyncTickSize；原因保留相关 hash、时间和期望值供定位。 |
| `BufferedResyncEvent`、恢复 floor | 队列混存完整 `PriceChangeEvent` 和 `LastTradePriceEvent`，容量 `RESYNC_DELTA_BUFFER_CAPACITY=1024` 是两类事件合计；对外 delta count 仅统计深度帧。成交时间不是深度 watermark。溢出清掉深度连续性证明、保留最新成交通知，并要求后续自证快照覆盖更高 floor。 |
| `ResyncTickSizeFence` | 保存最新有序 tick 通知的 timestamp、expected、order_ambiguous。等时快照必须 wire 相等；严格较新快照可覆盖不同值；曾出现不可比顺序则不能以普通覆盖规则放行。tick 不推进深度 timestamp。 |
| `RecoveryToken` | `incarnation` 标识安全态进入新的不安全周期，`revision` 标识周期内队列/floor/元数据/失效/完成变化；revision 溢出时递增 incarnation 并归零，incarnation 使用 wrapping。仅 begin_resync 且证据不变时 token 不变。异步调用者必须比较抓取前后的完整值；token 不是持久全局 ID。 |
| `ProvisionalWsPrefix*` | 实时 Pending 期间计算的候选前缀，尚无权限证明 REST 较旧。只有批 final hash 成功、最后选定的 last-trade wire 值一致且未过期，才可提升。到达时起算 TTL，不能从 flush/replay 时重新计时。 |
| `VerifiedWsHashEntry` / lineage | 当前会话、当前 timestamp、按到达顺序保留，容量 `VERIFIED_WS_HASH_CHAIN_CAPACITY=64`。无期限字段是强证明；两个期限字段都存在且间隔恰为 `INTRA_BATCH_PREFIX_PROOF_TTL_MS=5000` 才是合法衍生证明，生效区间 `[created,until)`。相邻重复不延长旧 TTL，强证明能升级衍生证明。快照来源清链，已验证 equal-cutoff WS 证据可重新锚定；断连/硬失效清链，恢复回放不得铸造新前缀 TTL。 |
| `OrderBookCounters` | 记录 hash 成功/失败、拒绝、未验证、Pending 事件及显式 flush 次数；是内存单调计数，非自动导出指标。语义 replay 比较排除计数和 CAS token，但包括 timestamp fence、候选与证明队列。 |
| 时间规则 | `compare_timestamps` 仅比较同域纯数字 `u128` 或合法 Gregorian UTC ISO `YYYY-MM-DDTHH:MM:SS[.digits]Z`；不猜数字与 ISO 对应，不收 offset/leap second/非法日期，不截断小数。比较可等价，原串仍参与 hash。 |

## 函数逐项说明

以下覆盖 **232 个具名函数声明**，包括 trait 声明、同名实现、const 方法、私有 helper 与全部内嵌测试。行号是基线源码的声明行，不是本文行号；`tests::` 函数除 helper 另述外均无参数、返回 `()`，断言失败会 panic，且只操作测试内存/编译期 fixture。

### 快照接口及其适配实现

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `BookSnapshot::asset_id` <!-- source-fn: asset_id@40 --> | 40 | `&self → &str` | 声明借用 outcome 资产标识的接口，供安装快照时确定目标，不转移字符串所有权。 |
| `BookSnapshot::market` <!-- source-fn: market@43 --> | 43 | `&self → &str` | 声明借用 condition/market 标识的接口，安装时与 asset 一起决定可否继承元数据。 |
| `BookSnapshot::timestamp` <!-- source-fn: timestamp@46 --> | 46 | `&self → &str` | 声明返回原始服务端时间串，既参与覆盖比较也原样参与 summary hash。 |
| `BookSnapshot::hash` <!-- source-fn: hash@49 --> | 49 | `&self → Option<&str>` | 声明可选服务端 hash；未知返回 None，调用者不得视为验证成功。 |
| `BookSnapshot::bids` <!-- source-fn: bids@52 --> | 52 | `&self → &[BookLevel]` | 声明按 wire 数组顺序借用买档；hash 方向推断依赖这个顺序。 |
| `BookSnapshot::asks` <!-- source-fn: asks@55 --> | 55 | `&self → &[BookLevel]` | 声明按 wire 数组顺序借用卖档，不承诺已经按深度排序。 |
| `BookSnapshot::min_order_size` <!-- source-fn: min_order_size@58 --> | 58 | `&self → Option<Size>` | 声明可选最小下单量；缺失时初始 book 无法构造完整 hash。 |
| `BookSnapshot::tick_size` <!-- source-fn: tick_size@61 --> | 61 | `&self → Option<Price>` | 声明可选价格步长；既是 hash 字段，也用于恢复 tick fence 检查。 |
| `BookSnapshot::neg_risk` <!-- source-fn: neg_risk@64 --> | 64 | `&self → Option<bool>` | 声明可选负风险标记，不把未知当 false。 |
| `BookSnapshot::last_trade_price` <!-- source-fn: last_trade_price@67 --> | 67 | `&self → Option<LastTradePrice>` | 声明原始 summary 成交价接口；显式 Empty 与 None 必须区分。 |
| `<BookEvent as BookSnapshot>::asset_id` <!-- source-fn: asset_id@71 --> | 71 | WS snapshot → `&str` | 直接借用 `asset_id` 字段，未验证字段内容。 |
| `<BookEvent as BookSnapshot>::market` <!-- source-fn: market@75 --> | 75 | WS snapshot → `&str` | 直接借用 market；没有分配或状态变化。 |
| `<BookEvent as BookSnapshot>::timestamp` <!-- source-fn: timestamp@79 --> | 79 | WS snapshot → `&str` | 原样返回 WS 时间，不在适配层格式化或归一化。 |
| `<BookEvent as BookSnapshot>::hash` <!-- source-fn: hash@83 --> | 83 | WS snapshot → `Option<&str>` | 以 `as_deref` 借用可选 hash，保留 None/空串差别供后续过滤。 |
| `<BookEvent as BookSnapshot>::bids` <!-- source-fn: bids@87 --> | 87 | WS snapshot → 买档切片 | 借用原始 bids 数组，保留接收顺序和数字 wire 表示。 |
| `<BookEvent as BookSnapshot>::asks` <!-- source-fn: asks@91 --> | 91 | WS snapshot → 卖档切片 | 借用原始 asks 数组，不重新排序。 |
| `<BookEvent as BookSnapshot>::min_order_size` <!-- source-fn: min_order_size@95 --> | 95 | WS snapshot → `Option<Size>` | 复制可选最小量，不对缺失值补默认值。 |
| `<BookEvent as BookSnapshot>::tick_size` <!-- source-fn: tick_size@99 --> | 99 | WS snapshot → `Option<Price>` | 复制可选 tick 元数据，由安装/恢复层判定可用性。 |
| `<BookEvent as BookSnapshot>::neg_risk` <!-- source-fn: neg_risk@103 --> | 103 | WS snapshot → `Option<bool>` | 返回原始可选风险标记，未知保持 None。 |
| `<BookEvent as BookSnapshot>::last_trade_price` <!-- source-fn: last_trade_price@107 --> | 107 | WS snapshot → 可选 wire 成交价 | 复制可能为 Empty 的值；不会用事件价格猜测 summary 字段。 |
| `<OrderBookResponse as BookSnapshot>::asset_id` <!-- source-fn: asset_id@113 --> | 113 | REST snapshot → `&str` | 借用 REST outcome 标识，供统一快照安装使用。 |
| `<OrderBookResponse as BookSnapshot>::market` <!-- source-fn: market@117 --> | 117 | REST snapshot → `&str` | 借用 REST market 字段，不做外部映射验证。 |
| `<OrderBookResponse as BookSnapshot>::timestamp` <!-- source-fn: timestamp@121 --> | 121 | REST snapshot → `&str` | 借用 REST 原始时间串，不能为便于比较改写 hash 输入。 |
| `<OrderBookResponse as BookSnapshot>::hash` <!-- source-fn: hash@125 --> | 125 | REST snapshot → `Some(&str)` | 将 REST 必有的 String 包装为 Some；空串仍将在完整性路径被拒作 MissingHash。 |
| `<OrderBookResponse as BookSnapshot>::bids` <!-- source-fn: bids@129 --> | 129 | REST snapshot → 买档切片 | 借用 REST 数组原顺序，不改写档位。 |
| `<OrderBookResponse as BookSnapshot>::asks` <!-- source-fn: asks@133 --> | 133 | REST snapshot → 卖档切片 | 借用 REST 卖档，供官方 hash 及安装方向推断。 |
| `<OrderBookResponse as BookSnapshot>::min_order_size` <!-- source-fn: min_order_size@137 --> | 137 | REST snapshot → `Some(Size)` | 将 REST 必有的最小量复制到统一可选接口。 |
| `<OrderBookResponse as BookSnapshot>::tick_size` <!-- source-fn: tick_size@141 --> | 141 | REST snapshot → `Some(Price)` | 包装 REST tick 值；不判断其是否覆盖 WS tick fence。 |
| `<OrderBookResponse as BookSnapshot>::neg_risk` <!-- source-fn: neg_risk@145 --> | 145 | REST snapshot → `Some(bool)` | 包装 REST 风险标记，false 是已知值而非缺字段。 |
| `<OrderBookResponse as BookSnapshot>::last_trade_price` <!-- source-fn: last_trade_price@149 --> | 149 | REST snapshot → 可选 wire 成交价 | 返回实际可选字段；不能因为来自 REST 就假定该值一定存在。 |

### hash、状态辅助与已验证视图

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `<BookHashError as Display>::fmt` <!-- source-fn: fmt@164 --> | 164 | 错误、formatter → `fmt::Result` | 区分缺失字段名与 JSON 序列化错误并写入 formatter，传播格式化失败，无 book 修改。 |
| `generate_orderbook_summary_hash` <!-- source-fn: generate_orderbook_summary_hash@193 --> | 193 | REST snapshot → `Result<String,BookHashError>` | 要求已知 last_trade_price 后把原字段/档位交给 hash_payload；None 返回 MissingField，Empty 正常参与。忽略输入 hash 内容，计算时 hash 字段固定为空串。 |
| `hash_payload` <!-- source-fn: hash_payload@227 --> | 227 | 标识、时间、两侧档位、全部元数据 → hash Result | 按 HashPayload 声明顺序序列化紧凑 UTF-8 JSON，对字节做 SHA-1/hex；序列化错误转为 BookHashError，不排序、不归一化 wire 数字。 |
| `SyncState::kind` <!-- source-fn: kind@396 --> | 396 | `&self → SyncStateKind` | const 匹配四种状态，仅返回变体种类，不克隆 reason/hash。 |
| `SyncState::is_synced` <!-- source-fn: is_synced@407 --> | 407 | `&self → bool` | 只对 Synced 返回 true；Pending 即使本地计算可能已吻合也不自动放行。 |
| `<TransitionError as Display>::fmt` <!-- source-fn: fmt@450 --> | 450 | 转换错误、formatter → `fmt::Result` | 输出 begin/complete/会话快照各自所需状态及实际 kind；仅格式化副作用。 |
| `ApplyOutcome::applied_levels` <!-- source-fn: applied_levels@516 --> | 516 | `&self → usize` | Applied 返回记录的条目数，Ignored/Rejected 返回零；零不能反推没有恢复证据副作用。 |
| `ApplyOutcome::is_rejected` <!-- source-fn: is_rejected@525 --> | 525 | `&self → bool` | 仅判断 Rejected 变体，不把 Applied/false 或 Ignored 视为拒绝。 |
| `LevelOrder::infer` <!-- source-fn: infer@571 --> | 571 | 档位切片 → `Option<LevelOrder>` | 查找首对数值不同的相邻价格，推断升/降序；全等、单档、空档返回 None，不校验全数组单调性。 |
| `VerifiedBookView::sync_state` <!-- source-fn: sync_state@591 --> | 591 | 视图 → `&SyncState` | 返回底层已验证状态引用；视图由借用保证不能同时修改 book。 |
| `VerifiedBookView::last_verified_hash` <!-- source-fn: last_verified_hash@597 --> | 597 | 视图 → `&str` | 从 Synced 提取授权 hash；其他变体是构造不变式破坏，走 unreachable panic。 |
| `VerifiedBookView::best_bid` <!-- source-fn: best_bid@608 --> | 608 | 视图 → `Option<BookLevel>` | 委托 book 取最高买价及数量，空买侧返回 None。 |
| `VerifiedBookView::best_ask` <!-- source-fn: best_ask@614 --> | 614 | 视图 → `Option<BookLevel>` | 委托 book 取最低卖价，空卖侧返回 None，不再重复 hash 计算。 |
| `VerifiedBookView::spread` <!-- source-fn: spread@620 --> | 620 | 视图 → `Option<Price>` | 委托固定点价差计算；缺侧/严格交叉返回 None，锁盘可返回零。 |
| `VerifiedBookView::is_crossed` <!-- source-fn: is_crossed@626 --> | 626 | 视图 → bool | 委托 bid≥ask 判定，包含锁盘，缺侧为 false。 |

### OrderBook 构建、实时事件与恢复入口

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `<OrderBook as Default>::default` <!-- source-fn: default@710 --> | 710 | 无 → 空 OrderBook | 清空元数据、地图、证据与计数；买 hash 默认降序、卖升序，进入空 epoch Resyncing，token `(1,0)`。空簿不是 Synced。 |
| `OrderBook::new` <!-- source-fn: new@753 --> | 753 | 可转 String 的 asset/market → book | 在 default 上设置资产与市场，仍需完整快照验证，不执行 I/O。 |
| `OrderBook::reference_replay_equivalent` <!-- source-fn: reference_replay_equivalent@768 --> | 768 | 两簿引用 → bool | 逐字段比较能影响后续 replay 的语义状态，包括元数据、方向、候选、fence、队列、lineage、SyncState；排除计数与 token，避免将 bookkeeping 差异当业务差异。 |
| `OrderBook::from_book_snapshot` <!-- source-fn: from_book_snapshot@801 --> | 801 | 任意 BookSnapshot → book | 从 default 调用恢复安装并忽略详细 outcome；即使 hash 错也返回保留诊断状态的 book，调用者须查 sync_state。无既有 floor 时允许 opaque 初始时间根。 |
| `OrderBook::apply_book_snapshot` <!-- source-fn: apply_book_snapshot@810 --> | 810 | `&mut self`、snapshot → `()` | 包装 checked 入口并丢弃 outcome；失败仍可能让 book Dirty，不能据无返回值假定成功。 |
| `OrderBook::apply_book_snapshot_checked` <!-- source-fn: apply_book_snapshot_checked@819 --> | 819 | snapshot → ApplyOutcome | Dirty/Resyncing 直接拒绝；先检查倒退/不可比时间，后结算 Pending，再安装并验证完整快照。回退不修改档位但标 Dirty；已安装但 hash 缺失/不匹配则 Applied/false。此入口不先按 asset/market 忽略快照，映射由调用者把关。 |
| `OrderBook::apply_price_change` <!-- source-fn: apply_price_change@858 --> | 858 | 增量事件 → usize | 调用 checked 并仅保留 applied_levels；拒绝/忽略为零，已应用但未验证也可非零。 |
| `OrderBook::apply_price_change_checked` <!-- source-fn: apply_price_change_checked@869 --> | 869 | 增量事件 → ApplyOutcome | 以允许 live intra-batch prefix 证明的模式进入 inner；恢复 replay 会直接用 inner 的 false 模式。 |
| `OrderBook::apply_price_change_checked_inner` <!-- source-fn: apply_price_change_checked_inner@873 --> | 873 | 增量、允许前缀证明开关 → ApplyOutcome | 先过滤市场/资产，不安全态整帧入队；安全态先拒绝过时/冲突 hash，再判断批边界、尝试事务性新 successor 或结算旧批，按 Side 更新匹配档位并推进时间，同时从全帧收集成交候选。缺 hash/元数据失败立即 Dirty；首次不匹配进入 Pending，同批后续保持 Pending，匹配才提交成交值及 Synced；只在 live 开关开启时记录/提升候选前缀。内部 expect 依赖已遍历确认的非空 hash/捕获时钟不变式。 |
| `OrderBook::apply_tick_size_change` <!-- source-fn: apply_tick_size_change@1099 --> | 1099 | tick 通知 → bool | 资产/市场不符返回 false；live 过时先拒绝，不覆盖 fence。有效公告先记录 fence，不安全态仅留证据并返回 false；Pending 要先结算成功，再写 new_tick_size、标 MissingHash，返回 true 也仍不可交易且不改变深度时间。 |
| `OrderBook::observe_last_trade_price` <!-- source-fn: observe_last_trade_price@1147 --> | 1147 | 成交通知 → bool | 按 market 而非 asset 接收，拒绝早于/不可比于上次成交时间的通知；不安全态入混合队列。live 将直接价/互补价暂存，若 wire 已等于当前值则只作迟到确认并清公告候选，不改已验证 hash 或深度 watermark。 |
| `OrderBook::finalize_pending_batch` <!-- source-fn: finalize_pending_batch@1194 --> | 1194 | `&mut self → BatchFinalizeOutcome` | 非 Pending 返回 NoPending；否则增加显式 flush 计数并允许 live 前缀提升地结算，失败变 Dirty。没有内部定时任务，上层需按静默时长调用。 |
| `OrderBook::pending_batch_for` <!-- source-fn: pending_batch_for@1204 --> | 1204 | `&self → Option<Duration>` | Pending 返回距最近同批更新的单调时间 elapsed，其他状态 None；表示静默时长而非第一条事件的总年龄。 |
| `OrderBook::resync_buffered_delta_count` <!-- source-fn: resync_buffered_delta_count@1215 --> | 1215 | `&self → usize` | 遍历混合队列只计 PriceChange 完整帧，不含成交公告，也不是档位条目数。 |
| `OrderBook::resync_observed_watermark` <!-- source-fn: resync_observed_watermark@1227 --> | 1227 | `&self → Option<&str>` | 借用当前不安全周期观察到的最高可比深度时间，供上层抓取恢复快照下界；成交时间不会抬高它。 |
| `OrderBook::recovery_token` <!-- source-fn: recovery_token@1237 --> | 1237 | `&self → RecoveryToken` | const 复制当前恢复证据版本，供外部异步抓取前后比较；该 getter 本身不做 CAS、加锁或修改。 |
| `OrderBook::start_recovery_incarnation` <!-- source-fn: start_recovery_incarnation@1241 --> | 1241 | `&mut self → ()` | incarnation wrapping 加一并将 revision 归零，供从安全/live Pending 进入新的 Dirty 周期。 |
| `OrderBook::bump_recovery_revision` <!-- source-fn: bump_recovery_revision@1246 --> | 1246 | `&mut self → ()` | revision 用 overflowing_add；溢出则 incarnation wrapping 加一、revision 归零，避免普通证据变化静默保留同 token。 |
| `OrderBook::mark_dirty` <!-- source-fn: mark_dirty@1260 --> | 1260 | DirtyReason → `()` | 调用 inner，启用 Disconnected 的硬证明失效规则；一般完整性失败走此入口，不能把未验证候选 hash 当 trusted floor。 |
| `OrderBook::mark_dirty_inner` <!-- source-fn: mark_dirty_inner@1264 --> | 1264 | reason、断连是否硬失效 → `()` | live 安全/Pending 开新 incarnation，清 provisional；需要时硬失效，再对已 Dirty 早退以保留首因/since。新进入 Dirty 时保留当前时间及 Pending final-hash fence、清成交候选；Resyncing 返回 Dirty 会修订 token。 |
| `OrderBook::mark_dirty_preserving_verified_floor` <!-- source-fn: mark_dirty_preserving_verified_floor@1314 --> | 1314 | reason → `()` | 仅在 Synced 且重新计算 hash 确实等于授权 hash 时抓取精确 `(timestamp,hash)`，mark 后重新记录该深度 floor。用于上层连续性缺口，不允许内部失败候选自封证明。 |
| `OrderBook::mark_transport_disconnected` <!-- source-fn: mark_transport_disconnected@1332 --> | 1332 | `&mut self → ()` | 汇总当前时间、水位、旧 gap 和状态 floor 的可比最大前沿；仅无硬失效、无 tick fence、队列有序且安全态能自证时保留有限 gap。清旧队列/前缀/WS 链，标 Dirty 而不重复硬失效，保留已验证 floor 并修订 token；否则保持硬失败。 |
| `OrderBook::has_transport_gap_replay` <!-- source-fn: has_transport_gap_replay@1387 --> | 1387 | `&self → bool` | 同时要求 gap_floor 存在且硬 replay 失效标志为 false，不意味着任意旧快照可用。 |
| `OrderBook::resync_depth_order_is_valid` <!-- source-fn: resync_depth_order_is_valid@1391 --> | 1391 | `&self → bool` | 忽略成交公告，逐个深度帧确认时间可比且不递减；首条也需能与自身比较，opaque 值失败。 |
| `OrderBook::invalidate_resync_replay_proof` <!-- source-fn: invalidate_resync_replay_proof@1411 --> | 1411 | `&mut self → ()` | 设置硬失效，清有限 gap、provisional 和已验证链；只在证据实际改变时 bump revision，重复空失效幂等。已 Dirty 也必须执行以防旧连续性证明被复用。 |
| `OrderBook::begin_resync` <!-- source-fn: begin_resync@1430 --> | 1430 | epoch → `Result<(),TransitionError>` | 仅 Dirty 可调用；将当前时间与请求边界纳入水位，进入 Resyncing。请求 epoch 与旧水位不可比时显式保留请求而非 max 丢弃；不变 floor 时 token 可跨 begin 保持，错误状态不改 epoch。 |
| `OrderBook::complete_resync` <!-- source-fn: complete_resync@1469 --> | 1469 | snapshot → `Result<ApplyOutcome,TransitionError>` | 仅 Resyncing 合法；clone 上调用安装恢复，只有候选 Synced/Pending 才整体替换原簿。失败只吸收计数/安全 fence，不泄漏快照档位；Ok/Applied/false 仍可能 Pending 或 Dirty。 |
| `OrderBook::complete_ws_session_snapshot` <!-- source-fn: complete_ws_session_snapshot@1497 --> | 1497 | snapshot → outcome Result | 仅 Dirty/Resyncing 接收新会话完整根；副本清旧恢复证据，保留时间下界与显式不可比 epoch，执行恢复安装且仅 Synced 才提交。允许新根裁决同时间冲突，失败吸收安全证据；已安全/Pending 返回转换错误。调用者负责确认输入确属获授权的新会话。 |

### OrderBook hash、状态与盘口读取

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `OrderBook::calculate_hash` <!-- source-fn: calculate_hash@1537 --> | 1537 | `&self → Result<String,BookHashError>` | 要求已知 wire last trade 后委托计算；None 先报该字段缺失，不自动尝试事件候选，不改变同步状态。 |
| `OrderBook::calculate_hash_with_last_trade_price` <!-- source-fn: calculate_hash_with_last_trade_price@1544 --> | 1544 | 指定 wire 成交价 → hash Result | 依次要求 timestamp/min_order_size/tick_size/neg_risk，按学习到的方向生成两侧数组并调用 hash_payload；用于只读试探候选，不先提交元数据。 |
| `OrderBook::verified_view` <!-- source-fn: verified_view@1577 --> | 1577 | `&self → Result<VerifiedBookView,&SyncState>` | 仅 Synced 构造借用句柄，其余把当前状态作为错误返回；这是交易调用者应使用的 fail-closed 闸门。 |
| `OrderBook::sync_state` <!-- source-fn: sync_state@1587 --> | 1587 | `&self → &SyncState` | 借用状态及其细节；不触发 Pending 自动结算或重新 hash。 |
| `OrderBook::counters` <!-- source-fn: counters@1593 --> | 1593 | `&self → &OrderBookCounters` | const 借用累积计数，便于上层取前后差量，不重置或导出。 |
| `OrderBook::dirty_for` <!-- source-fn: dirty_for@1599 --> | 1599 | `&self → Option<Duration>` | 仅 Dirty 返回 since.elapsed；进入 Resyncing 即为 None，不能据此计算跨全部恢复阶段的总时长。 |
| `OrderBook::asset_id` <!-- source-fn: asset_id@1610 --> | 1610 | `&self → &str` | 借用当前资产标识；诊断读取不要求 Synced。 |
| `OrderBook::market` <!-- source-fn: market@1616 --> | 1616 | `&self → &str` | 借用当前市场标识，空 default 可能为空串。 |
| `OrderBook::timestamp` <!-- source-fn: timestamp@1622 --> | 1622 | `&self → Option<&str>` | 返回最后安装快照或深度事件时间，不代表 tick/成交时间，也不代表当前已验证。 |
| `OrderBook::min_order_size` <!-- source-fn: min_order_size@1628 --> | 1628 | `&self → Option<Size>` | const 复制当前已知最小量；不安全态也可读，None 不可当零。 |
| `OrderBook::tick_size` <!-- source-fn: tick_size@1634 --> | 1634 | `&self → Option<Price>` | const 返回当前安装的 tick，可能是未验证 live 公告写入后的值，须结合状态。 |
| `OrderBook::neg_risk` <!-- source-fn: neg_risk@1640 --> | 1640 | `&self → Option<bool>` | const 复制已知风险标记，保留未知与 false 差别。 |
| `OrderBook::last_trade_price` <!-- source-fn: last_trade_price@1646 --> | 1646 | `&self → Option<Price>` | 从 wire 成交值提取数值；Empty 和未知都返回 None，因此需要精确 hash 语义时不能只用此 getter。 |
| `OrderBook::last_trade_price_wire` <!-- source-fn: last_trade_price_wire@1655 --> | 1655 | `&self → Option<LastTradePrice>` | const 返回完整 wire 值，能区分 Empty/未知及数值拼写，不暴露暂存候选。 |
| `OrderBook::last_event_hash` <!-- source-fn: last_event_hash@1661 --> | 1661 | `&self → Option<&str>` | 借用最近观察的非空服务端 hash；可能尚未验证，不等于 Synced 授权 hash。 |
| `OrderBook::verified_ws_hash_chain` <!-- source-fn: verified_ws_hash_chain@1667 --> | 1667 | `&self → &VecDeque<VerifiedWsHashEntry>` | const 借用有界当前时间 WS 链及证明期限；不自动删过期条目，使用者需验证期限。 |
| `OrderBook::rest_hash_is_prior_verified_ws_state` <!-- source-fn: rest_hash_is_prior_verified_ws_state@1676 --> | 1676 | timestamp、REST hash、当前 hash → bool | 取当前墙钟毫秒调用确定时钟版本；用于识别 REST 是同时间 WS 已证明的严格前态，而非一见不同就报故障。 |
| `OrderBook::rest_hash_is_prior_verified_ws_state_at` <!-- source-fn: rest_hash_is_prior_verified_ws_state_at@1692 --> | 1692 | 上述三项、checked_at_ms → bool | 要求本簿时间、链尾时间及 current_hash 一致且 reference 不等于 current，再只搜尾前合法未过期条目；空链、错误 tail、过期/畸形期限均 false。本函数不自行要求 SyncState 为 Synced，上层须按调用场景检查。 |
| `OrderBook::mark_persistent_rest_mismatch` <!-- source-fn: mark_persistent_rest_mismatch@1724 --> | 1724 | 捕获的本地时间/hash、REST 时间/hash → bool | 只在当前仍是捕获的 Synced `(timestamp,hash)` 时标 PersistentRestMismatch，并保留已验证 floor；捕获已过时返回 false 不修改。函数不自行执行两次间隔 REST 审计，证据由上层提供。 |
| `OrderBook::bids` <!-- source-fn: bids@1750 --> | 1750 | `&self → &BTreeMap<Price,Size>` | const 借用数值升序买图，不是最佳买价优先顺序，也不检查同步状态。 |
| `OrderBook::asks` <!-- source-fn: asks@1756 --> | 1756 | `&self → &BTreeMap<Price,Size>` | const 借用数值升序卖图，允许不安全态诊断。 |
| `OrderBook::bids_by_depth` <!-- source-fn: bids_by_depth@1761 --> | 1761 | `&self → impl Iterator<Item=BookLevel>` | 逆向遍历买图并复制价格/数量，按最高价优先，无整簿 Vec 分配。 |
| `OrderBook::asks_by_depth` <!-- source-fn: asks_by_depth@1769 --> | 1769 | `&self → impl Iterator<Item=BookLevel>` | 正向遍历卖图，最低价优先；与 hash 专用方向分别处理。 |
| `OrderBook::best_bid` <!-- source-fn: best_bid@1777 --> | 1777 | `&self → Option<BookLevel>` | 取买图 last_key_value 并复制档位，空侧 None，不受 Dirty 阻止。 |
| `OrderBook::best_ask` <!-- source-fn: best_ask@1785 --> | 1785 | `&self → Option<BookLevel>` | 取卖图 first_key_value，空侧 None，不额外信任事件中的 best_bid/best_ask 字段。 |
| `OrderBook::spread` <!-- source-fn: spread@1793 --> | 1793 | `&self → Option<Price>` | 两侧 scaled 整数 checked_sub 后构造 Price；缺侧、严格交叉下溢或构造错误返回 None，锁盘返回零，不 panic。 |
| `OrderBook::is_crossed` <!-- source-fn: is_crossed@1802 --> | 1802 | `&self → bool` | 双侧存在且最高买价≥最低卖价即 true（包含 locked）；单边 false，与 hash 完整性并非同一概念。 |
| `OrderBook::level_count` <!-- source-fn: level_count@1811 --> | 1811 | `&self → usize` | 返回两图保留的非零档位总数，不是原始输入档位条数。 |
| `OrderBook::is_empty` <!-- source-fn: is_empty@1817 --> | 1817 | `&self → bool` | 仅两图都空时 true；空簿仍可能是 hash 自证的合法状态，不能用空非空替代同步判断。 |

### OrderBook 恢复、批结算及证明内部函数

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `OrderBook::install_resync_snapshot` <!-- source-fn: install_resync_snapshot@1821 --> | 1821 | snapshot → ApplyOutcome | 核心恢复算法：要求 Resyncing，否则 unreachable；计算 epoch/已有 floor/transport gap 的关系，为旧 seed 寻找未失效的最新目标证明，安装并 hash 自证后检查 tick fence、全队列可比/单调及同时间 hash cutoff。可用 equal cutoff 在自证后锚定 WS lineage，再按到达顺序 replay（禁前缀新证明）；旧 seed 例外需强制结算并精确回到目标时间/hash，失败恢复整队列并 Dirty，成功清完成证据。返回 levels 是快照非零档位数，不是 replay 总量；普通尾批 Pending 返回 verified=false。 |
| `OrderBook::clear_ws_session_recovery_evidence` <!-- source-fn: clear_ws_session_recovery_evidence@2094 --> | 2094 | `&mut self → ()` | 为新 WS 根清 transport gap、恢复队列、observed hash、proof-required、硬失效与 tick fence，证据改变则 bump；保留深度时间/observed watermark 以禁止时间回退。仅应在确认新会话的候选副本上调用。 |
| `OrderBook::clear_completed_recovery_evidence` <!-- source-fn: clear_completed_recovery_evidence@2112 --> | 2112 | `&mut self → ()` | 完成恢复后清 gap、水位、hash floor、proof-required、硬失效和 tick fence，变化则修订 token；不清新建立的 WS lineage 或正常 Pending 尾批。 |
| `OrderBook::absorb_failed_resync_attempt` <!-- source-fn: absorb_failed_resync_attempt@2130 --> | 2130 | 失败候选 `&Self → ()` | 复制候选计数，提取其 Dirty reason（否则 ExternalMark），将原簿标 Dirty 并合并安全 fence；不复制候选地图、元数据或被消费队列。 |
| `OrderBook::merge_resync_fence` <!-- source-fn: merge_resync_fence@2142 --> | 2142 | 候选 → `()` | 硬失效采用 OR 并取消有限 gap；较新水位替换，等时且原 floor 未要求证明可吸收候选证明，不可比则清 hash 并要求证明。前后安全证据元组改变才 bump，不能让失败快照降低 floor。 |
| `OrderBook::install_snapshot` <!-- source-fn: install_snapshot@2189 --> | 2189 | snapshot → `()` | 清图按零删除规则安装，覆盖标识/时间/hash，清 provisional 和 pending 成交候选。只对同资产同市场保留快照省略的旧元数据/成交时间/方向；快照明确成交值会清公告候选，方向由首个不同相邻价格推断。此函数不验证 hash、不拒绝错误映射。 |
| `OrderBook::verified_pending_successor` <!-- source-fn: verified_pending_successor@2236 --> | 2236 | 新事件、expected_hash → `Option<Self>` | 仅处理真实严格更新、无任何恢复 fence/队列且旧批通过候选仍无法验证的 Pending；clone 清旧 lineage/provisional，仅用新输入推进档位/时间并禁前缀证明地结算。新状态必须 Synced、时间等于新事件且重算 hash 一致才返回候选，否则 None，原簿完全不动；旧批可正常结算时优先旧路径。 |
| `OrderBook::verify_after_mutation` <!-- source-fn: verify_after_mutation@2287 --> | 2287 | 可选 expected hash、levels → ApplyOutcome | 快照安装后的完整校验：无非空 hash 记未验证并 Dirty/MissingHash；匹配提交成交候选、成功计数并以 Snapshot 来源 Synced（清链），不匹配记失败，元数据不足记未验证，两者均 Applied/false 且 Dirty。 |
| `OrderBook::settle_pending_batch` <!-- source-fn: settle_pending_batch@2339 --> | 2339 | 允许前缀证明开关 → BatchFinalizeOutcome | 非 Pending 无操作；匹配则提交成交值、成功计数、按开关提升或清 provisional，再以 WsDelta 写入强尾证明。失败记录 HashMismatch/HashUnavailable、转 Dirty 并保留该批 timestamp/expected_hash fence，不允许后续恢复忽略旧批承诺。 |
| `OrderBook::reject_not_synced` <!-- source-fn: reject_not_synced@2397 --> | 2397 | `&mut self → ApplyOutcome` | 增加 rejected_events，返回包含实际 state kind 的 NotSynced；不自行清队列或写档位。 |
| `OrderBook::timestamp_is_before_or_unordered` <!-- source-fn: timestamp_is_before_or_unordered@2405 --> | 2405 | incoming、可选 current → bool | current 缺失不拦截；否则只有 Equal/Greater 可通过，Less 或比较 None 均视作不安全。 |
| `OrderBook::buffer_resync_delta` <!-- source-fn: buffer_resync_delta@2414 --> | 2414 | 完整深度事件 → ApplyOutcome | 仅 Dirty/Resyncing；有限 gap 模式先检查深度到达顺序，记录 depth fence，早于明确 epoch 的帧不入队。容量满则保留最新成交通知、清深度队列并硬失效、记 overflow/Dirty；否则 clone 全帧入队并 bump，仍对外返回 NotSynced。 |
| `OrderBook::buffer_resync_last_trade` <!-- source-fn: buffer_resync_last_trade@2479 --> | 2479 | 成交通知 → bool | 正常 clone 入共享队列并 bump，不提高 depth floor；满时清队列、硬失效、仅留下本次最新通知并标 overflow、返回 false。该 false 不代表新通知完全未保留。 |
| `OrderBook::observe_resync_tick_size` <!-- source-fn: observe_resync_tick_size@2503 --> | 2503 | tick 通知 → bool | 出现 tick 会取消有限 gap replay；无 fence 就创建，等时/更新覆盖值，旧时拒绝，不可比保存最新公告并永久标该 fence 顺序含糊。fence 实际变化才 bump；bool 表示 fence 是否接受，不是盘口是否 Synced。 |
| `OrderBook::observe_resync_depth_event` <!-- source-fn: observe_resync_depth_event@2541 --> | 2541 | 深度帧 → `()` | 为本 asset 提取全体一致的 hash（缺失/冲突为 None），把 timestamp 与结果交给 depth fence；不改档位。 |
| `OrderBook::observe_resync_depth_fence` <!-- source-fn: observe_resync_depth_fence@2546 --> | 2546 | timestamp、可选 expected_hash → `()` | 尝试提高水位，在等时（含不同数值拼写的可比等时）更新 hash 并要求证明；不可比旧边界保留水位但清 hash、强制 proof。忽略真正旧帧对最新 hash 的覆盖，hash/proof 实际变化修订 token。 |
| `OrderBook::advance_resync_watermark` <!-- source-fn: advance_resync_watermark@2585 --> | 2585 | timestamp → `()` | 仅无水位或严格较新才替换；提升时清 observed hash/proof 标志并 bump。等时、较旧、不可比均不替换，不做字符串 max。 |
| `OrderBook::resolve_expected_hash` <!-- source-fn: resolve_expected_hash@2602 --> | 2602 | expected hash → HashResolution | 先试已安装成交值，成功直接匹配；否则遍历 pending 与 announced 候选只读重算，唯一候选匹配才建议提交。不同候选同时匹配视为歧义，回退原 hash 的 mismatch/unavailable，绝不先写候选再试。 |
| `OrderBook::record_provisional_ws_prefix` <!-- source-fn: record_provisional_ws_prefix@2647 --> | 2647 | timestamp、final hash、到达毫秒 → `()` | 从当前及全部候选成交 wire 值计算当前局部前缀，排除已经等于 final hash 的项；TTL 加法溢出/无可计算候选则跳过。相邻相同候选去重且不续期，队列满弹最老；这里只暂存，不授权 REST 裁决。 |
| `OrderBook::promote_provisional_ws_prefixes` <!-- source-fn: promote_provisional_ws_prefixes@2704 --> | 2704 | timestamp、最终成交 wire 值、final hash → `()` | 取走全部 provisional，只提升同时间、墙钟在原 TTL 内且 wire 值等于最终选择的前缀；排除 final hash 本身，保留原创建/截止时间写入 verified 链。没有选定成交值或已过期全部丢弃。 |
| `OrderBook::commit_hash_match` <!-- source-fn: commit_hash_match@2740 --> | 2740 | 可选新成交值 → `()` | 总是清 pending 候选；若 hash 选择了新值则安装并清 announced 候选，未选择时保留旧成交与公告候选。 |
| `OrderBook::set_synced` <!-- source-fn: set_synced@2748 --> | 2748 | 已验证 hash、来源 → `()` | Snapshot 来源清 verified 链；WsDelta 按当前时间追加强证明，随后写 Synced。若此前 Dirty/Resyncing 则 bump 完成恢复版本；普通 Pending 结算不另起 incarnation。 |
| `OrderBook::append_verified_ws_hash` <!-- source-fn: append_verified_ws_hash@2766 --> | 2766 | 时间/hash、可选创建/截止 → `()` | 时间变化先清旧链；相邻同 hash 去重且不更新衍生期限，但新强证明可清期限升级。容量 64 时淘汰最早再追加，保留到达顺序；期限合法性在使用时检查。 |
| `OrderBook::add_pending_last_trade_candidates` <!-- source-fn: add_pending_last_trade_candidates@2802 --> | 2802 | Price → `()` | 由事件价格产生直接/互补 summary 候选，用数值候选去重加入当前批，供全帧 sibling 元数据验证。 |
| `OrderBook::push_unique_candidate` <!-- source-fn: push_unique_candidate@2808 --> | 2808 | 可变候选 Vec、candidate → `()` | 用 LastTradePrice 的 PartialEq/contains 判重，未出现才 push；不等于按完整 wire 拼写去重。 |
| `OrderBook::push_unique_wire_last_trade` <!-- source-fn: push_unique_wire_last_trade@2814 --> | 2814 | 可变候选 Vec、candidate → `()` | 用 wire_eq 保留数值相同但字符串不同的候选，专供前缀 hash 枚举，避免错删不同 summary 拼写。 |
| `OrderBook::set_level` <!-- source-fn: set_level@2826 --> | 2826 | 可变侧图、price、size → `()` | 无条件先 remove 数值相同键，size 非零才重新 insert，既实现删除也让键和值使用最新 wire 拼写。 |

### 文件级时间、hash 与档位 helper

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `non_empty_hash` <!-- source-fn: non_empty_hash@2835 --> | 2835 | `Option<&str> → Option<&str>` | 仅过滤空串，不 trim、不验证 hex 长度；None/空串均无法授权完整性。 |
| `unix_timestamp_ms` <!-- source-fn: unix_timestamp_ms@2839 --> | 2839 | 无 → u64 | 从 SystemTime 计算 Unix 毫秒，早于 epoch 返回 0、转换超范围饱和为 u64::MAX；读取系统时钟，不保证单调。 |
| `ws_hash_proof_is_valid_at` <!-- source-fn: ws_hash_proof_is_valid_at@2847 --> | 2847 | 证明条目、检查毫秒 → bool | 两个期限都无是强证明；都有则要求差值正好 5000 且 created≤now<until，缺一个/倒退或到期都失败。避免畸形序列化证据/墙钟回退放行。 |
| `compare_timestamps` <!-- source-fn: compare_timestamps@2866 --> | 2866 | 两时间串 → `Option<Ordering>` | 双方全 ASCII 数字时 parse u128 数值比较（空串/溢出失败）；否则都必须通过 UTC ISO 校验，按秒与去尾零小数字符串比较。混域、offset、非法格式返回 None，不转换单位或改原串。 |
| `tick_size_fence_is_covered` <!-- source-fn: tick_size_fence_is_covered@2881 --> | 2881 | fence、快照时间/tick → bool | order_ambiguous 永远 false；快照严格更新可覆盖不同 tick，等时要求 wire_eq，旧/不可比失败。 |
| `price_change_hash_for_asset` <!-- source-fn: price_change_hash_for_asset@2897 --> | 2897 | 完整帧、asset → `Option<&str>` | 只看匹配资产的每个 change，任一 hash 缺失/空或互相冲突返回 None；全部一致才借用该 hash，无匹配也 None。 |
| `latest_buffered_last_trade` <!-- source-fn: latest_buffered_last_trade@2913 --> | 2913 | 混合队列 → `Option<LastTradePriceEvent>` | 反向查找并 clone 最新到达的成交通知，供溢出时保留；不按 exchange 时间排序。 |
| `utc_iso8601_parts` <!-- source-fn: utc_iso8601_parts@2922 --> | 2922 | 字符串 → `Option<(&str,&str)>` | 校验固定秒字段、ASCII/分隔符、闰年/月天数、时分秒及 Z 后缀；小数需非空纯数字并去尾零。格式不支持、日期越界或 UTF-8 切片不完整返回 None，无浮点舍入。 |
| `ordered_levels` <!-- source-fn: ordered_levels@2969 --> | 2969 | BTreeMap、升降方向 → `Vec<BookLevel>` | 正向或逆向复制完整档位为 hash 数组；只按 numeric key 顺序遍历，不改 Price/Size 的 wire 表示。 |

### tests：构造与回归输入 helper

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `tests::price` <!-- source-fn: price@2992 --> | 2992 | `&str → Price` | 解析固定点测试价格，非法 fixture 用 expect panic，避免测试默默使用默认值。 |
| `tests::size` <!-- source-fn: size@2996 --> | 2996 | `&str → Size` | 解析测试数量，保留 wire 拼写；解析失败 panic。 |
| `tests::level` <!-- source-fn: level@3000 --> | 3000 | 两个字符串 → BookLevel | 分别调用 price/size 组装档位，便于同时表达数值与 hash 拼写差别，错误沿 helper panic。 |
| `tests::signed_snapshot` <!-- source-fn: signed_snapshot@3007 --> | 3007 | 时间、买卖 Vec → OrderBookResponse | 为固定测试资产/市场填完整元数据与 last trade=0.5，再计算 summary hash；hash 失败 expect panic。这里的 signed 只是填 SHA-1，不是密码学签名。 |
| `tests::change` <!-- source-fn: change@3029 --> | 3029 | 时间、价格/数量、Side、可选 hash → PriceChangeEvent | 构造单个 asset-a 改动及占位 best bid/ask，hash 可刻意缺失供 fail-closed 测试；不自行求正确 hash。 |
| `tests::last_trade_event` <!-- source-fn: last_trade_event@3051 --> | 3051 | 价格、时间 → LastTradePriceEvent | 构造同市场兄弟 asset-b 的成交通知，验证候选是 market-scoped 而非仅同资产。 |
| `tests::apply_unchecked` <!-- source-fn: apply_unchecked@3064 --> | 3064 | 可变 book、增量 → `()` | 只按匹配 asset 与 Side 写图并覆盖深度时间，不校验市场/hash/同步状态；作为测试 authority 造期望 hash，不能当生产恢复入口。 |
| `tests::equal_cutoff_fixture` <!-- source-fn: equal_cutoff_fixture@3079 --> | 3079 | 无 → 初始快照、两增量、中间快照、最终 hash | 构造两个时间同为 110、hash 不同的到达有序状态，并返回第一条后的 snapshot，供 equal-cutoff/lineage 成败测试复用。 |
| `tests::complete_pending_batch` <!-- source-fn: complete_pending_batch@3105 --> | 3105 | 无 → Pending OrderBook | 构造同时间买卖两个碎片，均携带批 final hash，应用两条后断言仍 Pending；虽数据齐全但尚未 flush。 |
| `tests::captured_pending_successor_inputs` <!-- source-fn: captured_pending_successor_inputs@3549 --> | 3549 | 无 → `(Vec<OrderBookResponse>,Vec<PriceChangeEvent>)` | 编译期读取 verified-pending-successor.jsonl，解析前两行 payload 为根、后续为增量；JSON/结构不符 unwrap panic，不进行运行时网络抓取。 |

### tests：时间、hash 根及正常批处理

这些测试均为 `() → ()`，表中具体说明其构造输入与关键断言。

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `tests::reference_replay_equivalence_includes_hidden_event_state_but_not_bookkeeping` <!-- source-fn: reference_replay_equivalence_includes_hidden_event_state_but_not_bookkeeping@3127 --> | 3127 | 克隆基准簿 → 断言 | 改成交时间 fence 或 hash 排序方向必须不等价；只改计数和 token revision 仍等价，验证回放比较的字段边界。 |
| `tests::timestamp_ordering_validates_numeric_and_utc_iso_domains_without_rounding` <!-- source-fn: timestamp_ordering_validates_numeric_and_utc_iso_domains_without_rounding@3146 --> | 3146 | 数字/ISO/非法日期集合 → 断言 | 验证跨秒、任意小数精度、尾零等价及闰年；拒绝 offset、混域、非 ASCII、小数畸形、u128 溢出和越界日期，比较双向均无舍入。 |
| `tests::all_snapshot_paths_reject_older_or_incomparable_iso_and_preserve_wire_hashes` <!-- source-fn: all_snapshot_paths_reject_older_or_incomparable_iso_and_preserve_wire_hashes@3209 --> | 3209 | live/REST/fresh-WS 三路径 → 断言 | 旧 ISO、offset、畸形及数字混域快照不得覆盖原档位/hash；较新 ISO 可同步，原小数拼写必须保留，归一化后 hash 应不同。 |
| `tests::live_delta_tick_and_last_trade_cannot_replace_an_unordered_timestamp_fence` <!-- source-fn: live_delta_tick_and_last_trade_cannot_replace_an_unordered_timestamp_fence@3265 --> | 3265 | 旧/不可比事件集 → 断言 | 对深度、tick、成交各测时间拒绝：深度/tick 不变原 hash/tick，成交通知不能改已接受时间或候选集。 |
| `tests::explicit_incomparable_epoch_cannot_discard_an_existing_recovery_floor` <!-- source-fn: explicit_incomparable_epoch_cannot_discard_an_existing_recovery_floor@3315 --> | 3315 | opaque/ISO epoch 与不同域快照 → 断言 | REST 和 fresh-WS 都保留显式不可比边界并拒绝自证但无覆盖关系的快照；原时间、档位和 hash 不泄漏候选。 |
| `tests::opaque_initial_root_remains_supported_but_same_string_cannot_prove_coverage` <!-- source-fn: opaque_initial_root_remains_supported_but_same_string_cannot_prove_coverage@3349 --> | 3349 | 非法日期初始自证根 → 断言 | bootstrap 允许诊断 Synced 根，但相同 opaque 时间不能成为 live 覆盖、tick fence 覆盖或恢复证据；重复 tick 使顺序含糊后继续 fail closed。 |
| `tests::official_py_clob_client_golden_hash_matches` <!-- source-fn: official_py_clob_client_golden_hash_matches@3400 --> | 3400 | 固定完整 REST 字段 → 断言 | 固定数组顺序与字符串构造，断言 SHA-1 等于官方 golden 值，锁住字段顺序/空 hash/紧凑 JSON 兼容性。 |
| `tests::production_empty_last_trade_fixture_hashes_and_completes_resync` <!-- source-fn: production_empty_last_trade_fixture_hashes_and_completes_resync@3421 --> | 3421 | empty-last-trade REST fixture → 断言 | 解析得到 Some(Empty)，计算 hash 与 fixture/golden 相同，空 book 可完成恢复并 Synced；数值 getter 是 None 而非未知 hash 错误。 |
| `tests::websocket_empty_last_trade_is_known_but_missing_is_hash_unavailable` <!-- source-fn: websocket_empty_last_trade_is_known_but_missing_is_hash_unavailable@3446 --> | 3446 | 同 fixture 转 BookEvent → 断言 | 显式 Empty 的 WS snapshot 能验证；将字段置 None 后新簿 Dirty/HashUnavailable，并指明缺 last_trade_price。 |
| `tests::hash_preserves_wire_number_spelling_and_level_order` <!-- source-fn: hash_preserves_wire_number_spelling_and_level_order@3471 --> | 3471 | `.30/0100/100.0` 等拼写 → 断言 | 将数值等价档位换成标准拼写后 hash 必须不同；此用例直接比较拼写，数组顺序兼容还由 golden 与安装相关测试共同约束。 |
| `tests::initial_verified_snapshot_enables_fail_closed_view` <!-- source-fn: initial_verified_snapshot_enables_fail_closed_view@3489 --> | 3489 | 完整初始快照 → 断言 | verified_view 可取授权 hash 与正确 top-of-book，成功计数为 1；初始 Snapshot 来源不自动进入 WS lineage。 |
| `tests::dropped_increment_is_detected_by_next_hash` <!-- source-fn: dropped_increment_is_detected_by_next_hash@3506 --> | 3506 | authority 多一条被丢增量 → 断言 | mirror 收到后续 final hash 先 Pending、不立即累计失败；flush 才 HashMismatch/Dirty、失败计数 1 且 verified_view 拒绝。 |
| `tests::captured_three_delta_successor_verifies_only_the_real_newer_timestamp` <!-- source-fn: captured_three_delta_successor_verifies_only_the_real_newer_timestamp@3568 --> | 3568 | 两种捕获根、三个真实增量 → 断言 | 前两条 Pending 且时间不伪造，第三条真实更新后可自证 Synced；token/失败计数不变，旧前缀全清，lineage 仅新时间强证明。 |
| `tests::pending_successor_exclusions_retain_old_paths_without_partial_commit` <!-- source-fn: pending_successor_exclusions_retain_old_paths_without_partial_commit@3607 --> | 3607 | hash/时间/目标/状态/恢复证据变体 → 断言 | 坏/缺/冲突 hash、等/旧/opaque 时间、错市场/资产、Dirty/Resyncing、禁 live 模式都不能使用 successor；任一隐藏恢复 fence/队列也使只读 probe 返回 None，不能部分提交。 |
| `tests::pending_successor_preserves_normal_settle_with_last_trade_candidates` <!-- source-fn: pending_successor_preserves_normal_settle_with_last_trade_candidates@3726 --> | 3726 | 可用成交候选验证旧 Pending → 断言 | 旧批能靠候选自证时 successor probe 必须放弃，按旧批正常结算再应用新事件；最终语义及验证计数与显式两步路径相同。 |
| `tests::verified_increment_keeps_synced_state` <!-- source-fn: verified_increment_keeps_synced_state@3775 --> | 3775 | 单条正确 hash 增量 → 断言 | 立即 Applied/verified=true，保持 Synced 并更新最佳买价，验证无需强制等待每个单事件批。 |
| `tests::multi_event_batch_stays_pending_until_boundary_then_syncs` <!-- source-fn: multi_event_batch_stays_pending_until_boundary_then_syncs@3799 --> | 3799 | 同 timestamp 同 final hash 双碎片与新批 → 断言 | 两碎片均 Pending，verified_view 拒绝且无失败计数；下一时间边界正常结算旧批并验证新批，pending_batch_events 为 2。 |
| `tests::missing_delta_is_reported_only_when_batch_boundary_is_crossed` <!-- source-fn: missing_delta_is_reported_only_when_batch_boundary_is_crossed@3854 --> | 3854 | 缺一碎片再来新边界 → 断言 | 首条不匹配暂 Pending；跨边界结算才 Dirty/HashMismatch，新事件不改档位但进入恢复证据，水位推进到 120。 |
| `tests::explicit_flush_finalizes_last_multi_event_batch` <!-- source-fn: explicit_flush_finalizes_last_multi_event_batch@3902 --> | 3902 | 已完整 Pending 批 → 断言 | 无后续边界时 flush 自证 Synced；重复 flush 为 NoPending，不重复增加 flush 计数。 |
| `tests::changed_hash_disambiguates_distinct_batches_with_same_timestamp` <!-- source-fn: changed_hash_disambiguates_distinct_batches_with_same_timestamp@4245 --> | 4245 | 同时间但不同 final hash 的后一批 → 断言 | hash 改变触发旧 Pending 结算而不是混成同批，后一条立即验证，失败/拒绝计数仍为零。 |
| `tests::snapshot_and_tick_paths_finalize_pending_batch_before_applying` <!-- source-fn: snapshot_and_tick_paths_finalize_pending_batch_before_applying@4280 --> | 4280 | 完整 Pending + 新快照或 tick → 断言 | 两条入口先 flush；快照可 Synced，tick 则安装后 MissingHash/Dirty，每条路径显式 flush 计数为 1。 |

### tests：prefix proof 与 tick 元数据边界

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `tests::verified_batch_promotes_calculated_intra_batch_prefixes_in_arrival_order` <!-- source-fn: verified_batch_promotes_calculated_intra_batch_prefixes_in_arrival_order@3936 --> | 3936 | 三碎片共用 final hash → 断言 | 结算后链按到达顺序包含两个计算前缀及强 final；前缀 TTL 恰 5000ms，可证明 REST 严格前态，until-1 有效、until 无效。 |
| `tests::failed_batch_discards_provisional_prefixes_without_authorizing_rest` <!-- source-fn: failed_batch_discards_provisional_prefixes_without_authorizing_rest@4012 --> | 4012 | 丢失一碎片的局部前缀 → 断言 | final 永远无法验证时 flush 失败清 provisional，verified 链为空，不能用局部计算值误判 REST 落后。 |
| `tests::delayed_batch_finalization_never_renews_an_expired_prefix` <!-- source-fn: delayed_batch_finalization_never_renews_an_expired_prefix@4051 --> | 4051 | 手动过期的 provisional → 断言 | 即使完整批 flush 成功也只留下强 final hash，不重新赋予前缀 5 秒寿命；确定时钟检查到期时为 false。 |
| `tests::adjacent_duplicate_prefix_keeps_earliest_deadline_and_strong_proof_upgrades_it` <!-- source-fn: adjacent_duplicate_prefix_keeps_earliest_deadline_and_strong_proof_upgrades_it@4100 --> | 4100 | 同时间/hash 两个期限再强证明 → 断言 | 相邻重复保留第一次创建/截止，不续期；随后追加强证明将两个期限字段清空，链仍一项。 |
| `tests::provisional_prefixes_clear_on_missing_hash_snapshot_disconnect_and_invalidation` <!-- source-fn: provisional_prefixes_clear_on_missing_hash_snapshot_disconnect_and_invalidation@4121 --> | 4121 | 含 provisional 的 Pending 多分支 → 断言 | 缺 hash、Disconnected、显式失效均清临时证明；替换快照先结算再以 Snapshot 来源清 provisional/verified 链，不残留旧授权。 |
| `tests::intra_batch_prefixes_use_only_the_final_selected_last_trade_wire_value` <!-- source-fn: intra_batch_prefixes_use_only_the_final_selected_last_trade_wire_value@4167 --> | 4167 | 同帧兄弟价格与旧成交值 → 断言 | final hash 选定 0.830 后只提升该 wire 下的前缀，不提升旧元数据算出的 hash；链期限及最终 wire 值均正确。 |
| `tests::tick_size_recovery_requires_verified_metadata_without_advancing_depth_time` <!-- source-fn: tick_size_recovery_requires_verified_metadata_without_advancing_depth_time@4311 --> | 4311 | 时间 150 tick 与数个快照 → 断言 | live tick 使 Dirty 但深度仍 100；旧快照、等时旧值和数值相等但 wire 不同的 0.0010 均失败，等时 wire 精确覆盖才能清 fence 并 Synced。 |
| `tests::stale_live_tick_is_rejected_before_it_can_replace_the_recovery_fence` <!-- source-fn: stale_live_tick_is_rejected_before_it_can_replace_the_recovery_fence@4433 --> | 4433 | 深度 200、tick 150 → 断言 | 拒绝过时公告、保留旧 tick/时间且不创建新 fence，Dirty 原因明确 StaleEvent，避免旧公告抹掉更高约束。 |
| `tests::strictly_newer_verified_snapshot_can_supersede_tick_fence_value` <!-- source-fn: strictly_newer_verified_snapshot_can_supersede_tick_fence_value@4460 --> | 4460 | tick 200、快照 300 且 tick 不同 → 断言 | 严格较新且自证的快照可以覆盖公告值并清 fence，不要求所有未来快照永久维持旧 announced tick。 |
| `tests::websocket_snapshot_without_tick_metadata_cannot_bypass_recovery_fence` <!-- source-fn: websocket_snapshot_without_tick_metadata_cannot_bypass_recovery_fence@4485 --> | 4485 | 恢复中 tick 与省略 tick 的 WS snapshot → 断言 | 即使继承旧 tick 能通过 snapshot hash，也不能绕过公告 fence；结果 Applied/false、UncoveredResyncTickSize，仍无 verified_view。 |
| `tests::tick_fence_uses_timestamp_order_and_fails_closed_when_incomparable` <!-- source-fn: tick_fence_uses_timestamp_order_and_fails_closed_when_incomparable@4532 --> | 4532 | 等时新值、旧值、opaque 公告 → 断言 | fence 接受等时最后值、拒绝旧值；不可比公告把 order_ambiguous 锁住，后续数值时间更新的自证快照也不能普通放行。 |
| `tests::pending_tick_failure_retains_fence_until_snapshot_proves_final_batch` <!-- source-fn: pending_tick_failure_retains_fence_until_snapshot_proves_final_batch@4593 --> | 4593 | 依赖新 tick 的未完整 Pending → 断言 | tick 入口结算旧批失败时仍保存公告 fence，后续碎片只入恢复队列；能证明最终 batch 与 tick 的快照才完整恢复并清 fence。 |

### tests：拒绝、RecoveryToken 与基础恢复

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `tests::stale_increment_is_rejected_and_marks_dirty` <!-- source-fn: stale_increment_is_rejected_and_marks_dirty@4647 --> | 4647 | 当前 200、增量 199 → 断言 | 变更前拒绝且保留最佳买价，Dirty/StaleEvent，rejected_events 增 1。 |
| `tests::stale_increment_takes_precedence_over_pending_batch_settlement` <!-- source-fn: stale_increment_takes_precedence_over_pending_batch_settlement@4670 --> | 4670 | Pending 110、增量 109 → 断言 | 先报 StaleEvent 而不是尝试旧 Pending hash 失败；hash 失败计数仍零，明确拒绝优先级。 |
| `tests::old_live_snapshot_is_rejected_without_rollback` <!-- source-fn: old_live_snapshot_is_rejected_without_rollback@4701 --> | 4701 | 当前 200、快照 199 → 断言 | SnapshotRollback 发生在地图替换前，保留当前档位与时间并 Dirty。 |
| `tests::recovery_token_tracks_unsafe_incarnations_but_not_begin_resync` <!-- source-fn: recovery_token_tracks_unsafe_incarnations_but_not_begin_resync@4724 --> | 4724 | Synced/Pending 标脏与重复 begin 路径 → 断言 | 新不安全周期 incarnation+1，重复 Dirty 不变，保持 floor 的 begin 不变；Resyncing 回 Dirty 只增 revision，Pending 标脏也开新 incarnation。 |
| `tests::recovery_token_revises_for_every_buffer_and_metadata_fence_change` <!-- source-fn: recovery_token_revises_for_every_buffer_and_metadata_fence_change@4769 --> | 4769 | 恢复中增量/重复增量/成交/tick → 断言 | 每次入队包括重复帧都改变 token，成交与新 tick fence 也改变；完全相同 tick 不改变，同周期 incarnation 恒定。 |
| `tests::recovery_token_revises_for_proof_invalidation_failed_merge_and_completion` <!-- source-fn: recovery_token_revises_for_proof_invalidation_failed_merge_and_completion@4807 --> | 4807 | 失效、坏快照 150、成功 160 → 断言 | 首次失效修订、重复幂等；失败候选带来的更高水位必须修订，恢复成功也修订而不另开 incarnation，旧异步结果因此过期。 |
| `tests::dirty_to_resyncing_to_synced_recovery_is_complete` <!-- source-fn: dirty_to_resyncing_to_synced_recovery_is_complete@4848 --> | 4848 | 断连、epoch150、快照200 → 断言 | 验证显式恢复返回 Applied/verified=true、正确档位及最终时间，覆盖正常 Dirty→Resyncing→Synced。 |
| `tests::resync_epoch_rejects_older_snapshot` <!-- source-fn: resync_epoch_rejects_older_snapshot@4868 --> | 4868 | 当前200、请求150、快照149 → 断言 | begin 不能降低已有下界，旧快照拒绝且原买档保留，Dirty/SnapshotRollback。 |
| `tests::captured_transport_gap_replay_is_independent_of_resync_start_timing` <!-- source-fn: captured_transport_gap_replay_is_independent_of_resync_start_timing@4892 --> | 4892 | 捕获 transport-gap fixture → 断言 | 无论 begin 在 delta 前后，固定 gap、seed 加完整 delta 都可恢复到期望 hash，缓冲期间不发布候选；compound replay 不等价于单 seed 根。 |
| `tests::transport_gap_requires_strict_coverage_complete_queue_and_retains_hard_failures` <!-- source-fn: transport_gap_requires_strict_coverage_complete_queue_and_retains_hard_failures@4939 --> | 4939 | gap 的硬失效/旧等时/缺帧/错hash/乱序/溢出/tick 变体 → 断言 | 有限 replay 例外必须严格覆盖 gap 且队列完整，硬错误不能被再次断连降级；无新 delta 时旧等 floor 精确 hash 仍可恢复，不同 hash 失败。另验证 Pending/显式 epoch 可抬高 gap 前沿，旧代队列总清空。 |
| `tests::older_snapshot_recovers_new_book_when_buffer_proves_latest_watermark` <!-- source-fn: older_snapshot_recovers_new_book_when_buffer_proves_latest_watermark@5059 --> | 5059 | 空簿先缓冲1000/1001，再用旧1000根 → 断言 | 完整队列可以授权旧 seed replay 到最新水位/hash，成功后清恢复队列/水位，返回 levels 仍为 snapshot 档位数。 |
| `tests::older_snapshot_settles_a_complete_same_timestamp_buffer_for_proof` <!-- source-fn: older_snapshot_settles_a_complete_same_timestamp_buffer_for_proof@5100 --> | 5100 | 1000根、完整1001双碎片 → 断言 | 旧 seed 例外会主动结算完整尾批，必须直接 Synced 且等于目标 hash，不能仅凭 Pending 宣告证明完成。 |
| `tests::older_snapshot_without_final_buffer_hash_remains_a_rollback` <!-- source-fn: older_snapshot_without_final_buffer_hash_remains_a_rollback@5127 --> | 5127 | 最新缓存帧缺 hash → 断言 | 没有 final hash 目标就不能用旧 seed，返回 SnapshotRollback，仍保留缓存与最新水位以便下一轮。 |
| `tests::older_snapshot_failed_proof_preserves_buffer_and_fence` <!-- source-fn: older_snapshot_failed_proof_preserves_buffer_and_fence@5146 --> | 5146 | 最新帧带错误 final hash → 断言 | 旧 seed replay/结算失败为 HashMismatch，不消费原恢复队列或水位，不能将失败 candidate 部分提交。 |
| `tests::older_snapshot_cannot_use_a_post_overflow_buffer_as_complete_proof` <!-- source-fn: older_snapshot_cannot_use_a_post_overflow_buffer_as_complete_proof@5173 --> | 5173 | 填满并溢出后又收到 proof 帧 → 断言 | 新帧不能修复已丢连续性，旧根仍 SnapshotRollback；保留溢出后的新队列，不冒充全过程证明。 |
| `tests::continuity_gap_invalidates_buffered_rollback_proof_even_while_dirty` <!-- source-fn: continuity_gap_invalidates_buffered_rollback_proof_even_while_dirty@5218 --> | 5218 | 已 Dirty 缓存正确帧后 Disconnected → 断言 | 重复标脏仍必须硬失效旧 replay proof，旧 seed 被拒绝；队列/水位保留用于诊断，而非继续授权。 |
| `tests::incomparable_resync_epoch_never_accepts_a_verified_snapshot` <!-- source-fn: incomparable_resync_epoch_never_accepts_a_verified_snapshot@5260 --> | 5260 | opaque-a 根与 opaque-b 快照 → 断言 | hash 自证不能替代时间覆盖，恢复为 AmbiguousResyncCutoff/Dirty，原盘口/时间不变。 |

### tests：恢复 replay、cutoff 与 lineage

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `tests::resync_replays_full_frames_and_sibling_last_trade_candidates` <!-- source-fn: resync_replays_full_frames_and_sibling_last_trade_candidates@5294 --> | 5294 | 两个深度碎片含兄弟资产0.83 → 断言 | 全帧缓存保留 sibling 候选，普通恢复可交付 Pending，flush 后用0.830正确验证；恢复队列与水位清除，不能只缓存本资产条目。 |
| `tests::disconnected_watermark_rejects_an_older_snapshot_before_proof_replay` <!-- source-fn: disconnected_watermark_rejects_an_older_snapshot_before_proof_replay@5371 --> | 5371 | 硬断连后观察150、快照149 → 断言 | 即使有缓存 hash，已失效连续性不能用旧 seed；回放前就 SnapshotRollback，队列/水位仍在。 |
| `tests::dirty_equal_timestamp_snapshot_requires_matching_hash` <!-- source-fn: dirty_equal_timestamp_snapshot_requires_matching_hash@5413 --> | 5413 | Dirty观察110、新旧两个110快照 → 断言 | 同时间旧内容自证也不能覆盖 observed hash，重复尝试仍 Ambiguous；只有匹配最新完整 hash 的快照才同步。 |
| `tests::resync_equal_timestamp_without_hash_cutoff_requires_matching_snapshot_hash` <!-- source-fn: resync_equal_timestamp_without_hash_cutoff_requires_matching_snapshot_hash@5472 --> | 5472 | epoch前帧与同时间不匹配快照 → 断言 | 早于 epoch 的帧不入队，无法确定 equal cutoff 时失败且不造 lineage；追平 hash 的快照成功并以已验证 WS cutoff 锚定一项强证明，不承认旧 snapshot 是严格前态。 |
| `tests::resync_equal_timestamp_hash_cutoff_replays_only_later_batches` <!-- source-fn: resync_equal_timestamp_hash_cutoff_replays_only_later_batches@5532 --> | 5532 | equal_cutoff_fixture → 断言 | 自证快照与第一条缓存 hash 相同就跳过 cutoff 及之前深度，回放后续同时间不同 hash，形成 anchor+final 两项强 lineage，REST 前态判定为真。 |
| `tests::resync_replay_never_mints_fresh_intra_batch_prefix_proof` <!-- source-fn: resync_replay_never_mints_fresh_intra_batch_prefix_proof@5573 --> | 5573 | equal cutoff 后 replay 双碎片 → 断言 | 恢复尾批 Pending 且 provisional 为空，之后正常 flush 链只有强 cutoff/final；replay 中计算出的局部 hash 没有新 TTL，不能授权 REST 前态。 |
| `tests::invalidated_equal_cutoff_proof_cannot_seed_ws_lineage` <!-- source-fn: invalidated_equal_cutoff_proof_cannot_seed_ws_lineage@5645 --> | 5645 | equal cutoff 缓存后显式失效 → 断言 | 即使快照 hash 对上历史缓存也不能锚定旧 WS proof，结果 Ambiguous/Dirty，链为空且 REST 前态判定 false。 |
| `tests::disconnected_session_ws_lineage_cannot_authorize_rest_cutoff` <!-- source-fn: disconnected_session_ws_lineage_cannot_authorize_rest_cutoff@5674 --> | 5674 | 正常强链建立后断连保留floor → 断言 | 旧会话曾能证明前态，但断连清 lineage，REST 旧等时快照不能借已断开链逃过恢复约束，失败后仍空链。 |
| `tests::post_overflow_equal_cutoff_cannot_seed_ws_lineage` <!-- source-fn: post_overflow_equal_cutoff_cannot_seed_ws_lineage@5709 --> | 5709 | 溢出后收到 equal-cutoff 相关帧 → 断言 | 硬失效不能被后来的同时间 hash 匹配复活；恢复 Ambiguous/Dirty，无 anchor 或 REST 裁决授权。 |
| `tests::bad_snapshot_hash_cannot_seed_equal_cutoff_lineage` <!-- source-fn: bad_snapshot_hash_cannot_seed_equal_cutoff_lineage@5759 --> | 5759 | 有缓存 cutoff、snapshot hash 篡坏 → 断言 | 快照须先自证，再谈 cutoff；HashMismatch 失败不会写入 WS lineage，原有缓存 hash 不替代 snapshot 验证。 |
| `tests::resync_cutoff_never_hides_out_of_order_depth_arrivals` <!-- source-fn: resync_cutoff_never_hides_out_of_order_depth_arrivals@5788 --> | 5788 | cutoff110后到旧帧100 → 断言 | 不能先切掉 cutoff 前帧而隐藏到达乱序，保留两帧并 Ambiguous；严格覆盖所有深度事件的130新快照才可恢复。 |
| `tests::resync_rejects_a_cutoff_that_arrived_after_a_newer_delta` <!-- source-fn: resync_rejects_a_cutoff_that_arrived_after_a_newer_delta@5832 --> | 5832 | 先120后110 cutoff → 断言 | hash 相同 cutoff 不能覆盖先到的新帧造成的乱序，恢复 Dirty/含糊，原时间100与两帧队列不变。 |
| `tests::resync_tail_batch_stays_pending_until_normal_finalization` <!-- source-fn: resync_tail_batch_stays_pending_until_normal_finalization@5866 --> | 5866 | 普通恢复只缓存尾批第一碎片 → 断言 | 完成返回 Applied/false 与 Pending，不提前报 hash 失败；后续第二碎片及 flush 才 Synced，恢复证据已清不会混成旧 proof。 |
| `tests::pending_handoff_preserves_hash_proof_when_marked_dirty` <!-- source-fn: pending_handoff_preserves_hash_proof_when_marked_dirty@5902 --> | 5902 | 恢复交接 Pending 后再次断连 → 断言 | 标脏保留该 Pending 批的 expected hash floor；同时间旧状态快照失败，完整 final hash 快照才可恢复，防止交接期丢证明。 |
| `tests::resync_buffer_overflow_fails_closed_and_keeps_latest_watermark` <!-- source-fn: resync_buffer_overflow_fails_closed_and_keeps_latest_watermark@5960 --> | 5960 | 满队列、额外深度帧及tick5000 → 断言 | 溢出返回固定容量错误、清深度队列但留最新水位及 tick fence，深度时间不随 tick 前进；仅覆盖深度不够，必须自证到5000并覆盖tick后清 fence。 |
| `tests::buffered_replay_hash_failure_never_exposes_synced` <!-- source-fn: buffered_replay_hash_failure_never_exposes_synced@6058 --> | 6058 | 普通 replay 尾帧错 final hash → 断言 | 恢复可先 Pending 而非瞬间暴露 Synced；flush 才 HashMismatch/Dirty，并把尾批时间110保留成恢复水位。 |
| `tests::failed_replay_is_transactional_and_preserves_the_full_recovery_queue` <!-- source-fn: failed_replay_is_transactional_and_preserves_the_full_recovery_queue@6091 --> | 6091 | 错基础快照、缺碎片、成交通知及tick fence → 断言 | 深度/元数据/成交时间/混合队列/tick fence 都与恢复前相同，失败只保留更高安全边界并 Dirty；随后正确追平快照能恢复到 final hash。 |
| `tests::dirty_last_trade_is_staged_before_resync_delta_without_raising_depth_floor` <!-- source-fn: dirty_last_trade_is_staged_before_resync_delta_without_raising_depth_floor@6178 --> | 6178 | Dirty时成交120先于深度110到达 → 断言 | 成交公告留队但水位仍100，按到达先提供0.820候选，再验证较早exchange时间的深度帧，说明成交时间不能当深度 floor。 |
| `tests::resync_replays_multiple_last_trade_notifications_in_arrival_order` <!-- source-fn: resync_replays_multiple_last_trade_notifications_in_arrival_order@6207 --> | 6207 | 两个成交公告与两帧交错 → 断言 | 不可只留下最新成交通知；按到达顺序让第一帧用0.820、第二帧用0.770自证，最终 hash/wire 正确。 |
| `tests::dirty_recovery_replays_all_last_trade_notifications_in_arrival_order` <!-- source-fn: dirty_recovery_replays_all_last_trade_notifications_in_arrival_order@6243 --> | 6243 | Dirty缓存equal cutoff、两次公告和同时间批 → 断言 | begin 前收集的通知同样完整重放；cutoff 后各帧需不同成交候选才能依次验证，最终0.770及hash正确。 |
| `tests::current_session_ws_hash_chain_proves_only_a_strict_prior_state` <!-- source-fn: current_session_ws_hash_chain_proves_only_a_strict_prior_state@6290 --> | 6290 | 同时间连续两次强WS自证 → 断言 | 第一 hash 可证明比当前第二 hash 旧，当前自己不能当严格前态；显式硬失效后历史前态授权立刻消失。 |
| `tests::continuity_gap_cannot_accept_a_conflicting_same_timestamp_snapshot` <!-- source-fn: continuity_gap_cannot_accept_a_conflicting_same_timestamp_snapshot@6319 --> | 6319 | 保留已验证floor的断连与冲突同时间REST → 断言 | 自证冲突快照仍 Ambiguous/Dirty，原 hash 保留；snapshot自证不等于能覆盖断连前已验证同时间状态。 |
| `tests::fresh_ws_session_snapshot_arbitrates_same_timestamp_without_rest_rollback_escape` <!-- source-fn: fresh_ws_session_snapshot_arbitrates_same_timestamp_without_rest_rollback_escape@6345 --> | 6345 | 同一冲突完整簿走REST/新WS两路 → 断言 | REST路径仍失败且保留旧hash；新会话入口可以自证后更换同时间根并清旧lineage，不把该权限普遍授予REST。 |

### tests：状态转换、成交候选与缺失数据

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `tests::all_legal_cross_state_transitions_have_explicit_paths` <!-- source-fn: all_legal_cross_state_transitions_have_explicit_paths@6374 --> | 6374 | Synced→Dirty→Resyncing 等路径 → 断言 | 重复Dirty保持首个状态细节；Resyncing可被新故障退回Dirty，再显式begin/complete恢复Synced，覆盖允许的控制转换。 |
| `tests::illegal_state_transitions_and_live_updates_are_rejected` <!-- source-fn: illegal_state_transitions_and_live_updates_are_rejected@6397 --> | 6397 | 错状态的begin/complete/live snapshot/delta → 断言 | Synced不能直接begin/complete，Dirty不能complete或走live snapshot，Resyncing不能重复begin；每条返回带实际kind的TransitionError或NotSynced。 |
| `tests::price_change_hash_selects_direct_or_complementary_last_trade_metadata` <!-- source-fn: price_change_hash_selects_direct_or_complementary_last_trade_metadata@6463 --> | 6463 | 本资产和兄弟资产价格两组 → 断言 | 全帧收集直接/互补候选，但仅改变本资产一个档位；hash唯一选择0.790或0.180，序列化保留三位summary拼写且无失败计数。 |
| `tests::last_trade_candidate_survives_across_one_pending_batch` <!-- source-fn: last_trade_candidate_survives_across_one_pending_batch@6520 --> | 6520 | 第一碎片含sibling候选、第二碎片不含 → 断言 | 候选不能每帧重置，必须贯穿同一Pending批直到flush，最后用0.830自证并保留wire。 |
| `tests::prior_last_trade_notification_supplies_candidates_to_next_hash` <!-- source-fn: prior_last_trade_notification_supplies_candidates_to_next_hash@6576 --> | 6576 | 先收到0.82成交通知再深度增量 → 断言 | 未带hash通知暂存互补候选，下一hash选择0.180；后续相同通知只是迟到确认，不破坏Synced。 |
| `tests::numeric_last_trade_match_does_not_discard_distinct_summary_spelling` <!-- source-fn: numeric_last_trade_match_does_not_discard_distinct_summary_spelling@6604 --> | 6604 | 已装0.79、通知0.79、hash需0.790 → 断言 | 即使数值相同，必须保留不同wire候选让hash选定三位summary；最终重算hash和wire_eq均正确。 |
| `tests::hashless_increment_is_applied_but_fails_closed` <!-- source-fn: hashless_increment_is_applied_but_fails_closed@6634 --> | 6634 | 无hash目标增量 → 断言 | 档位确已应用、返回Applied/false，Dirty/MissingHash且unverified计数1，不能将applied当安全确认。 |
| `tests::hashless_snapshot_is_installed_but_never_claims_synced` <!-- source-fn: hashless_snapshot_is_installed_but_never_claims_synced@6657 --> | 6657 | 完整元数据但无hash的初始WS簿 → 断言 | 初始化可保留可观察档位，但Dirty/MissingHash，未验证计数1，绝不虚构授权hash。 |
| `tests::websocket_snapshot_without_hash_metadata_is_dirty_not_false_synced` <!-- source-fn: websocket_snapshot_without_hash_metadata_is_dirty_not_false_synced@6685 --> | 6685 | 有服务端hash、缺全部summary元数据 → 断言 | hash字符串存在不够，计算不可用导致Dirty/HashUnavailable与未验证计数，不误报普通hash不匹配或Synced。 |
| `tests::conflicting_hashes_reject_event_before_mutation` <!-- source-fn: conflicting_hashes_reject_event_before_mutation@6712 --> | 6712 | 同资产两条change携不同hash → 断言 | 返回ConflictingHashes并保留原买卖档，观察时间仍进入恢复水位110；确保不部分应用首条change。 |
| `tests::ordinary_reads_remain_available_while_dirty` <!-- source-fn: ordinary_reads_remain_available_while_dirty@6738 --> | 6738 | 已交叉簿显式标脏 → 断言 | 普通top-of-book/is_crossed仍可诊断，交叉价差None；verified_view拒绝且dirty_for可读，区分可观察与可交易。 |

## 阅读与验证提示

- 本页范围仅为 Git 跟踪文件 `crates/pm-orderbook/src/lib.rs`，一对一讲解页为本文；不包含导出的 `replay.rs` 本体或其独立函数。源码共 6750 行，共 232 个 `fn` 声明，含 14 个 `pub const fn`；不能用只匹配普通 `pub fn` 的正则验覆盖。
- 阅读顺序建议：类型与 `Default` → `apply_price_change_checked_inner` → `settle_pending_batch` → `install_resync_snapshot` → proof/lineage helpers → 对应失败路径测试。`BookHashError`/`TransitionError` 的空 `impl Error` 没有新具名函数，派生 trait 也不虚构 source-fn 条目。
- 核对 CAS 时联读上层 target-refresh 的 `preflight`/`commit_snapshot`：先捕获请求的连接/恢复身份，异步 I/O 后持锁再次检查，旧结果丢弃；本文件仅提供可比较 token 和事务候选提交语义。begin 本身不保证 token 永远不变，它如推进 floor 仍会修订。
- 快照输入的 asset/market 约束需上层保证：通用安装允许换标识，live快照入口没有像delta那样先过滤目标；新会话入口也依赖调用者会话授权。不要把单个函数注释推导成全链路身份验证。
- 关联 fixture：[rest_book_empty_last_trade.json](../../../../../crates/pm-core/tests/fixtures/rest_book_empty_last_trade.json)、[verified-pending-successor.jsonl](../../../../../crates/pm-orderbook/tests/fixtures/verified-pending-successor.jsonl)、[transport-gap-rest-delta.json](../../../../../crates/pm-orderbook/tests/fixtures/transport-gap-rest-delta.json)。它们由 include_str 编译期载入；这里的文档不复制真实环境标识或部署状态。
- 本地可运行命令（本次文档任务不运行 cargo，由父代理统一执行）：`cargo test -p pm-orderbook --lib`；可按测试名过滤 `cargo test -p pm-orderbook recovery_token_`、`cargo test -p pm-orderbook resync_`。本页验证使用函数声明与 `source-fn` 的 `(name,line)` 多重集精确对照、Markdown相对路径存在性检查，以及 `git diff --check`。
- 边界：hash一致只说明协议完整摘要吻合，不等于盘口一定非交叉或连接一定在线；普通getter不限状态。系统墙钟参与prefix TTL，回退/到期采取失败关闭；进程内token采用有限宽整数，不承诺跨重启唯一。队列与lineage都有容量上限，证明丢失不能靠后续单帧自动修复。
