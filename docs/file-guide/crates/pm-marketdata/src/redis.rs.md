# `crates/pm-marketdata/src/redis.rs`

源码：[redis.rs](../../../../../crates/pm-marketdata/src/redis.rs) · 基线 `c676e9e`。

## 职责与关联

这是内存订单簿到 Redis 的异步物化边界，不是订单簿真相来源。`RedisPublisherHandle` 接收资产/健康/退市意图，独立 Tokio worker 从 `SharedBookSet` 读取**最新**状态，合并同资产通知，再输出 top、可选 verified snapshot、独立 reference evidence、source catalog 与健康门控。Redis 故障不回滚订单簿应用。

主要关联为同 crate 的 `ws`（共享 BookSet、断线状态、订阅退市）、`discovery`（市场目录）、`reference_evidence`（raw/journal/checkpoint/lineage）、`metrics`（共享原子计数器），以及 `pm-orderbook`（校验状态与深度）。消费者侧是 `pm-validator`；集成回归见 [redis_materialized_view.rs](../tests/redis_materialized_view.rs.md)。本文件末尾还包含两个 worker 内部回归及测试 helper。

### Redis 协议与原子性边界

- RESP 编解码和连接复用由 redis-rs 承担，本文件没有手写 RESP parser。URL 解析不拨号，首个操作才创建 Tokio multiplexed connection；出错/超时会废弃缓存，下一次重连。
- 每资产四个 key 使用同一 `{asset:...}` hash tag。live 写与 tombstone 使用 Lua 脚本做原子检查/修改，**不是**手写 `MULTI/EXEC`；文中“事务”指这一原子边界。生命周期 token 为 `epoch:revision:producer`：旧 epoch 或同 epoch 旧 revision 为成功 no-op；同 epoch 异 producer 报错；更高 epoch 接管既有 key 还要求 takeover（全量发布开启，普通增量/删除不开启）。返回 0/1 都映射为 `Ok(())`，所以成功计数不是服务端实际修改数。
- top 总会写；Synced 才写 snapshot。非 Synced **不删除旧 snapshot**，它留到自身 TTL；消费者必须检查 top 状态和版本，不能把历史 snapshot 当当前可交易视图。reference evidence 每次必须 SET 或 DEL，不能遗留旧证明。
- health 的 `HSET`/`EXPIRE` 是普通 pipeline，没有 `.atomic()`；catalog/gate 的 `SET ... EX` 也是普通 pipeline。不能把三类健康 key 或整个全量 sweep 描述成一笔全局事务。

## 主要类型与约束

- `REDIS_VIEW_SCHEMA_VERSION = 2`：top、snapshot、catalog 使用 v2；reference evidence/gate/retired archive 使用独立 `REFERENCE_EVIDENCE_SCHEMA_VERSION`（当前证据 schema v1），不是跟随 v2。`RedisSyncState` 为 Synced/Pending/Dirty/Resyncing，结构化 reason 使用 snake_case tag；recovery token 只放独立证据，包含 incarnation/revision。
- `RedisTopDocument` 保存 view_version、交易所 timestamp、单调 publication time、状态/原因、dirty 时长和 best bid/ask/spread。只有 Synced 有 verified hash。`RedisSnapshotDocument` 含完整有序深度及 `verified_ws_hash_chain`；链的前缀有效期由订单簿产生，心跳只复制、不续期。
- `RedisAssetWrite/Delete` 携带 producer epoch、revision、takeover 权限和同槽 lifecycle key。live lifecycle 永久保存；删除 top/snapshot/evidence 后 lifecycle tombstone 使用退休证据 TTL。较新 live 重加会用持久 SET 清除 tombstone TTL。
- `RedisReferenceEvidenceDocument` 将同一 view_version 与 producer、recovery token、global epoch、ingress fence、完整 lineage 和 journal/raw checkpoint 绑定。`ReferenceEvidenceReadiness` 区分 Ready、AwaitingPersistence、Unavailable；等待持久化时先 DEL 并安排定向重试，失效 lineage 不伪造证明。
- `RedisReferenceEvidenceHealthDocument` 是 source 全局 Invalid/Ready 门控，消费者需在取资产证明前后读取。全量 sweep 先 Invalid，写 catalog/live/retired deletes/health 后，只有 epoch/健康快照稳定、writers healthy 且无新强制重扫才 Ready；写 Ready 后再检查一次，变化立即补 Invalid。
- `RedisRetiredReferenceEvidenceDocument` 内嵌冻结的 top/snapshot/evidence JSON 字符串，以 asset/producer/root 定位。等待 settle 和 raw/journal 持久化收敛后冻结 bytes 与绝对 `expires_at_ms`；精确重试不续期，异 bytes 碰撞报错，已过期不存在的归档不得复活。新 incarnation 不得抹掉旧 root 审计归档。
- `RedisPublisherConfig` 默认容量 1024、coalesce 2ms、全资产重发布 60s、top TTL 180s、snapshot 1h、归档 24h/settle 30s、health TTL 90s/心跳30s、操作超时2s、退避100ms至30s。top=0 表示持久，republish=0 只关闭全资产心跳；非零 top 必须严格大于 republish，`EX` TTL 至少整秒。catalog 和 live evidence 跟随 top TTL，gate 跟随 health TTL。
- `OverflowIntents` 按 asset/component 合并，revision 只取更新者；资产 overflow 用 try_lock，竞争转全量重扫。健康 overflow 仍用可恢复的阻塞 mutex，不应将所有调用概括成绝无锁等待。退市使用独立无界通道，避免普通有界队列背压丢失 tombstone/归档权威。
- `WorkerState` 分离 pending/live lifecycle、retired intents、待归档、持久化重试资产、gate 快照和 Redis 退避。`RedisPublisherReport` 报未完成义务及 drain_incomplete；关闭两条通道后正常排空，遇失败退避可退出并明确报未完成，不是无限保证投递。本文件不裁剪原始证据文件；这里的 pruning 是移除已覆盖意图/不再存在资产的重试与过期 Redis key，底层 lineage/文件保留由相关模块负责。

## 函数逐项说明

### key 与客户端边界

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `asset_top_key` <!-- source-fn: asset_top_key@36 --> | 36 | asset id → String | 构造 v2 同槽 top key，不访问 Redis；asset id 原样插入。 |
| `asset_snapshot_key` <!-- source-fn: asset_snapshot_key@42 --> | 42 | asset id → String | 构造同资产 snapshot key，与 top 共享 hash tag 以支持 Lua 原子写。 |
| `asset_reference_evidence_key` <!-- source-fn: asset_reference_evidence_key@48 --> | 48 | asset id → String | 构造 live reference-evidence key，供每次原子发布 SET/DEL。 |
| `asset_lifecycle_key` <!-- source-fn: asset_lifecycle_key@54 --> | 54 | asset id → String | 返回 lifecycle-revision key，用作 live/退市写入的单调服务端栅栏。 |
| `retired_reference_evidence_key` <!-- source-fn: retired_reference_evidence_key@60 --> | 60 | asset、producer、root seq → String | 构造 root 专属不可变归档 locator；同资产不同进程或重加根不会共用归档。 |
| `source_reference_evidence_health_key` <!-- source-fn: source_reference_evidence_health_key@72 --> | 72 | source → String | 构造 v2 source 证据 gate key，不与单资产事务绑定。 |
| `source_catalog_key` <!-- source-fn: source_catalog_key@78 --> | 78 | source → String | 构造完整市场目录 key；source 合法性由 publisher config 验证。 |
| `runtime_health_key` <!-- source-fn: runtime_health_key@138 --> | 138 | source、component → String | 构造兼容 v1 的 runtime hash key，组件后缀由 `as_str` 决定。 |
| `RedisViewError::new` <!-- source-fn: new@441 --> | 441 | 可转字符串消息 → Self | 把运输层、序列化或 mock 错误封装为统一错误，避免调用者依赖 redis-rs 错误类型。 |
| `RedisViewClient::claim_producer_epoch` <!-- source-fn: claim_producer_epoch@458 --> | 458 | source、producer → boxed Result u64 future | 必须实现的 epoch 领取契约；worker 在任何资产变更前等待其返回正数。 |
| `RedisViewClient::write_asset` <!-- source-fn: write_asset@465 --> | 465 | RedisAssetWrite → boxed Result future | 必须实现资产原子写接口；生产实现同时处理生命周期和 evidence，不仅写 top。 |
| `RedisViewClient::delete_asset`（默认） <!-- source-fn: delete_asset@468 --> | 468 | delete → boxed Ok future | 默认忽略请求、成功 no-op，供旧 fake 兼容；真正删除保证依赖实现覆盖。 |
| `RedisViewClient::write_retired_reference_evidence`（默认） <!-- source-fn: write_retired_reference_evidence@474 --> | 474 | archive write → boxed Ok future | 默认不落库；生产客户端覆盖后才提供不可变归档语义。 |
| `RedisViewClient::write_health` <!-- source-fn: write_health@482 --> | 482 | health slice → boxed Result future | 必须实现健康批量写契约，供独立心跳更新三个组件。 |
| `RedisViewClient::write_catalog`（默认） <!-- source-fn: write_catalog@485 --> | 485 | catalog → boxed Ok future | 默认成功忽略目录，保留旧 mock 的源兼容性，不表示目录已经存储。 |
| `RedisViewClient::write_reference_evidence_health` <!-- source-fn: write_reference_evidence_health@490 --> | 490 | gate write → boxed Result future | 必须实现全局证据门替换；worker 用它建立 sweep 前后的 fail-closed 边界。 |
| `RedisViewClient::invalidate`（默认） <!-- source-fn: invalidate@496 --> | 496 | &self → () | 默认空实现；连接型实现应丢弃故障缓存，fake 可用来记录失效次数。 |
| `RedisMaterializedViewClient::from_url` <!-- source-fn: from_url@513 --> | 513 | Redis URL → Result Self | 仅解析 URL 并建立空连接槽；解析失败转 RedisViewError，不做网络 I/O。 |
| `RedisMaterializedViewClient::connection` <!-- source-fn: connection@524 --> | 524 | &self → Result multiplexed connection | 优先克隆缓存；缺失时异步连接，然后用 mutex 的 get_or_insert 保存/复用竞争胜出连接。拨号错误返回，不跨 await 持锁。 |
| `RedisMaterializedViewClient::execute` <!-- source-fn: execute@540 --> | 540 | pipeline → Result () | 获取连接后 query_async；命令/RESP 解码错误使缓存失效并转统一错误。连接创建失败直接传播。 |
| `RedisMaterializedViewClient as RedisViewClient::claim_producer_epoch` <!-- source-fn: claim_producer_epoch@554 --> | 554 | source、忽略 producer → epoch future | 对 source 专属计数 key 发 INCR，以 Redis 单调数区分进程重启；命令错误 invalidate 后返回。 |
| `RedisMaterializedViewClient as RedisViewClient::write_asset` <!-- source-fn: write_asset@573 --> | 573 | asset write → Result future | Lua 先验证 epoch/revision/producer，再写 top（可 EX）、可选 snapshot（EX）、evidence SET/DEL 和持久 lifecycle。旧命令为成功 no-op；非法 token/碰撞或 Redis I/O 错误 invalidate；无 snapshot 不清理历史 snapshot。 |
| `RedisMaterializedViewClient as RedisViewClient::delete_asset` <!-- source-fn: delete_asset@646 --> | 646 | tombstone → Result future | 相同生命周期栅栏下 DEL 三个 live key，并 EX 写 tombstone token；旧删除不能误删新 producer/新版本。错误使连接失效。 |
| `RedisMaterializedViewClient as RedisViewClient::write_retired_reference_evidence` <!-- source-fn: write_retired_reference_evidence@691 --> | 691 | frozen archive → Result future | Lua 使用 Redis TIME，缺失且未过期才 SET PXAT；已有相同 bytes 成功但不续期，异 bytes 返回 collision。脚本/I/O 错误 invalidate，已过期缺失 key 成功忽略。 |
| `RedisMaterializedViewClient as RedisViewClient::write_health` <!-- source-fn: write_health@722 --> | 722 | health slice → Result future | 空批直接成功；否则逐 key 组 HSET 字段与 EXPIRE，普通 pipeline 执行，并非跨 key 原子事务。 |
| `RedisMaterializedViewClient as RedisViewClient::write_catalog` <!-- source-fn: write_catalog@744 --> | 744 | catalog write → Result future | SET 完整 JSON，按可选 ttl 附 EX；无 ttl 则持久，错误经 execute 传播。 |
| `RedisMaterializedViewClient as RedisViewClient::write_reference_evidence_health` <!-- source-fn: write_reference_evidence_health@756 --> | 756 | gate write → Result future | SET JSON EX health TTL，整值替换 Invalid/Ready gate；失败由 execute 废弃连接。 |
| `RedisMaterializedViewClient as RedisViewClient::invalidate` <!-- source-fn: invalidate@773 --> | 773 | &self → () | 锁住连接槽置 None，现有克隆可能仍在飞行；后续操作重新连接。 |
| `HealthComponent::as_str` <!-- source-fn: as_str@801 --> | 801 | component → 静态 str | const 映射 market_ws/discovery/orderbook_validation，固定 legacy health key 后缀。 |

### 配置、句柄与任务创建

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `RedisRuntimeHealth::new` <!-- source-fn: new@822 --> | 822 | state → Self | 构造状态字符串和空的自定义字段映射，尚不提交 Redis。 |
| `RedisRuntimeHealth::with_field` <!-- source-fn: with_field@831 --> | 831 | self、field、value → Self | 插入/覆盖字符串字段并返回自身，支持链式构造健康报告。 |
| `RedisPublisherConfig::default` <!-- source-fn: default@871 --> | 871 | 无 → Self | 设置默认队列/TTL/心跳/退避，top TTL 为重发布周期三倍；默认 producer 身份应由实际运行配置替换。 |
| `RedisPublisherConfig::validate` <!-- source-fn: validate@923 --> | 923 | &self → Result () | 验证 source 字符集、非空 producer、非零容量、整秒 TTL、top 与 republish 严格关系、非零健康/超时/初退避及 cap。按首次违规返回具体配置错误，不启动任务。 |
| `PublisherCounters::snapshot` <!-- source-fn: snapshot@1026 --> | 1026 | 原子计数器 → metrics | Relaxed 读取所有计数构造值快照，无锁但不保证所有字段来自同一瞬间。 |
| `RedisPublisherHandle as Debug::fmt` <!-- source-fn: fmt@1100 --> | 1100 | formatter → fmt::Result | 显示通道剩余容量和 metrics，non_exhaustive 隐去内部通道/同步结构。 |
| `RedisPublisherHandle::notify_asset` <!-- source-fn: notify_asset@1111 --> | 1111 | asset、change → enqueue result | 分配共享单调 revision，构造非退市意图 try_send；通知不包含订单簿副本，worker 发布时再取最新状态。 |
| `RedisPublisherHandle::retire_asset` <!-- source-fn: retire_asset@1127 --> | 1127 | asset → enqueue result | 转交无 evidence 的退市路径；仍走专用通道，不会受普通有界通道满阻塞。 |
| `RedisPublisherHandle::retire_asset_with_evidence` <!-- source-fn: retire_asset_with_evidence@1132 --> | 1132 | asset、可选冻结 authority → enqueue result | 分配退市 revision、增加接收计数，向无界退休通道送意图；关闭则计 closed 并返回 Closed，保存的 authority 后续可用于旧 root 归档。 |
| `RedisPublisherHandle::report_health` <!-- source-fn: report_health@1157 --> | 1157 | component、health → enqueue result | 分配 revision 并入普通队列/overflow，替换组件缓存，后续心跳反复刷新。 |
| `RedisPublisherHandle::request_full_resync` <!-- source-fn: request_full_resync@1171 --> | 1171 | &self → enqueue result | 先 Release 设置 force 标志，再投递唤醒意图；即使队满也保存重扫栅栏，可使正在执行的 sweep 不开旧 Ready 门。 |
| `RedisPublisherHandle::metrics` <!-- source-fn: metrics@1178 --> | 1178 | &self → metrics | 返回共享计数快照，不触发 Redis 或任务等待。 |
| `RedisPublisherHandle::next_revision` <!-- source-fn: next_revision@1182 --> | 1182 | &self → u64 | fetch_add 后饱和加一，与 worker 共用序号，通常确保通知/重扫版本可比较。 |
| `RedisPublisherHandle::enqueue` <!-- source-fn: enqueue@1188 --> | 1188 | intent → enqueue result | 增收到计数；try_send 成功返回 Enqueued，满计数后合并 overflow，关闭计数并返回 Closed，不 await Redis。 |
| `RedisPublisherHandle::store_overflow` <!-- source-fn: store_overflow@1205 --> | 1205 | intent → enqueue result | 资产 try_lock 合并，poison 恢复；锁竞争则设置 force_full_resync 并计数。健康用 lock_recover 合并；FullResync 只返回已安排，不重复保存内容。 |
| `RedisPublisher::spawn` <!-- source-fn: spawn@1240 --> | 1240 | client、books、config → Result(handle, task) | 使用默认 metrics registry 转交 spawn_with_metrics，配置不合法返回错误。 |
| `RedisPublisher::spawn_with_metrics` <!-- source-fn: spawn_with_metrics@1253 --> | 1253 | client、books、config、metrics → Result(handle, task) | 先校验，再创建普通/退休双通道及共享 overflow、revision、force=true；捕获 evidence failure notify，启动 worker。无可用 Tokio runtime 时 spawn 受运行时约束。 |
| `WorkerState::new` <!-- source-fn: new@1345 --> | 1345 | 无 → Self | 三组件初始化 starting/revision0，启动即需全量和 health；打开两通道，清空重试/退休/归档集合。 |

### worker 状态机与发布

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `PublisherWorker::run` <!-- source-fn: run@1383 --> | 1383 | self → final report | 先领取 epoch，再循环优先处理 overflow/退市与 gate 变化；按全量、增量、到期归档、health 顺序发布。select 同时接收通知/心跳/50ms checkpoint 重试/证据失效/退避；全量稳定完成才计 recovery，关闭通道遇剩余失败则报告 drain 不完整。 |
| `PublisherWorker::report` <!-- source-fn: report@1653 --> | 1653 | state → report | 汇总 pending assets 与 retired intents、归档数及 counters；有重试、重扫、health 义务也将 drain_incomplete 设真，长度转 u64 溢出时饱和。 |
| `PublisherWorker::claim_producer_epoch` <!-- source-fn: claim_producer_epoch@1672 --> | 1672 | mutable state → Option epoch | 给 epoch 领取加超时，等待期间仍收普通/退市意图；0、错误、超时都计失败、invalidate、标不可用并指数退避。双通道关闭返回 None，成功正数才允许资产写。 |
| `PublisherWorker::receive_intent` <!-- source-fn: receive_intent@1756 --> | 1756 | 可选 intent、state → () | None 关闭普通通道；有值先合并、等待 coalesce window，再 try_recv 排干普通队列并处理退休，实现短窗合批。 |
| `PublisherWorker::receive_retirement` <!-- source-fn: receive_retirement@1771 --> | 1771 | 可选退休意图、state → () | None 标退休通道关闭；否则交 lifecycle 合并，不做普通 coalesce sleep。 |
| `PublisherWorker::merge_intent` <!-- source-fn: merge_intent@1779 --> | 1779 | intent、state → () | 资产走生命周期检查；health 按 revision 合并且标 due；FullResync 标全量，不直接 I/O。 |
| `PublisherWorker::drain_overflow` <!-- source-fn: drain_overflow@1792 --> | 1792 | state → () | 锁内 take 两映射、锁外逐项合并；健康项使 health_due=true，避免持 mutex 跨异步 Redis 写。 |
| `PublisherWorker::merge_asset_lifecycle_intent` <!-- source-fn: merge_asset_lifecycle_intent@1809 --> | 1809 | asset intent、state → () | 丢弃 BookSet 已无成员的非退休迟到通知；先保旧根归档再按 revision 推进生命周期，只有最新意图进入 pending，避免 removed 后“假重加”。 |
| `PublisherWorker::drain_ready_intents` <!-- source-fn: drain_ready_intents@1827 --> | 1827 | state → () | 全量结束时排 overflow、退休、普通队列并消费 force 标志；让新请求推动替代 sweep，不让旧唤醒重复制造第三轮。 |
| `PublisherWorker::drain_retirements` <!-- source-fn: drain_retirements@1838 --> | 1838 | state → () | try_recv 至空；Disconnected 标关闭，保证专用无界通道的删除/归档权威被观察。 |
| `PublisherWorker::schedule_evidence_checkpoint_retries` <!-- source-fn: schedule_evidence_checkpoint_retries@1851 --> | 1851 | state → () | take 等待持久化资产集合，过滤不再存在资产，给仍在册者分配新 revision 并合入 pending；定向重试不重复 catalog/全量。 |
| `PublisherWorker::full_resync` <!-- source-fn: full_resync@1874 --> | 1874 | health、心跳标记、退市列表、gate snapshot → Result coverage | 先 Invalid+catalog，再逐资产捕获 book/fenced evidence 并允许 takeover，最后退市删除与 health。记录覆盖 revision/未持久化资产；只有 gate 快照及 force 稳定且 writer 健康才 Ready，写后再核验，变化补 Invalid；任何 I/O/序列化错误提前返回。 |
| `PublisherWorker::reference_evidence_health_snapshot` <!-- source-fn: reference_evidence_health_snapshot@1960 --> | 1960 | books → gate snapshot | 在同一读锁内读取 global invalidation epoch、raw gap epoch、writer health，用于 sweep 稳定性比较。 |
| `PublisherWorker::publish_reference_evidence_health` <!-- source-fn: publish_reference_evidence_health@1969 --> | 1969 | gate state、snapshot → Result () | 构造独立证据 schema、producer/source 与单调时间的 JSON，使用 health TTL；序列化/客户端错误传播，超时转有上下文错误。 |
| `PublisherWorker::publish_catalog` <!-- source-fn: publish_catalog@2004 --> | 2004 | &self → Result () | 读锁内复制 BookSet 有序市场，再以 top TTL 物化目录；限定操作超时，成功计 catalog writes，错误留给上层统一恢复。 |
| `PublisherWorker::publish_pending` <!-- source-fn: publish_pending@2035 --> | 2035 | 合并资产映射 → Result 未持久化资产集 | retired 执行删除；live 从当前 books 抓取状态和 fenced evidence，用 intent revision、禁 takeover 写入。不存在则跳过；任一错误中断，后续由全量恢复而非回放旧 book 副本。 |
| `PublisherWorker::delete_asset` <!-- source-fn: delete_asset@2079 --> | 2079 | intent → Result () | 构造三 live key 与受 epoch/revision 保护的删除，tombstone TTL 取归档 TTL，不允许接管别的 producer；超时/客户端错误上抛。 |
| `PublisherWorker::publish_retired_archive` <!-- source-fn: publish_retired_archive@2106 --> | 2106 | mutable pending archive → Result () | 首次生成 frozen_write；无 authority/不可归档则成功结束。已有 frozen bytes 直接重试不重新取时间/内容，归档写加 timeout，错误时由 run 放回 pending。 |
| `PublisherWorker::materialize_retired_reference_evidence` <!-- source-fn: materialize_retired_reference_evidence@2135 --> | 2135 | intent、冻结退休对象 → Result Option archive | 轮询 fenced proof，缺 root/verified snapshot/Ready evidence 返回 None；持久化待收敛则每10ms等至操作 deadline，超时返回错误。成功用同一 archived_at 嵌套三 JSON，冻结 root locator 与绝对过期时刻。 |
| `PublisherWorker::write_asset` <!-- source-fn: write_asset@2203 --> | 2203 | materialized write → Result () | 客户端调用加 operation timeout；成功累计资产与可选 snapshot 数（包含被栅栏 no-op 的成功），失败交上层处理。 |
| `PublisherWorker::publish_health` <!-- source-fn: publish_health@2230 --> | 2230 | health map → Result () | 生成三个 hash 请求并 timeout 调用客户端；成功增加 batch 计数，错误/超时返回。 |
| `PublisherWorker::health_writes` <!-- source-fn: health_writes@2255 --> | 2255 | component 缓存 → Vec health writes | 统计 BookSet 四种状态，复制自定义字段后覆盖标准 source/state/time/publisher counters；validation 组件附资产分项数，统一 health TTL。三组件缺项触发 expect，依赖 WorkerState 初始化不变式。 |
| `PublisherWorker::record_failure` <!-- source-fn: record_failure@2317 --> | 2317 | mutable state、error → () | invalidate、增加失败、标不可用/全量、清普通 pending，保退休及归档义务；按连续失败设重试 deadline 并记录警告，数据面继续工作。 |
| `PublisherWorker::next_revision` <!-- source-fn: next_revision@2343 --> | 2343 | &self → u64 | 与 handle 共用原子序号，为全量/证据重试分配可比较版本，最后一步饱和加一。 |
| `PublisherWorker::next_published_at_ms` <!-- source-fn: next_published_at_ms@2349 --> | 2349 | wall clock、上次值 → u64 | CAS 选择 max(当前墙钟, 上次+1)，避免心跳与增量 publication 时间回退；不修改交易所 timestamp 或 lineage 有效期。 |

### 生命周期、物化与通用 helper

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `advance_asset_lifecycle_state` <!-- source-fn: advance_asset_lifecycle_state@2373 --> | 2373 | state、intent、producer、settle、观察时刻 → bool | retired 若有 root，先按 asset/producer/root 插入延迟归档，再推进 live lifecycle；即使 tombstone 已旧，旧 root 的不可变审计义务仍保留，重复不重置 settle。 |
| `track_asset_lifecycle` <!-- source-fn: track_asset_lifecycle@2403 --> | 2403 | state、intent → bool | 只有严格更新 revision 被接受；退市撤 checkpoint 重试并保存删除意图，live 则清 stale retired intent。旧/相等版本返回 false，不退回生命周期。 |
| `merge_asset_intent` <!-- source-fn: merge_asset_intent@2427 --> | 2427 | pending、intent、counters → () | 按 asset 插入；已有项时计 coalesced，只有 incoming revision 不低才替换，不按到达顺序盲覆盖。 |
| `merge_health_intent` <!-- source-fn: merge_health_intent@2445 --> | 2445 | component map、intent、counters → () | 同组件取不低 revision 者；替换初始化 revision0 不计合并，其余已有状态计 coalesced。 |
| `discard_covered_asset_intents` <!-- source-fn: discard_covered_asset_intents@2465 --> | 2465 | pending、全量覆盖 revision map → () | prune 已被全量相同/更高 revision 覆盖的通知；未覆盖资产及更晚通知保留，避免丢失 sweep 期间更新。 |
| `republish_interval` <!-- source-fn: republish_interval@2476 --> | 2476 | Duration → Option Interval | 非零创建 Skip missed ticks 的 Tokio interval；零返回 None，避免零周期自旋。 |
| `republish_tick` <!-- source-fn: republish_tick@2484 --> | 2484 | mutable optional interval → future () | 有 timer 等待 tick，无则永远 pending，使 select 安全禁用全资产心跳分支。 |
| `reference_evidence_failure_tick` <!-- source-fn: reference_evidence_failure_tick@2493 --> | 2493 | optional Notify → future () | 有通知源就等 evidence writer failure，无源永久 pending；仅提供唤醒，不自行修改状态。 |
| `materialize_asset` <!-- source-fn: materialize_asset@2523 --> | 2523 | book、可选 evidence、options → Result materialized asset | 生成 top 及仅 Synced 的完整 snapshot，复制现有 verified hash chain；Ready proof 才 SET 独立证据，否则强制 DEL，并把 AwaitingPersistence 标记交 worker 重试。序列化错误统一返回；evidence 的 fence expect 依赖 readiness 已验证。 |
| `reference_evidence_readiness` <!-- source-fn: reference_evidence_readiness@2634 --> | 2634 | book、producer、evidence → readiness | 缺 tail/raw id、lineage 不完整、run 不匹配、writer 不活、gap/tail state 不符或 book 不 verified 都 Unavailable。authority 当前但 fence 未完成、accepted≠persisted 或落盘未覆盖 tail/max raw 则 AwaitingPersistence；全部满足才 Ready。 |
| `materialize_catalog` <!-- source-fn: materialize_catalog@2673 --> | 2673 | source、markets slice、time、ttl → Result catalog write | 保留传入市场顺序，映射二元 yes/no outcomes、tick_size 原字符串与 neg_risk 等，序列化 v2；非零 ttl 转整秒，零持久。目录排序依赖调用者 BookSet 有序 values，不在本 helper 内排序。 |
| `materialized_sync_state` <!-- source-fn: materialized_sync_state@2715 --> | 2715 | book → 状态/原因/dirty时长/可选hash | Synced 才返回授权 hash；Pending 输出 batch timestamp/hash 原因但不授权；Dirty 计算 elapsed，Resyncing 输出 epoch，确保非 Synced fail closed。 |
| `materialized_dirty_reason` <!-- source-fn: materialized_dirty_reason@2760 --> | 2760 | DirtyReason → RedisSyncReason | 复制 hash mismatch、stale、disconnect、rollback、REST mismatch 等细节；恢复 buffer overflow、歧义 cutoff、未覆盖 tick-size 映为 ExternalMark，详细原因仍留内存/日志。 |
| `retry_delay` <!-- source-fn: retry_delay@2810 --> | 2810 | initial、cap、失败次数 → Duration | 指数乘数为 2^(failures−1)，shift 限31，乘法溢出回 cap 并最终取 min cap，避免无限增大/溢出 panic。 |
| `unix_timestamp_ms` <!-- source-fn: unix_timestamp_ms@2819 --> | 2819 | 系统时间 → u64 | 返回 Unix 毫秒，经 duration_ms 饱和；墙钟早于 epoch 返回0，不 panic。 |
| `duration_ms` <!-- source-fn: duration_ms@2826 --> | 2826 | Duration → u64 | 毫秒 u128 转 u64，溢出饱和 MAX，用于时间字段与期限。 |
| `lock_recover` <!-- source-fn: lock_recover@2830 --> | 2830 | Mutex → guard | 正常加锁；poison 时取内部 guard 而非 panic，调用者负责被保护状态仍可用。 |

### 内嵌测试及测试 helper

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `tests::RetryRedisClient::snapshot` <!-- source-fn: snapshot@2869 --> | 2869 | &self → (catalog数, writes副本) | recover mutex 后复制观测状态，供重试测试比较是否误触全量目录写。 |
| `tests::RetryRedisClient as RedisViewClient::claim_producer_epoch` <!-- source-fn: claim_producer_epoch@2876 --> | 2876 | 忽略 source/producer → epoch future | 固定成功返回1，隔离真实网络与 epoch 领取波动。 |
| `tests::RetryRedisClient as RedisViewClient::write_asset` <!-- source-fn: write_asset@2884 --> | 2884 | write → Ok future | 记录请求副本后成功，不模拟 TTL/Lua；测试通过记录检查 evidence SET/DEL。 |
| `tests::RetryRedisClient as RedisViewClient::write_health` <!-- source-fn: write_health@2891 --> | 2891 | 忽略 slice → Ok future | 健康写成功 no-op，避免干扰目标资产重试场景。 |
| `tests::RetryRedisClient as RedisViewClient::write_catalog` <!-- source-fn: write_catalog@2895 --> | 2895 | 忽略 write → Ok future | 饱和增加目录次数，用来断言 checkpoint 重试不引发 catalog 全量重发。 |
| `tests::RetryRedisClient as RedisViewClient::write_reference_evidence_health` <!-- source-fn: write_reference_evidence_health@2903 --> | 2903 | 忽略 write → Ok future | gate 写成功 no-op，让内部测试聚焦 worker 调度而非门控 payload。 |
| `tests::retry_market` <!-- source-fn: retry_market@2911 --> | 2911 | 无 → market | 构造固定条件和 A/B 两资产市场，带可哈希 metadata，供独立复现生命周期/重试。 |
| `tests::signed_snapshot` <!-- source-fn: signed_snapshot@2930 --> | 2930 | 无 → OrderBookResponse | 构造 A 资产 timestamp100 的深度与元数据，计算真实 summary hash；数字/哈希无效会 expect panic。 |
| `tests::test_config` <!-- source-fn: test_config@2955 --> | 2955 | 无 → config | 零 coalesce/settle、关闭全资产重发布、短退避与长 health 周期，隔离50ms证据定向重试；不是生产默认值。 |
| `tests::yield_until` <!-- source-fn: yield_until@2974 --> | 2974 | predicate → async () | yield_now 让后台 I/O/worker 运行，按真实时间两秒截止；条件未满足断言失败，兼容测试暂停 Tokio 时间。 |
| `tests::unique_test_paths` <!-- source-fn: unique_test_paths@2985 --> | 2985 | 无 → raw/index/journal paths | 临时目录下以 pid、纳秒和原子序号避免并行冲突；只生成路径，系统时间早于 epoch 会 expect panic。 |
| `tests::older_retirement_keeps_archive_after_newer_live_revision_is_tracked` <!-- source-fn: older_retirement_keeps_archive_after_newer_live_revision_is_tracked@3004 --> | 3004 | 无 → async test () | 建立真实 journal 和 verified root，先记录 live revision20，再处理 retired revision10。断言旧 tombstone 被拒、live 状态不变且 retired map 空，但旧 root archive 仍存在并保留 revision10/30s settle；随后 drain writer、删除临时 journal。 |
| `tests::targeted_checkpoint_retry_is_not_starved_by_unrelated_asset_intents` <!-- source-fn: targeted_checkpoint_retry_is_not_starved_by_unrelated_asset_intents@3105 --> | 3105 | 无 → async test () | A 的 causal journal 已落盘而 raw 未落盘，B 每5ms持续通知；暂停/推进时间后断言 A 仍重试且全量数和 catalog 数不变，期间只 DEL evidence。raw 标持久后应自动出现 SET，证明50ms定向重试不被其它资产流量饿死；终止噪声、关闭 publisher/journal 并清理文件。 |

## 阅读与验证提示

建议先读句柄 enqueue/overflow，再读 `run → full_resync/publish_pending → materialize_asset → RedisViewClient`；证据失败时结合 `SharedBookSet::fenced_reference_evidence` 与 journal/raw 的真实落盘语义阅读。source gate Ready 只说明 sweep 的全局门稳定，不保证每个资产都存在可接受证明；消费者仍须核验 per-asset evidence。

可本地执行（本次文档任务不运行）：

```sh
cargo test -p pm-marketdata --lib redis::tests
cargo test -p pm-marketdata --test redis_materialized_view
```

真实 Redis smoke test 需 feature `redis-integration`、显式 `--ignored` 与专门可丢弃 Redis；会写 key/创建并删除 ACL 用户，不能对线上服务随意运行。当前实现 Redis 脚本使用 Lua 数字比较 epoch/revision，文档仅描述现有机制，不额外承诺任意 u64 在 Lua double 中精确比较；源码没有单独 RESP parser 或全局原子 sweep。源码 reason 映射附近注释仍写 schema v1，但当前 top 常量明确是 v2，应以实际序列化字段为准。
