# `crates/pm-marketdata/tests/redis_materialized_view.rs`

源码：[redis_materialized_view.rs](../../../../../crates/pm-marketdata/tests/redis_materialized_view.rs) · 基线 `c676e9e`。

## 职责与关联

本文件是 Redis 物化视图的集成回归，不是 daemon 入口。通过 `SharedBookSet`、`MarketWsProtocol` 和 `RedisPublisher` 实际组合，检查生产 [redis.rs](../src/redis.rs.md) 的队列合并、TTL、全量恢复、fail-closed top、证据门控、退休 tombstone 与不可变归档。多数测试把 Redis 替换为内存 fake，但若涉及证据则使用真实临时 raw/index/journal 文件和后台 writer；部分断言还调用 `pm-validator` 分类器/文件证明器。

唯一真实 Redis 测试同时受 `redis-integration` feature 和 `#[ignore]` 限制，必须显式提供测试服务；它会创建 key 与 ACL 用户，不属于普通离线测试。没有手写 RESP 编解码测试：真实测试通过 redis-rs 命令与生产 Lua 覆盖服务端行为，fake 则只能检查请求和模拟的生命周期语义。

## 主要类型与约束

- 固定 CONDITION/YES_ASSET/NO_ASSET 构成二元市场。`signed_snapshot` 根据深度和 metadata 计算真实 summary hash，不能用随意字符串冒充已校验订单簿。
- `FakeRedisClient` 共享 `Mutex<FakeRedisState>` 和 `Notify`，保存尝试次数、成功请求、snapshot、producer counter、lifecycle token 与 retired archive/expiry。不可用时返回 `RedisViewError`；可单独注入 archive 写失败。fake **不是完整 Redis**：不实际保存 top/evidence key、不模拟普通 top/snapshot TTL 自动到期、不模拟完整 ACL/RESP；这些由请求断言与真实 smoke 补充。
- fake 生命周期按 epoch/revision/producer/takeover 检查；晚到的旧写/旧删返回成功但不修改。archive 写按墙钟清理已过期归档，保留首次 bytes 与绝对期限，碰撞返回错。
- `BlockingRedisClient` 在 fake 外增加“一次写前暂停”“一次删前暂停”“归档已提交但不返回”故障点，分别复现 sweep 交错、Ready 前删除排序与超时后精确重试。阻塞通知带2秒断言边界，归档提交后则故意永久 pending，交给生产 operation timeout 取消。
- `StaticValidatorRedis/Rest` 返回冻结 payload，隔离 validator 的网络；`continuous_ws_book_proof` 内局部 `FrozenReader` 固定 Primary/gate/retired proof，仍让证明器扫描真实证据文件。
- 默认测试 config：容量4、coalesce30ms、top3s、snapshot1h、archive24h/settle0、health3s/心跳10s、republish0、timeout250ms、退避20–80ms。各测试覆盖必要字段，不代表生产配置。
- 全量顺序为 Invalid gate → catalog/资产写/退休删除/health → 稳定才 Ready。Ready 不是“所有资产 proof 存在”；gap 后可以 Ready 但每资产 evidence 必须 DEL。证据 raw/journal 已接受与已持久化、高水位/ingress fence、writer 存活必须同时满足。
- snapshot 在 Pending/Dirty 时不覆盖，也不立即删除；top 状态与 hash 必须 fail closed。退休才明确删除 top/snapshot/evidence，并保留 expiring lifecycle tombstone；旧根归档不随 live re-add 被剪掉。心跳刷新 publication/TTL，不能延长 derived prefix proof 的有效期。

## 函数逐项说明

### fixture 与 fake helper

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `price` <!-- source-fn: price@38 --> | 38 | 十进制 str → Price | 解析测试价格，非法文本 expect panic，避免 fixture 静默失真。 |
| `size` <!-- source-fn: size@42 --> | 42 | 十进制 str → Size | 解析数量，非法输入直接使测试失败，不访问外部服务。 |
| `level` <!-- source-fn: level@46 --> | 46 | price/size str → BookLevel | 组合两个解析 helper 构造档位；解析失败沿用 helper panic。 |
| `market` <!-- source-fn: market@53 --> | 53 | 无 → DiscoveredMarket | 固定 condition、yes/no token、labels 和可哈希 metadata，供所有共享簿 fixture 一致引用。 |
| `shared_books` <!-- source-fn: shared_books@72 --> | 72 | 无 → SharedBookSet | 从单个二元市场构建 BookSet 并包装共享锁；市场非法会 expect，初始簿未完成校验。 |
| `signed_snapshot` <!-- source-fn: signed_snapshot@76 --> | 76 | asset、timestamp、best bid → OrderBookResponse | 生成两档 bids/asks 与 min size/tick/neg-risk/last-trade metadata，计算真正 summary hash；哈希失败 expect，输出用于受控 Synced 转移。 |
| `install_verified_snapshot` <!-- source-fn: install_verified_snapshot@93 --> | 93 | books、asset、timestamp、bid → ApplyOutcome | 写锁下按当前 Synced/Pending/Dirty/Resyncing 选择 checked snapshot 或受控 resync；Pending 先 finalize，失败再恢复。不存在资产/非法转移 expect，返回实际应用结果供调用者断言。 |
| `install_both_books` <!-- source-fn: install_both_books@131 --> | 131 | SharedBookSet → () | 为 yes/no 各装 timestamp100 校验快照，断言两者都 Applied verified=true；用作双资产恢复/心跳基线。 |
| `test_config` <!-- source-fn: test_config@142 --> | 142 | 无 → RedisPublisherConfig | 返回短 coalesce/timeout/backoff、关闭周期资产重发布的固定配置，使测试只观察显式事件；特殊测试再覆盖相关时长。 |
| `fake_lifecycle_allows` <!-- source-fn: fake_lifecycle_allows@190 --> | 190 | state、key、epoch/revision/producer、takeover → Result bool | 无 token 放行；旧 epoch 拒绝，同 epoch 异 producer 报 collision、较旧 revision 拒绝，更高 epoch 只有 takeover 才放行。模拟生产 Lua fence，但不走 Lua 数字/RESP 路径。 |
| `FakeRedisClient::new` <!-- source-fn: new@214 --> | 214 | available → Self | 初始化计数/映射为空、epoch0、归档失败关闭，并创建共享 Notify；参数控制初始 Redis outage。 |
| `FakeRedisClient::set_available` <!-- source-fn: set_available@241 --> | 241 | bool → () | 修改共享可用性并唤醒等待者，用于验证故障与恢复；不自动触发 publisher 的立即重连，仍依赖重试调度。 |
| `FakeRedisClient::fail_retired_reference_evidence` <!-- source-fn: fail_retired_reference_evidence@246 --> | 246 | &self → () | 永久打开该 fake 的归档失败开关并通知，模拟 live Redis 正常而退休审计写失败。 |
| `FakeRedisClient::asset_writes_for` <!-- source-fn: asset_writes_for@251 --> | 251 | top key → Vec writes | 筛选成功记录且 key 匹配的请求副本，保留时间顺序，供比较次数、latest top 与 snapshot。 |
| `FakeRedisClient::health_batches` <!-- source-fn: health_batches@260 --> | 260 | &self → Vec batches | 克隆所有成功健康批次，供 legacy key/字段/TTL 断言，不返回内部可变引用。 |
| `FakeRedisClient::stored_snapshot` <!-- source-fn: stored_snapshot@264 --> | 264 | snapshot key → Option String | 查询 fake 当前保存的历史 verified snapshot；用于证明 Dirty/Pending 不覆盖旧 snapshot。 |
| `FakeRedisClient::successful_asset_keys` <!-- source-fn: successful_asset_keys@268 --> | 268 | &self → BTreeSet String | 从成功资产请求提取去重 top key，验证恢复覆盖完整资产集。 |
| `FakeRedisClient::catalog_writes` <!-- source-fn: catalog_writes@276 --> | 276 | &self → Vec catalog writes | 克隆目录历史，供启动/显式重扫与 TTL/schema 的逐字段检查。 |
| `FakeRedisClient::lock` <!-- source-fn: lock@280 --> | 280 | &self → MutexGuard | 获取状态锁，poison 时恢复内部 guard，避免一个断言污染导致后续仅得到锁毒化错误。 |
| `FakeRedisClient::wait_until` <!-- source-fn: wait_until@286 --> | 286 | mutable predicate(state) → async () | 先注册 notified 再检查条件，避免检查/等待间丢唤醒；两秒未满足 expect panic。谓词在锁内运行，不应再递归获取同一锁。 |

### fake 的 RedisViewClient 实现

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `FakeRedisClient as RedisViewClient::claim_producer_epoch` <!-- source-fn: claim_producer_epoch@302 --> | 302 | 忽略 source/producer → epoch future | 增尝试数；不可用返回错误，可用则饱和递增 fake 全局 counter。解锁后 Notify，供等待启动故障/成功。 |
| `FakeRedisClient as RedisViewClient::write_asset` <!-- source-fn: write_asset@323 --> | 323 | asset write → Result future | 增尝试数、检查 availability 和 lifecycle；拒绝旧写为 Ok no-op，放行则保存 token/请求与可选 snapshot。无 snapshot 保留旧值；不会实际执行 evidence SET/DEL，只记录请求。 |
| `FakeRedisClient as RedisViewClient::delete_asset` <!-- source-fn: delete_asset@362 --> | 362 | delete → Result future | 可用且 fence 放行时保存新 token/删除请求并移除 snapshot；旧删成功忽略。fake 不维护 top/evidence 键值或 lifecycle TTL，相关断言检查 request 字段。 |
| `FakeRedisClient as RedisViewClient::write_retired_reference_evidence` <!-- source-fn: write_retired_reference_evidence@396 --> | 396 | frozen write → Result future | 增尝试、按墙钟 prune 过期 archive；outage/注入失败返回错，过期请求成功忽略，同 locator 异 bytes 报错。首次 bytes/expiry 用 entry 保留，精确重试不续期，完成后 Notify。 |
| `FakeRedisClient as RedisViewClient::write_health` <!-- source-fn: write_health@449 --> | 449 | slice → Result future | 增 health 尝试，可用则追加整个 batch 副本，否则返回 outage；只观察字段和 TTL，不模拟 hash 过期。 |
| `FakeRedisClient as RedisViewClient::write_catalog` <!-- source-fn: write_catalog@466 --> | 466 | catalog → Result future | 增尝试并在可用时追加请求，不可用返回错；Notify 推进启动/全量等待条件。 |
| `FakeRedisClient as RedisViewClient::write_reference_evidence_health` <!-- source-fn: write_reference_evidence_health@483 --> | 483 | gate write → Result future | 记录 gate 尝试及成功写序列，保留 Invalid/Ready 的可观察顺序；不可用则不追加并返回错误。 |
| `FakeRedisClient as RedisViewClient::invalidate` <!-- source-fn: invalidate@504 --> | 504 | &self → () | 只增加 invalidations，不建立/关闭真实网络连接，供故障路径观察。 |
| `StaticValidatorRedis as RedisViewReader::read_view` <!-- source-fn: read_view@514 --> | 514 | 忽略 asset → Result payload future | 返回构造时冻结的 RedisViewPayload 副本，用于 validator 与物化 JSON 的端到端语义对接。 |
| `StaticValidatorRest as RestBookReader::get_book` <!-- source-fn: get_book@524 --> | 524 | 忽略 asset → Result REST book future | 返回固定 OrderBookResponse，刻意模拟落后 REST prefix 或 drift，无网络 I/O。 |

### 可控阻塞客户端与等待 helper

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `BlockingRedisClient::new` <!-- source-fn: new@544 --> | 544 | 无 → Self | 包装可用 fake，初始化三类一次性阻塞标志和通知器，默认全部不阻塞。 |
| `BlockingRedisClient::block_next_asset_write` <!-- source-fn: block_next_asset_write@558 --> | 558 | &self → () | Release 设置下次资产写的暂停点；只拦一次，便于在全量 sweep 内注入并发变更。 |
| `BlockingRedisClient::wait_until_asset_write_is_blocked` <!-- source-fn: wait_until_asset_write_is_blocked@562 --> | 562 | &self → async () | 等写入进入阻塞点通知，最多两秒；未进入就 expect 失败，避免测试无期限悬挂。 |
| `BlockingRedisClient::release_asset_write` <!-- source-fn: release_asset_write@568 --> | 568 | &self → () | notify_one 放行一次写前暂停，让 fake 真正记录写入。 |
| `BlockingRedisClient::block_next_asset_delete` <!-- source-fn: block_next_asset_delete@572 --> | 572 | &self → () | 标记下一删除写前暂停，以观察 tombstone 完成前 gate 不能 Ready。 |
| `BlockingRedisClient::wait_until_asset_delete_is_blocked` <!-- source-fn: wait_until_asset_delete_is_blocked@576 --> | 576 | &self → async () | 两秒内等待删除进入阻塞点，否则 expect panic。 |
| `BlockingRedisClient::release_asset_delete` <!-- source-fn: release_asset_delete@582 --> | 582 | &self → () | 放行删除，使 live keys 清理与后续 gate 开启可继续。 |
| `BlockingRedisClient::block_next_retired_archive_after_commit` <!-- source-fn: block_next_retired_archive_after_commit@586 --> | 586 | &self → () | 标记下次 archive **成功提交后**挂起，模拟 Redis 已写但客户端没收到确认的超时。 |
| `BlockingRedisClient::wait_until_retired_archive_is_blocked` <!-- source-fn: wait_until_retired_archive_is_blocked@591 --> | 591 | &self → async () | 等待提交后阻塞通知，超两秒失败，保证后续超时/精确重试断言有确定故障点。 |
| `BlockingRedisClient as RedisViewClient::claim_producer_epoch` <!-- source-fn: claim_producer_epoch@602 --> | 602 | source/producer → epoch future | 原样委托 inner fake，阻塞层不改变 epoch fence。 |
| `BlockingRedisClient as RedisViewClient::write_asset` <!-- source-fn: write_asset@611 --> | 611 | asset write → Result future | swap 消费一次性标志，通知已暂停并等 release，随后调用 inner；生产 timeout 若先触发可取消这个 future。 |
| `BlockingRedisClient as RedisViewClient::write_health` <!-- source-fn: write_health@621 --> | 621 | health slice → Result future | 直接委托，不阻塞 health，保留 fake 的尝试/记录语义。 |
| `BlockingRedisClient as RedisViewClient::write_retired_reference_evidence` <!-- source-fn: write_retired_reference_evidence@625 --> | 625 | archive → Result future | 先 inner 提交且传播错误，再按一次性标志通知并永久 pending。让下一轮重试必须使用已冻结相同 bytes/expiry，而非重新生成撞库。 |
| `BlockingRedisClient as RedisViewClient::delete_asset` <!-- source-fn: delete_asset@642 --> | 642 | delete → Result future | 消费删前阻塞标志、通知并等 release，再委托 fake 删除，暴露 Ready 与 retirement 的排序窗口。 |
| `BlockingRedisClient as RedisViewClient::write_catalog` <!-- source-fn: write_catalog@652 --> | 652 | catalog → Result future | 无改写委托 inner，目录成功/失败仍可观测。 |
| `BlockingRedisClient as RedisViewClient::write_reference_evidence_health` <!-- source-fn: write_reference_evidence_health@656 --> | 656 | gate → Result future | 不阻塞 gate，委托 inner 保存完整门状态序列，供 sweep 时序断言。 |
| `BlockingRedisClient as RedisViewClient::invalidate` <!-- source-fn: invalidate@663 --> | 663 | &self → () | 转发 inner 计数，不解除阻塞；让生产超时恢复路径决定重试。 |
| `wait_for_metric` <!-- source-fn: wait_for_metric@668 --> | 668 | handle、predicate(metrics) → async () | 每5ms读无锁 counters，满足即返回；两秒未达断言失败，避免把请求到达误当全量已完成。 |
| `shutdown` <!-- source-fn: shutdown@684 --> | 684 | handle、JoinHandle → report | drop 最后持有的传入 handle 后最多两秒等任务；超时/任务 panic 分别 expect 失败，返回实际 drain report。调用者必须先释放 protocol 等其它 handle 克隆。 |
| `parse_top` <!-- source-fn: parse_top@695 --> | 695 | asset write → serde_json::Value | 解析请求的 top_json；非法 JSON 使测试失败，便于逐字段检查 schema/状态/时间。 |

### 配置、目录、生命周期与退休证明回归

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `publisher_rejects_top_ttl_not_above_republish_interval` <!-- source-fn: publisher_rejects_top_ttl_not_above_republish_interval@700 --> | 700 | 无 → test () | republish60s 下分别设置 top59s/60s，断言 spawn 都返回 TopTtlNotAboveRepublishInterval，防止相等或更短 TTL 在下一心跳前失效。 |
| `source_catalog_is_published_on_startup_and_full_resync` <!-- source-fn: source_catalog_is_published_on_startup_and_full_resync@714 --> | 714 | 无 → async test () | top TTL7s 下校验启动 catalog key、TTL、v2 schema、source、单市场及 yes/no 顺序；请求 full resync 后目录次数/成功计数增加。关闭 report 必须无 pending/无不完整 drain。 |
| `retired_asset_immediately_deletes_top_snapshot_and_reference_evidence` <!-- source-fn: retired_asset_immediately_deletes_top_snapshot_and_reference_evidence@751 --> | 751 | 无 → async test () | 启动后发送 retire，等 fake 记录 delete；断言请求同时携带该资产 snapshot 和 evidence key，验证退市不是仅删除 top。 |
| `retired_archive_create_exact_retry_collision_and_ttl_are_fail_closed` <!-- source-fn: retired_archive_create_exact_retry_collision_and_ttl_are_fail_closed@782 --> | 782 | 无 → async test () | 直接向 fake 同一归档写两次，断言仅一份 bytes、固定 expiry、尝试数2；异 bytes 第三次必须 collision 且原值/期限不变。已过期新 locator 成功 no-op，不建立 key。 |
| `producer_epoch_and_revision_fence_reject_old_late_write_and_delete` <!-- source-fn: producer_epoch_and_revision_fence_reject_old_late_write_and_delete@841 --> | 841 | 无 → async test () | producer-a epoch1/rev10 后由 b epoch2/rev1 takeover；a 即使 u64::MAX revision 的晚写/晚删也不得覆盖。断言 snapshot-b、epoch2/b token 保留、仅两次有效写且无删除，强调 epoch 优先于 revision。 |
| `continuous_ws_book_keeps_durable_locator_until_retirement_and_full_proof` <!-- source-fn: continuous_ws_book_keeps_durable_locator_until_retirement_and_full_proof@902 --> | 902 | 无 → async test () | 调用 shared proof(false)，覆盖连续 WS root→change→完整 book 收敛时，原始 durable locator 不被替换，退休仍能完成真实文件证明。 |
| `verified_pending_successor_keeps_original_root_and_full_manifest3_proof` <!-- source-fn: verified_pending_successor_keeps_original_root_and_full_manifest3_proof@907 --> | 907 | 无 → async test () | 调用 shared proof(true)，额外插入未校验 Pending 后继；最终 root 必须仍是最初 root，退休文件证明输出 manifest schema3，防止 pending 链恢复误重置权威。 |
| `continuous_ws_book_proof` <!-- source-fn: continuous_ws_book_proof@911 --> | 911 | pending_successor bool → async assertion helper () | 建真实 rotating raw/index/journal、protocol/publisher，发送 root/change/缺 metadata 的收敛 book（孤立该 book 无法 verified）；可选先发两次错误 final-hash Pending。每步等 Ready asset evidence，检查最终 lineage root 等于首次 root；移除市场后取冻结 archive，调用 prove_reference_fork 扫真实文件并断言 Reconciled、tail convergence seq、manifest3、live delete 存在，最后按顺序 drain writer/清临时目录。 |
| `continuous_ws_book_proof::FrozenReader as ReferenceEvidenceRedisReader::read_role` <!-- source-fn: read_role@923 --> | 923 | &self → role future | 固定返回 Primary，使 proof 消费者不因 replica 角色而拒绝；只在本 helper 内可见。 |
| `continuous_ws_book_proof::FrozenReader as ReferenceEvidenceRedisReader::read_reference_gate` <!-- source-fn: read_reference_gate@926 --> | 926 | 忽略 source → optional gate future | 克隆从真实 publisher 写序列取出的 gate，作为证明前后稳定 gate 读取结果，无 Redis 网络。 |
| `continuous_ws_book_proof::FrozenReader as ReferenceEvidenceRedisReader::read_retired_reference_asset` <!-- source-fn: read_retired_reference_asset@932 --> | 932 | 忽略定位参数 → retired asset future | 返回已解析的冻结 top/snapshot/evidence 与 archive identity（含 SHA256），使真实文件证明器验证归档 payload 而非向 Redis 查询。 |
| `retirement_archive_waits_for_settle_and_raw_drain_then_retries_exact_frozen_bytes` <!-- source-fn: retirement_archive_waits_for_settle_and_raw_drain_then_retries_exact_frozen_bytes@1215 --> | 1215 | 无 → async test () | settle80ms、timeout60ms，并持 raw ingress guard；live delete 后100ms仍不得 archive。释放 ingress 后故意提交归档但不返回，等待失败和第二次尝试；断言唯一归档、root locator、24h绝对期限、outer/evidence 同时刻、accepted=persisted 且 ingress 完成；真实 journal 的 retirement barrier 必须晚于冻结 checkpoint，证明未把撤权后的边界当权威。 |
| `publisher_shutdown_drains_nonzero_settle_archive_while_evidence_writers_are_alive` <!-- source-fn: publisher_shutdown_drains_nonzero_settle_archive_while_evidence_writers_are_alive@1400 --> | 1400 | 无 → async test () | settle120ms 时退市后立即 drop protocol/关闭 publisher，起初 archive 为空；shutdown 必须等归档完成并报 pending0/drain完整。断言 raw/journal writer 在 drain 期间仍活着，嵌入证据 writer_alive 都 true，随后才关闭文件 writer。 |
| `failed_retirement_archive_makes_bounded_shutdown_drain_fail_closed` <!-- source-fn: failed_retirement_archive_makes_bounded_shutdown_drain_fail_closed@1521 --> | 1521 | 无 → async test () | 建真实 root 后退市，live delete 完成时注入 archive 永久失败并关闭句柄。断言 shutdown 能有界结束但 drain_incomplete=true、pending archive1、失败计数非零，且未伪造成功归档；再关闭/清理证据文件。 |

### TTL、校验状态与参考前缀回归

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `configured_top_ttl_is_written_on_startup_and_incremental_publish` <!-- source-fn: configured_top_ttl_is_written_on_startup_and_incremental_publish@1625 --> | 1625 | 无 → async test () | config top7s，分别取启动写和装入 verified snapshot 后的增量写，断言两条请求 top_ttl_seconds=Some(7)，防止增量路径遗漏 TTL。 |
| `zero_top_ttl_preserves_persistent_top_writes` <!-- source-fn: zero_top_ttl_preserves_persistent_top_writes@1673 --> | 1673 | 无 → async test () | top=0 下经历启动与事件发布；断言所有 top 请求 ttl=None，catalog 同样无 TTL，确保0不是 Redis EX0 错误或立即过期。 |
| `equal_cutoff_lineage_materializes_and_validates_reference_stale` <!-- source-fn: equal_cutoff_lineage_materializes_and_validates_reference_stale@1713 --> | 1713 | 无 → async test () | resync 缓冲同 timestamp 两次变更，以第一前缀 REST 快照完成 cutoff 后本簿达到最终状态；物化 snapshot 必须含两条同时间已校验 hash。validator 用第一前缀作 REST，断言 ReferenceStale/ReferenceStale 比较及 prior_verified_ws_state reason，而非误判漂移，并验证解码后的链顺序。 |
| `derived_prefix_deadline_survives_heartbeat_and_gates_validator_classification` <!-- source-fn: derived_prefix_deadline_survives_heartbeat_and_gates_validator_classification@1847 --> | 1847 | 无 → async test () | 三次同批变更只有 final hash，finalize 后产生有 valid_until_ms 的 derived prefix。100ms心跳重发后断言该 prefix 整对象不变；validator 在 deadline−1 得 ReferenceStale，在 deadline 本身得 Drift/Mismatch，证明心跳不续签参考证据。 |
| `coalesces_same_asset_and_publishes_latest_book_state` <!-- source-fn: coalesces_same_asset_and_publishes_latest_book_state@2033 --> | 2033 | 无 → async test () | 容量1，先更新200再300并重复通知；等待短窗合并后断言只多一次写、最新 timestamp300/Synced、channel_full≥1/coalesced≥3，全量启动计数存在，防止发布旧通知携带的旧书状态。 |
| `verified_snapshot_is_written_only_while_book_is_synced` <!-- source-fn: verified_snapshot_is_written_only_while_book_is_synced@2089 --> | 2089 | 无 → async test () | 初始未同步写无 snapshot；装 verified 后出现 snapshot，再 ExternalMark Dirty 发状态通知，断言本次无 snapshot、fake 历史 snapshot 字节原封保留，避免不安全状态覆盖已校验快照。 |
| `tick_size_recovery_fence_publishes_fail_closed_top_without_snapshot` <!-- source-fn: tick_size_recovery_fence_publishes_fail_closed_top_without_snapshot@2169 --> | 2169 | 无 → async test () | 恢复中收到 tick-size 变化但 REST metadata 旧，断言本簿停 timestamp100/UncoveredResyncTickSize；Redis top 必须 Dirty/external_mark/hash null，无新 snapshot且历史保持。随后正确 tick/hash 恢复至150，断言 Synced/hash一致并重新写 snapshot。 |
| `pending_batch_publishes_fail_closed_top_without_snapshot` <!-- source-fn: pending_batch_publishes_fail_closed_top_without_snapshot@2281 --> | 2281 | 无 → async test () | 发同 timestamp101 的两次变更但尚未 finalize，即便 levels 已达到 final，book 仍 Pending/verified_view失败；Redis top 必须 Pending、batch_pending reason、hash null、无 snapshot，不能提前宣称验证通过。 |
| `protocol_dirty_transition_updates_top_sync_state_and_reason` <!-- source-fn: protocol_dirty_transition_updates_top_sync_state_and_reason@2374 --> | 2374 | 无 → async test () | 将 protocol 连接 publisher 后调用 on_disconnected；检查新增 top Dirty/disconnected、hash null且无 snapshot，验证协议层失效通知能穿过异步物化路径。 |

### 故障恢复、心跳与全局门回归

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `redis_outage_does_not_block_or_change_book_application` <!-- source-fn: redis_outage_does_not_block_or_change_book_application@2417 --> | 2417 | 无 → async test () | fake 初始不可用、epoch 领取失败时仍装入 verified snapshot并断言本簿 Synced；notify 不得 Closed，发布失败被计数且没有成功资产写。shutdown report 保留失败，证明数据面与 Redis I/O 解耦。 |
| `redis_recovery_republishes_every_asset_before_marking_recovered` <!-- source-fn: redis_recovery_republishes_every_asset_before_marking_recovered@2449 --> | 2449 | 无 → async test () | 双 verified 资产从 outage 恢复，必须先观察全部 top key，再出现 recovery完成计数；断言每条写 top TTL3s、全量完成至少1且 recovery恰1，防止一次连接成功即过早标恢复。 |
| `redis_recovery_does_not_delete_readded_asset_with_stale_retirement_intent` <!-- source-fn: redis_recovery_does_not_delete_readded_asset_with_stale_retirement_intent@2484 --> | 2484 | 无 → async test () | 真实 root100 在 outage 时退市，退避期间同市场重加并写 root200；恢复后断言新 snapshot/evidence存在且没有 stale asset delete。旧 root archive 仍发布，再次退休应得到第二个不同 root locator，各 expiry=archived_at+24h，证明 live pruning 不丢旧审计根。 |
| `quiet_book_heartbeat_advances_published_at_and_renews_top_ttl` <!-- source-fn: quiet_book_heartbeat_advances_published_at_and_renews_top_ttl@2669 --> | 2669 | 无 → async test () | top1s/republish100ms，安静簿无新事件仍应重写；断言 TTL仍1s、交易所 timestamp仍100、published_at递增及 heartbeat资产写数≥2，分清源事件时间和物化新鲜度。 |
| `concurrent_heartbeat_and_incremental_publish_never_regress_published_at` <!-- source-fn: concurrent_heartbeat_and_incremental_publish_never_regress_published_at@2722 --> | 2722 | 无 → async test () | 在心跳一次资产写前暂停，同时将两资产更新至200并通知后释放；断言 yes新增1、no新增2（已覆盖通知应丢弃），两资产各自 publication时间严格递增，最终都200，覆盖 sweep/增量交错不回退。 |
| `disabling_republish_preserves_event_driven_asset_behavior` <!-- source-fn: disabling_republish_preserves_event_driven_asset_behavior@2803 --> | 2803 | 无 → async test () | republish0且health30ms，等至少第二次 health后断言两资产写数不增加，heartbeat republish轮/写数均0；关闭的是资产保鲜，不是健康心跳。 |
| `health_heartbeats_use_legacy_source_scoped_keys_and_refresh_ttl` <!-- source-fn: health_heartbeats_use_legacy_source_scoped_keys_and_refresh_ttl@2834 --> | 2834 | 无 → async test () | 空 BookSet 启动，断言三 legacy source-scoped key 和每条 TTL3s；report connected/订阅数后检查标准 source与自定义字段，下一周期仍保持 connected，验证缓存心跳续写。 |
| `reference_evidence_is_set_only_for_persisted_lineage_and_deleted_on_barrier` <!-- source-fn: reference_evidence_is_set_only_for_persisted_lineage_and_deleted_on_barrier@2898 --> | 2898 | 无 → async test () | 真实录制/journal校验 root后等 SET，检查 evidence schema1、view_version匹配、producer及complete lineage；持 ingress guard 触发发布必须 DEL，释放后自动定向重试恢复 SET。再关闭 raw writer，必须重新写 DEL，防止 writer 死亡后重用旧证明。 |
| `global_reference_gate_invalidates_before_per_asset_gap_sweep` <!-- source-fn: global_reference_gate_invalidates_before_per_asset_gap_sweep@3039 --> | 3039 | 无 → async test () | 两资产起初均有 SET且Ready，验证 gate健康心跳以同 epoch/TTL1s刷新；记录 raw失败并阻塞下一资产写，必须已经看到更大 invalidation epoch 的 Invalid。释放后等同新 epoch Ready，同时两资产最新 evidence都 DEL，证明 gate先关闭再扫、Ready不等于proof完整。 |
| `dedicated_retirement_survives_normal_backpressure_and_precedes_ready_gate` <!-- source-fn: dedicated_retirement_survives_normal_backpressure_and_precedes_ready_gate@3211 --> | 3211 | 无 → async test () | 阻塞 sweep写、移除市场并填满容量1普通通道/overflow，再 retire应仍 Enqueued，removed后的晚live通知不能复活资产。再阻塞删除时gate序列只能 Invalid/Invalid；放行后才 Ready且delete涵盖snapshot/evidence，最终仅稳定替代sweep计一次完成。 |
| `mid_sweep_force_full_resync_never_reopens_old_gate` <!-- source-fn: mid_sweep_force_full_resync_never_reopens_old_gate@3371 --> | 3371 | 无 → async test () | 一轮sweep写被阻塞时再请求full resync并上报新health；释放后断言health新状态被发布、gate恰为Invalid/Invalid/Ready，full_resyncs_completed仅增加1，避免旧轮开门和多余第三轮。 |
| `optional_real_redis_pipeline_smoke_test` <!-- source-fn: optional_real_redis_pipeline_smoke_test@3472 --> | 3472 | 显式测试 Redis URL → async test () | 真实领取递增epoch、b接管a并抵御a晚删；验证live lifecycle永久、当前退市三live key缺失且tombstone有TTL，re-add恢复永久fence。归档精确重试成功、异bytes失败、TTL有界、100ms过期后重试不复活；另创建只准GET/MGET/PTTL/EVAL_RO等的临时ACL用户验证读取成功而SET/普通EVAL为NOPERM，最后删用户和测试资产key（source epoch计数不在最后DEL列表）。任何不支持Redis7+ ACL/EVAL_RO或凭证权限不足会使断言失败，绝不能随意指向线上Redis。 |

## 阅读与验证提示

先读 fake 与 blocking wrapper，理解哪些断言检查**请求**、哪些检查真实文件或 Redis；然后按“基础同步状态 → 参考前缀 → 证据持久化 → 退市归档 → sweep并发门”阅读。生产脚本原子地更新单资产状态，但本测试 fake 没有把普通 health pipeline 变成事务，也不能证明跨资产原子性。

可本地执行（本次只做文档验证，不启动测试或服务）：

```sh
cargo test -p pm-marketdata --test redis_materialized_view
cargo test -p pm-marketdata --lib redis::tests
```

需要专门准备可丢弃 Redis 才考虑启用 `--features redis-integration` 并用测试名称及 `-- --ignored` 单独运行真实 smoke。`PM_TEST_REDIS_URL` 应由本地安全环境注入，文档不提供真实地址/凭证。涉及 raw/journal 的测试有临时文件、后台异步 flush 与2秒等待边界，失败排查需区分持久化收敛迟缓、writer存活、Tokio时间与Redis超时，不宜只放大等待掩盖门控错误。publisher 必须在 evidence writers 关闭之前排空退休 archive；本页不宣称这些回归已在当前环境执行。
