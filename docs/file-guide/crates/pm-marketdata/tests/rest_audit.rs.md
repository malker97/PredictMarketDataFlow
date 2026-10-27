# `crates/pm-marketdata/tests/rest_audit.rs`

源码：[rest_audit.rs](../../../../../crates/pm-marketdata/tests/rest_audit.rs)；基线：`c676e9e`。

## 职责与关联

这是 `src/rest_audit.rs` 的 integration 回归套件，通过真实 OrderBook 状态机、共享目录/连接 gate、内存 REST mock 和两条恢复队列，验证低频比较何时只观察、何时可证明持续差异并 fail-closed。测试不向真实 CLOB/WS/Redis 发请求，也不直接测试目标刷新 worker 如何安装快照；它检查投递的类型化目标命令和 Dirty 边界。

主要覆盖：同时间戳 WS hash 链前缀豁免及过期、历史捕获 fixture、短暂/变化参考、默认 5 秒 confirmation clock、旧 REST 不回滚、断线不采样、在途 book 改变使样本失效，以及相同时间戳与较新时间戳的不同恢复路由。

## 主要类型与约束

- `SameTimestampPrefixFixture` 反序列化 `fixtures/same-timestamp-rest-prefix.json`，包含 REST 原始类型化响应、之前时间戳、mirror hash/卖档数量与预期 verified WS hash 链；fixture 只作可重复证据，不代表当前在线状态。
- `RepeatingClient` 通过 Arc/Mutex 共享响应队列、最后一份响应及 calls；队列耗尽时重复最后响应，便于形成间隔确认。可选 Semaphore gate 阻塞返回，以控制在途竞争；至少要提供一份响应，否则 mock panic。
- `worker` 默认用 2ms 选择/确认加速一般测试；只有明确使用 `RestAuditConfig::default()` 的时钟回归证明生产默认 1s/5s。共享 pacer 测试配置为 1000 次/秒，目标命令队列容量 4。
- helper 的 parse/锁/状态断言失败均 panic，表示测试前提不成立，不是生产错误处理。每个异步测试返回 `()`，通过显式 shutdown 等待 worker 报告再断言。

## 函数逐项说明

### 输入构造与可控 REST

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `price` <!-- source-fn: price@23 --> | 23 | 字符串 → Price | 解析数值价格供档位/事件复用，非法字面量以 expect 终止测试；不使用浮点近似。 |
| `size` <!-- source-fn: size@27 --> | 27 | 字符串 → Size | 解析测试数量，失败 panic；用于构建 hash 计算所需的精确类型。 |
| `level` <!-- source-fn: level@31 --> | 31 | 价格、数量字符串 → BookLevel | 调用 price/size 组成一个档位；任何非法值都在 helper 中失败，不访问共享簿。 |
| `market_for` <!-- source-fn: market_for@38 --> | 38 | condition ID、asset ID → DiscoveredMarket | 创建 yes=指定资产、no=附加 other 后缀的双资产市场与固定测试元数据；不做 discovery I/O。 |
| `snapshot` <!-- source-fn: snapshot@57 --> | 57 | timestamp、bid/ask size → OrderBookResponse | 构建 market-a/asset-a、0.4 买/0.6 卖的快照并重算 summary hash；数量变化可生成自洽但冲突的可信参考，hash 失败 panic。 |
| `change` <!-- source-fn: change@74 --> | 74 | timestamp、Side、新 size、广告 hash → PriceChangeEvent | 根据 Buy/Sell 选 0.4/0.6 价格，生成单资产绝对数量更新与固定 best bid/ask；让测试精确控制同时间戳 hash 链。 |
| `books_with_snapshot` <!-- source-fn: books_with_snapshot@93 --> | 93 | 初始 REST 快照引用 → SharedBookSet | 从快照映射建双资产目录，用 complete_resync 初始化目标簿并断言 verified=true；释放写锁后返回共享 handle，另一侧未被伪造为健康。 |
| `connected_state` <!-- source-fn: connected_state@108 --> | 108 | 无 → SharedConnectionState | 顺序调用 on_connected/on_subscribe_success 建可恢复会话；不是实际网络握手。 |
| `wait_until` <!-- source-fn: wait_until@115 --> | 115 | 可变布尔闭包 → 异步 `()` | 在最长两秒的 timeout 内 yield 等待可观测条件成立；超时 panic，避免普通实时时钟测试无限挂起。 |
| `RepeatingClient::new` <!-- source-fn: new@143 --> | 143 | 响应迭代器 → mock | 收集响应队列并初始化 last=None、calls=0、无 gate；clone 后各观察者看到同一请求历史。 |
| `RepeatingClient::with_gate` <!-- source-fn: with_gate@152 --> | 152 | self、Semaphore → self | 安装共享 gate，后续每次请求消耗一个许可才返回；用于在途修改簿的精确同步。 |
| `RepeatingClient::calls` <!-- source-fn: calls@157 --> | 157 | mock 引用 → usize | 锁内读取累计请求数；锁中毒 panic，计数在 gate 等待前增加，可用于确认请求已经在途。 |
| `RepeatingClient as RestBookClient::get_book` <!-- source-fn: get_book@163 --> | 163 | self、忽略的 asset ID → boxed future | 先加 calls，若有 gate 则获取并 forget 许可，再弹出下一响应并更新 last；队列空则克隆 last，最终用 from_snapshot 包装，缺少首响应/关闭 gate/锁中毒均 panic。 |
| `worker` <!-- source-fn: worker@196 --> | 196 | mock、books、connection → worker/metrics/两类 receiver | 调用 worker_with_config，固定选择与确认间隔均 2ms；返回接收端供测试检查是否意外发恢复命令。 |
| `worker_with_config` <!-- source-fn: worker_with_config@217 --> | 217 | mock、共享状态、自定义时序 → 四元组 | 建无界 resync、容量 4 的 target 通道、1000/s pacer 和 NoopRecordingHook，再构造并接入统一测试 metrics；无效配置 panic，不启动 worker。 |

### 每个回归场景

下列函数输入均为无、输出均为异步 `()`；断言失败即测试失败。

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `prior_same_timestamp_ws_hash_is_reference_stale_not_a_rollback` <!-- source-fn: prior_same_timestamp_ws_hash_is_reference_stale_not_a_rollback@253 --> | 253 | 无 → `()` | 在 110 时间戳先后应用两次已验证 WS 更新，REST 持续返回第一步；等待 reference_stale 指标后退出，断言两类恢复队列都空、簿仍 Synced 且保留最终 hash，不被已知前缀回滚。 |
| `batch_prefix_is_temporarily_reference_stale_then_expires_and_requests_repair` <!-- source-fn: batch_prefix_is_temporarily_reference_stale_then_expires_and_requests_repair@292 --> | 292 | 无 → `()` | 将三条共享最终 hash 的 WS 更新组批并 finalize，检查派生 hash 链与首前缀 valid_until；有效期内 REST 前缀只算 stale，按墙钟睡过独占截止后相同参考成为持续冲突，必须排 resync 和 target、簿变 Dirty。 |
| `captured_equal_cutoff_resync_is_reference_stale_without_repair` <!-- source-fn: captured_equal_cutoff_resync_is_reference_stale_without_repair@379 --> | 379 | fixture → `()` | 解码捕获样本并重算 REST/mirror hash，构造旧基础簿和两次同时间戳卖档更新，经 complete_resync 回放得到 fixture hash 链；随后审计旧 REST 应只记 reference_stale，不产生 persistent/repair，最终 0.99 档数量和 mirror hash 不变。 |
| `one_transient_mismatch_followed_by_exact_never_dirties_the_book` <!-- source-fn: one_transient_mismatch_followed_by_exact_never_dirties_the_book@484 --> | 484 | 无 → `()` | 首个自洽同时间戳冲突后 mock 改为精确本地响应，确认窗设 1 秒；等到 exact 后断言无持续差异、无两类恢复命令且 Synced，证明一次异常不能标脏。 |
| `repeated_samples_preserve_the_default_confirmation_deadline` <!-- source-fn: repeated_samples_preserve_the_default_confirmation_deadline@518 --> | 518 | 无 → `()` | 暂停 Tokio 时间，用默认每秒一次采样、5 秒确认和持续相同冲突；在 6 秒 timeout 内必须恰在 elapsed=5 秒收到唯一恢复请求，同时 target 已发、簿 Dirty、persistent=1。防止每个提前重复样本重置 first_seen 导致永不确认，最终 repair_requested 恰一。 |
| `changing_reference_samples_never_form_persistence_proof` <!-- source-fn: changing_reference_samples_never_form_persistence_proof@556 --> | 556 | 无 → `()` | 在 1 秒确认窗内观察至少四次交替不同数量/hash 的参考后停机；断言无 persistent/repair、队列均空和健康状态，说明不同 reference 不能拼成一份持续性证明。 |
| `older_rest_reference_is_inconclusive_and_never_rolls_back` <!-- source-fn: older_rest_reference_is_inconclusive_and_never_rolls_back@591 --> | 591 | 无 → `()` | 本地 timestamp 110，反复返回 timestamp 100 且数量不同的合法 REST；至少两次 inconclusive、不发恢复命令，Synced 及本地 hash 保留，拒绝仅凭旧参考回滚。 |
| `disconnected_gate_starts_no_audit_request` <!-- source-fn: disconnected_gate_starts_no_audit_request@615 --> | 615 | 无 → `()` | 给健康本地簿但注入从未连接的 gate，实际睡 20ms 后关闭任务；mock calls 与 checked 都为零，两类队列为空，验证 selection 阶段受连接许可保护。 |
| `book_change_while_rest_is_in_flight_makes_the_sample_obsolete` <!-- source-fn: book_change_while_rest_is_in_flight_makes_the_sample_obsolete@634 --> | 634 | 无 → `()` | 用零许可 gate 卡住 REST，确认一请求开始后通过合法 WS 更新把本地推进到 120，再放行旧响应；应记 obsolete、不计 exact/repair、不发命令，最终 hash 保留 advanced。 |
| `unknown_same_timestamp_conflict_fails_closed_and_requests_typed_target_refresh` <!-- source-fn: unknown_same_timestamp_conflict_fails_closed_and_requests_typed_target_refresh@676 --> | 676 | 无 → `()` | 持续返回 timestamp 110 的未知冲突，确认后检查 PersistentRestAudit trigger、目标 asset/market/generation、VerifiedRoot floor 与 PersistentRestMismatch 的两侧时间/hash 字段；target token 必须等于已标脏 live token，簿 Dirty 但原档位计算 hash 不被冲突 REST 覆盖。 |
| `newer_persistent_reference_queues_resync_without_forcing_reconnect` <!-- source-fn: newer_persistent_reference_queues_resync_without_forcing_reconnect@726 --> | 726 | 无 → `()` | 本地 110、REST 持续 120，确认后应 repair_requested、resync 有请求、target 队列为空且簿 Dirty；验证较新参考走受控 REST 修复而非无条件 fresh target/全局重连。 |

## 阅读与验证提示

- 生产对应 `src/rest_audit.rs` 的 `audit_capture`、`trusted_reference`、`commit_mismatch`；前缀有效性实际由 OrderBook 的 `rest_hash_is_prior_verified_ws_state` 判断。
- 可运行（文档任务未执行）：`cargo test -p pm-marketdata --test rest_audit`；单独观察确认时钟可用 `cargo test -p pm-marketdata --test rest_audit repeated_samples_preserve_the_default_confirmation_deadline`。
- 本文件共 26 个具名函数，含 15 个 helper/trait 方法和 11 个回归场景；没有本地定义的录制失败 mock 或关闭通道回归，不能把生产中的所有防御分支都称为本文件已覆盖。
- 批前缀过期测试采用墙钟 SystemTime，不能仅用 Tokio 暂停时间替代其有效期推进；默认确认测试则刻意使用 Tokio 虚拟时钟证明准确 5 秒截止。
