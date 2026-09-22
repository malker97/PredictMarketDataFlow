# Redis 物化视图 Schema（pm-marketdata v2）

更新时间：2026-07-31

## 定位与一致性约束

Redis 是 `pm-marketdata` 内存权威 order book 的异步物化视图，不参与行情应用、hash
校验或交易判定。book 更新侧只把 `asset_id + change kind` 放入有界 Tokio channel；
发布 task 按 asset 合并后再读取最新内存状态。Redis 超时、断开和重连均不得反向阻塞或
改变 book。

任何消费者都必须先读取 top 文档，并同时满足以下条件才可使用 full snapshot：

1. `sync_state == "Synced"`；
2. `last_verified_hash` 非空；
3. top 与 snapshot 的 `view_version`、`last_verified_hash` 相同；
4. `timestamp` 满足业务所需的交易所数据时效要求，`published_at_ms` 满足下述发布链路
   freshness 上限；两者必须分开判断。

任一条件失败都应 fail closed。尤其是 `Pending` / `Dirty` / `Resyncing` 时，即使旧
snapshot key 仍存在，也不得继续把它解释成当前已验证 book。`Pending` 是 price-change
batch 已应用但尚未在边界或静默超时结算的正常瞬态，不触发 resync。
top key 不存在也必须 fail closed；这表示市场已从当前跟踪集合退役，或发布链路已停止
续期，不能单凭 key 消失区分两者。

默认启用的发布器心跳每 60 秒（`redis_republish_secs` /
`PM_MD_REDIS_REPUBLISH_SECS`）按 asset 顺序全量重发 top，并为当时仍为 `Synced` 的 book
同时重发 snapshot。每次 top 发布都用 `SET ... EX` 把默认 180 秒 TTL
（`redis_top_ttl_secs` / `PM_MD_REDIS_TOP_TTL_SECS`）重新计时。因此 Redis 可用且
publisher 正常运行时，即使市场完全安静，当前 asset 的 `published_at_ms` 也会持续单调
推进且 top 不会过期；市场退役时 publisher 会用带 server-side lifecycle fence 的 tombstone
立即删除 top/snapshot/reference-evidence，TTL 仍作为异常退出时的兜底。
交易所 `timestamp` 在无行情时可以保持不变。消费端对发布链路的合理 freshness 上限应至少取
`redis_republish_secs × 2 + 调度/Redis 延迟余量`，不能要求交易所 `timestamp` 随心跳
推进。`redis_republish_secs = 0` 会禁用该保证并恢复仅由发布意图、启动及故障恢复触发
重发的旧行为；此时消费者必须另行约定更宽的 freshness 策略。

仓库内的参考消费者 `pm-validator` 将这两个时钟域暴露为独立配置：

- `--exchange-freshness-ms` / `PM_VALIDATOR_EXCHANGE_FRESHNESS_MS`：默认 10,000 ms，
  约束 exchange `timestamp` 的绝对 age，同时作为 T3.1b 方向性 view-lag 带的上界；这是
  业务/source 策略，安静的 daily-temperature 等 source 必须显式选择更宽值。
- `--publication-freshness-ms` / `PM_VALIDATOR_PUBLICATION_FRESHNESS_MS`：默认 150,000 ms，
  即默认 60s heartbeat 的两倍加 30s 调度/Redis 余量，并早于默认 180s top TTL。

150s 是 fail-closed 的 operational threshold，不是 publisher 的硬实时保证：全量重发按
asset 串行，Redis 故障重试与 round 时长没有硬上界。自定义 heartbeat/TTL 时必须同步审查
publication 阈值。exchange 与 publication 任一超限或位于检查时钟之后，validator 都返回
`VIEW_STALE`，且同轮保留所有维度的 reason；REST 恰好与旧 view 一致也不会豁免 exchange
业务时效闸门。旧 `--freshness-ms` / `PM_VALIDATOR_FRESHNESS_MS` 仅作为 deprecated 迁移
fallback，同时填充两维。

非零 top TTL 必须严格大于 `redis_republish_secs`，配置加载和 publisher 启动都会拒绝
小于或等于心跳周期的值；`redis_top_ttl_secs = 0` 是显式兼容开关，表示 top 继续作为
无 TTL 的持久 key 写入。

## Key 总览

| Key | Redis 类型 | TTL | 更新时机 |
|---|---|---:|---|
| `pm:v2:catalog:<source>` | STRING（紧凑 JSON） | 与 top 相同，默认 180 秒；0 可禁用 | 启动、发现集合变化、Redis 恢复、默认每 60 秒 publisher 心跳 |
| `pm:v2:{asset:<asset_id>}:top` | STRING（紧凑 JSON） | 默认 180 秒；0 可禁用 | 每次合并后的 asset 发布意图，以及启动、Redis 恢复和默认每 60 秒 publisher 心跳的全量重发；每次写入均续期 |
| `pm:v2:{asset:<asset_id>}:snapshot` | STRING（紧凑 JSON） | 默认 3600 秒 | 仅当内存 book 为 `Synced`；与 top 在同一 `MULTI/EXEC` pipeline 写入 |
| `pm:v2:{asset:<asset_id>}:reference-evidence` | STRING（独立 schema v1） | 与 top 相同 | 仅当 raw sidecar 与 causal journal 已持久化到当前完整 lineage tail 时 SET；其他状态与 top 在同一事务 DEL |
| `pm:v2:{asset:<asset_id>}:lifecycle-revision` | STRING（`producer_epoch:revision:producer_instance_id`） | live 时持久；退役后默认 24 小时 | 每次 live write 或 retirement tombstone 由 Lua CAS 更新，拒绝旧 producer/revision 的迟到写删 |
| `pm:v2:{asset:<asset_id>}:retired-reference-evidence:<producer_instance_id>:<root_causal_seq>` | STRING（不可变 archive） | 默认 24 小时 | 退役 tombstone 后默认等待 30 秒，raw ingress drain 且 checkpoint 持久化后只写一次；同值重试成功、异值冲突 fail closed |
| `pm:v2:reference-evidence-health:<source>` | STRING（独立 schema v1） | 与 health 相同，默认 90 秒且不可禁用 | 全量 evidence sweep 前先写 `invalid`，稳定完成后写 `ready`；默认每 30 秒 heartbeat 续期 |
| `pm:v1:runtime:<source>:market_ws` | HASH | 默认 90 秒 | 状态改变时立即写，默认每 30 秒刷新 |
| `pm:v1:runtime:<source>:discovery` | HASH | 默认 90 秒 | 状态改变时立即写，默认每 30 秒刷新 |
| `pm:v1:runtime:<source>:orderbook_validation` | HASH | 默认 90 秒 | 状态改变时立即写，默认每 30 秒刷新 |

`{asset:<asset_id>}` 是 Redis Cluster hash tag，使同一 asset 的 top、snapshot、
reference-evidence、lifecycle fence 与 retired archive 落在同一 slot。top 默认 TTL 是
publisher 心跳的三倍：增量、心跳和恢复全量发布都原子执行
`SET key value EX <ttl>`，所以仍在跟踪的市场持续续期，退役市场则不需要 tombstone。
消费者仍必须检查 freshness，不能把 key 存在当成健康。snapshot 使用较长 TTL：短暂
resync 时保留最后一份已验证快照供诊断，但持续失步后会自动消失。

部署时 top TTL 应小于或等于 snapshot TTL（默认 `180 <= 3600`）。Synced 发布会在同一
事务里同时续期两者；保持该关系可避免一个刚写入的 Synced top 尚存在时，其配对
snapshot 已先因 TTL 到期而消失。若显式禁用 top TTL，则此关系不适用，但消费者更必须
依赖 freshness 字段 fail closed。

健康 key 保留旧 dashboard 使用的 `pm:v1:runtime:<source>:<component>` 命名和 HASH
类型。v2 只改变 order-book 视图，不另造一套健康前缀。

## Source catalog 文档

catalog 是当前 daemon 成功发现并实际安装到 `BookSet` 的完整市场集合，不是历史 key
索引。消费者必须先从 catalog 取得允许的 asset id，再读取对应
top/snapshot/reference-evidence；禁止扫描
`pm:v2:{asset:*}:top` 来推断当前订阅集合。这样即便 Redis 中仍有旧 key，也不会混入
validator 或 dashboard。

示例：

```json
{"schema_version":2,"source":"crypto-hourly","published_at_ms":1784930000123,"markets":[{"condition_id":"0xabc","event_slug":"bitcoin-up-or-down-july-24-1pm-et","slug":"bitcoin-up-or-down-july-24-1pm-et","question":"Bitcoin Up or Down?","end_time":"2026-07-24T18:00:00Z","outcomes":[{"label":"Up","asset_id":"123"},{"label":"Down","asset_id":"456"}],"tick_size":"0.01","neg_risk":false}]}
```

`markets` 按 `condition_id` 稳定排序；每个市场固定包含正、负两个 outcome，顺序分别为
Gamma 的 Yes/Up 与 No/Down。`tick_size` 保留原始十进制字符串，价格与数量消费端不得转为
二进制浮点后再用于一致性判断。catalog 使用 top TTL 策略：在订 source 持续续期，daemon
或 publisher 停止后自然消失。key 缺失、schema/source 不符、过期或 asset 不在 catalog 时
均须 fail closed。

## Top 文档

示例：

```json
{"schema_version":2,"view_version":42,"asset_id":"123","condition_id":"0xabc","timestamp":"1784851200123","published_at_ms":1784851200456,"sync_state":"Synced","sync_reason":null,"dirty_for_ms":null,"last_verified_hash":"9d5...","best_bid":{"price":"0.49","size":"125.5"},"best_ask":{"price":"0.51","size":"80"},"spread":"0.02"}
```

| 字段 | 类型 | 语义 |
|---|---|---|
| `schema_version` | integer | 当前为 `2` |
| `view_version` | integer | publisher 进程内单调递增 revision；只用于关联同次 top/snapshot，不作为跨重启全局序号 |
| `asset_id` | string | outcome token / asset id |
| `condition_id` | string | Polymarket condition id |
| `timestamp` | string 或 null | 内存 book 最近安装的 exchange timestamp |
| `published_at_ms` | integer | 本机 Unix epoch 毫秒 |
| `sync_state` | `"Synced"` / `"Pending"` / `"Dirty"` / `"Resyncing"` | 当前完整 book 的一致性状态 |
| `sync_reason` | object 或 null | Pending batch、Dirty 首个 fault，或 Resyncing epoch；Synced 时为 null |
| `dirty_for_ms` | integer 或 null | 当前连续 Dirty 区间已持续多久 |
| `last_verified_hash` | string 或 null | 只在 Synced 时存在，且授权当前 top 与 snapshot |
| `best_bid` / `best_ask` | `{price,size}` 或 null | 从同一内存 depth 推导，价格和数量为精确十进制字符串 |
| `spread` | string 或 null | 非 crossed book 的 `best_ask - best_bid` |

`sync_reason.kind` 取值及附加字段：

- `batch_pending`：`timestamp`、`expected_hash`
- `hash_mismatch`：`expected`、`actual`
- `stale_event`：`current_timestamp`、`event_timestamp`
- `disconnected`
- `snapshot_rollback`：`current_timestamp`、`snapshot_timestamp`
- `external_mark`
- `persistent_rest_mismatch`：`local_timestamp`、`local_hash`、`rest_timestamp`、`rest_hash`
- `missing_hash`
- `hash_unavailable`：`detail`
- `conflicting_hashes`：`first`、`second`
- `resyncing`：`epoch`

Pending/Dirty/Resyncing top 的 `last_verified_hash` 固定为 null，避免把旧 hash 误写成
当前状态已经验证。最后一份已验证 hash 仍保存在旧 snapshot 文档中，但只能用于诊断。

## Snapshot 文档

示例：

```json
{"schema_version":2,"view_version":42,"asset_id":"123","condition_id":"0xabc","timestamp":"1784851200123","published_at_ms":1784851200456,"sync_state":"Synced","last_verified_hash":"9d5...","verified_ws_hash_chain":[{"timestamp":"1784851200123","hash":"8c4...","proof_created_at_ms":1784851200100,"valid_until_ms":1784851205100},{"timestamp":"1784851200123","hash":"9d5..."}],"bids":[{"price":"0.49","size":"125.5"}],"asks":[{"price":"0.51","size":"80"}]}
```

snapshot 是单个预物化 JSON STRING，读侧使用一次 `GET` 即可取得完整 book，不再扫描
ZSET/HASH。`bids` 为 best → worst（价格降序），`asks` 为 best → worst（价格升序）。
publisher 只从 `SyncState::Synced` 构造 snapshot；Pending/Dirty/Resyncing pipeline
不包含 snapshot 命令，因此旧 snapshot 保留至下一次验证成功覆盖或 TTL 到期。

同一 asset 的 Synced top、snapshot 与 reference-evidence 通过一个原子 Redis Lua 写入，并共享
`view_version`、`timestamp` 和 `last_verified_hash`。需要 reference-fork locator 的消费者必须
对三个 key 使用同一次 `MGET`，再按本文开头的规则验证。普通 live reader 绝不读取 retired
archive。

`verified_ws_hash_chain` 是可选的兼容字段（旧文档缺失时按空数组读取），最多 64 项，按
同一 WS session 内的到达顺序保存当前 timestamp 的 hash lineage。非空时每项 timestamp 必须
等于 snapshot timestamp、hash 必须是小写 SHA-1、相邻 timestamp/hash 不得重复，且链尾必须
等于 `last_verified_hash` 并是下述 strong proof；任一不变量失败都必须 fail closed。

entry 有两种 proof 强度：

- advertised WS final hash，以及 current-session、proof-carrying equal-cutoff anchor，是 strong
  proof；两项时间字段都省略，不因 wall clock 过期。
- live `Synced/Pending` 路径中，一个跨 frame batch 的中间 depth 没有自己的 advertised hash。
  只有 batch-final `Hfinal` 在最终选定的 exact-wire `last_trade_price` metadata 下验证成功后，
  才可把 arrival-ordered、由本地完整 summary 重算出的 prefix hash 暂时授权为 derived proof。
  derived entry 必须同时携带 `proof_created_at_ms` 与 exclusive `valid_until_ms`，严格满足
  `valid_until_ms - proof_created_at_ms == 5000`，且 `proof_created_at_ms <= published_at_ms`。

schema v2 引入上述有期限的 derived proof 语义。旧 v1 消费者会忽略未知的时间字段，并把
prefix hash 当成无期限 strong proof，因此 v2 producer 不得与 v1 validator/dashboard 同时
运行。消费者必须拒绝不等于 `2` 的 catalog/top/snapshot；部署时先停旧消费者，再切换 v2
marketdata，最后启动 v2 消费者，禁止混合版本滚动升级。

REST 在同一 timestamp 命中链尾之前的 strong entry，或在
`proof_created_at_ms <= checked_at_ms < valid_until_ms` 内命中 derived entry，才可证明 REST 是
已授权的 WS 历史前缀。合法但已过期的 derived entry 只是不再参与 prefix 分类，不会使整个
Synced view 失效；到达 `valid_until_ms` 的边界即失效。publisher heartbeat 只能原样重发 entry，
不得用新的 `published_at_ms` 续期 proof；链尾 `Hfinal` 永远不得带 deadline。

derived deadline 在 prefix 首次到达时固定，而不是在 batch finalize 时开始；相邻相同 hash
去重保留最早 deadline，后续 strong proof 可把同一相邻 hash 升级为无期限。final mismatch、
missing hash、snapshot、Dirty、continuity invalidation、失败 boundary 都清理 provisional proof。
resync buffer 没有可信 arrival wall time，因此 replay 绝不生成 derived proof；replay 仍可保留
既有 strong equal-cutoff anchor，并把成功验证的 advertised final hash 作为 strong tail。

普通 REST/WS snapshot 或连接连续性断裂会清空该链。唯一 snapshot 相关例外仍是 current-session
recovery buffer 未失效、且 buffered advertised WS hash 与自验通过的 REST snapshot 在同一
timestamp 精确命中 equal-cutoff：此时该 cutoff 可作为 strong lineage anchor。任意 snapshot
本身、失效/溢出的 buffer、derived replay prefix 或跨 session 事件都不能生成该证明。

## Reference evidence 文档（独立 schema v1）

T3.1e-B 使用独立 key，不修改 top/snapshot schema v2。这个文档本身不是“已证明上游分叉”的
裁决，只是把同一 `view_version` 的 verified book 绑定到 append-only raw/sidecar/journal：

```json
{"schema_version":1,"view_version":42,"producer_instance_id":"1785000000000-1234","asset_id":"123","condition_id":"0xabc","published_at_ms":1785000000456,"timestamp":"1785000000000","last_verified_hash":"9d5...","recovery_token":{"incarnation":3,"revision":7},"global_invalidation_epoch":2,"lineage":{"status":{"kind":"complete"},"lineage_truncated":false,"run_id":"1785000000000-1234","connection_generation":5,"root_causal_seq":100,"tail_causal_seq":118,"root_raw_record_id":90,"tail_raw_record_id":104,"max_raw_record_id":104,"raw_gap_epoch":0,"root_state":{},"tail_state":{}},"journal":{"run_id":"1785000000000-1234","path":"/var/lib/pm-marketdata/crypto-hourly.reference-journal-v1.jsonl","accepted_causal_seq":118,"persisted_causal_seq":118,"writer_alive":true,"raw":{"run_id":"1785000000000-1234","base_path":"/var/lib/pm-marketdata/crypto-hourly.jsonl","index_path":"/var/lib/pm-marketdata/crypto-hourly.jsonl.index.jsonl","accepted_record_id":104,"persisted_record_id":104,"gap_epoch":0,"writer_alive":true}}}
```

publisher 仅在以下条件同时成立时 SET：book 为 Synced；lineage 来自同一 producer/run、未
truncated，tail 的稳定状态与当前 book 完全一致；journal 和 raw sidecar 的 persisted
checkpoint 都覆盖 tail；两个 writer 仍存活。否则必须在写 top 的同一事务 DEL，避免旧 evidence
跨 Dirty/Resyncing、REST recovery、target refresh、disconnect、recording/journal gap 或进程重启
继续存在。

T1.4d 仍保持 Redis view schema **2**、reference-evidence envelope **1**、main raw/index **1**。
新 lineage 成对携带 `root_input` 和 `replay_dependency`：两者都缺失才走 legacy 分支；仅有一个
或未知类型必须 fail closed。`root_input.kind=main_raw` 的 `raw_record_id` 是实际输入 receipt，
与 `root_raw_record_id` 一致；`kind=journal_commit` 的 `causal_seq` 是真实根提交的 journal 地址，
此时 `root_raw_record_id=null`，不得借用无关 raw ID。`replay_dependency.origin_causal_seq` 是线性
bootstrap 起点，`min_raw_record_id` 是 main 依赖下界；它们是扫描边界，不代替 root 输入地址。
只有最终真实 root 提交起的状态可作为 candidate/convergence。

独立 journal-only 根在尚无 main 依赖时，main 的 min/max/tail raw bounds 为 `null`；满足真实
journal 持久化及既有 writer/ingress/checkpoint fence 即可 Ready 或 seal，不等待下一条 WS。
后续 main WS 只推进依赖 bounds，不更换根。恢复动作使用 journal **3**、proof manifest **5**；
旧消费者遇到新版本必须拒绝解释，不能删除新字段或把 compound root 降格为单 REST 快照。
新版保留 journal1/2、manifest3/4 的明确兼容分支。详见
[T1.4d 恢复证明根](tasks/T1.4d-recovery-reference-roots.md)。

### Producer/lifecycle fence 与退役 archive

publisher 启动后先对 `pm:v2:producer-epoch:<source>` 执行 `INCR`，在本进程的每个 live
write/tombstone 中携带该 `producer_epoch`、进程内单调 `revision` 与
`producer_instance_id`。同 asset 的 Lua CAS 只允许同 producer/epoch 的非倒退 revision；
更高 epoch 仅可由 full-resync live write 接管。退役 tombstone 不允许接管，因此旧进程延迟
完成的 delete 不能删除新进程或 re-add 后的新 book。live write 会清除 lifecycle TTL；退役
tombstone 给 fence 设置与 archive 相同的默认 24 小时 TTL。

退役先立即 tombstone live top/snapshot/reference-evidence；archive 是独立的、仅追加的审计
材料，不得重新进入 live 热路径。producer 默认等待 30 秒让 validator 已开始的 live read 和
in-flight raw ingress 收敛，然后冻结完整 archive JSON，并在网络 retry 中复用完全相同的 bytes。
archive key 同时包含 producer 和 lineage `root_causal_seq`，因此同 asset 被 re-add 后的新一代
lineage 不会覆盖旧代。Redis 仅在 key 不存在时创建；已存在且 bytes 完全相同视为幂等成功，
任何不同 bytes 都是 collision 并 fail closed。archive 第一次物化时同时冻结绝对
`expires_at_ms = archived_at_ms + TTL`；Redis Lua 用 server `TIME` 与 `PXAT` 写入。网络响应丢失后
可按同一 deadline 幂等重试，但 deadline 已过时只返回成功 no-op，绝不重新创建并延长证据生命期。

archive 内嵌 frozen `top_json`、`snapshot_json`、`reference_evidence_json`，并记录 source、
producer、view version、root causal sequence 和 archive 时间。journal checkpoint 固定在
asset retirement barrier 之前；raw checkpoint 则在 settle 时取 drain 后的值，并且只有
`accepted_record_id == persisted_record_id`、ingress started/completed 相等、无 gap 时才发布
ingress fence。这样证明窗口不包含 asset-retired barrier，同时不会遗漏 retirement 发生时仍
在持久化中的 raw frame。

validator 从原始 live 三键 `MGET` 捕获候选的 `(producer_instance_id, root_causal_seq)`，之后
只按这个不可变 locator 读取 archive；不得从更晚的 gate 或 re-add view 猜测。两次 archive
读取除 typed 字段完全相同外，还必须绑定外层 JSON bytes 的 SHA-256。未知/malformed archive、
producer/root/view 不符或同 key collision 都是 terminal invalid。候选最多 pending 12 小时，
archive 默认保留 24 小时，proof retry 默认 1 秒指数退避到 60 秒，单 proof scan 默认最多
64 GiB。

优雅停机时，所有 mutation producer 退出后必须先关闭并 join Redis publisher，同时保持 causal
journal handle 与一个 raw recorder sender 存活；这样 pending archive 仍可等待默认 30 秒 settle
并取得 durable checkpoint。publisher 完成后才关闭/flush journal 与 raw writer。archive 写失败时
停机 drain 有界退出，但 report 必须标记 `drain_incomplete` 和 pending archive 数，daemon 将其视为
停机错误并返回非零，不能静默丢失。

raw 主文件仍是冻结的 T1.4 v1。`<raw>.index.jsonl` 以 `(run_id,raw_record_id)` 映射 raw
segment 与一基物理行，并保存 exact v1 JSON bytes 的 SHA-1；causal journal 以同进程严格递增
`causal_seq` 记录 lock-scoped before/after 与 raw frame/event/asset ordinal。独立 auditor 必须读取
并校验这些 append-only 文件；缺 key、未知 schema、缺 sidecar 行、checkpoint 落后、sequence gap、
run/generation 不同或 barrier 都只能得到 unresolved，不能靠 Redis 文档单独 reconciliation。

### Source-wide evidence gate

per-asset evidence 还受 source-wide gate 约束：

```json
{"schema_version":1,"source":"crypto-hourly","producer_instance_id":"1785000000000-1234","published_at_ms":1785000000500,"state":"ready","global_invalidation_epoch":2,"raw_gap_epoch":0,"writers_healthy":true}
```

`ready` 的语义 token 是
`(producer_instance_id, global_invalidation_epoch, raw_gap_epoch)`；只有
`raw_gap_epoch != null` 且 `writers_healthy == true` 才合法。gate 使用不可禁用的 health TTL，
heartbeat 只续期并更新 `published_at_ms`，不得改变语义 token。单 source 同时只允许一个活跃
publisher；gate 是审计 fence，不是 leader election。

由于全局 key 无法与所有 asset hash slot 做跨资产事务，publisher 使用 fail-closed seqlock：
先成功写 `invalid`，再写 catalog、逐 asset 原子 top/snapshot/evidence、retirement deletes 和 runtime
health；完成后重新采样完整 health tuple，只有 tuple 未变、writer healthy 且没有新的 full-resync
请求时才写 `ready`。写 `ready` 后再次采样；任何变化都立即重写 `invalid` 并重新全量 sweep。
中途任一步失败都保持 `invalid`。异步 gate 不宣称在内存发现 gap 的同一瞬间线性失效；它只为
事后 reconciliation 提供新鲜、可双读的稳定 fence。

T3.1e auditor 必须直读 Redis primary。候选只能来自退役前 live 三键同一次 `MGET` 所记录的
`(producer_instance_id, root_causal_seq)` locator；proof 按以下顺序独立双读：

1. 读取 `G1`（source gate），再按候选 locator `GET` 不可变 retired archive `A1`。
2. 扫描 raw/index/journal 到稳定 EOF，验证 sidecar SHA-1、连续 causal sequence、无 gap/barrier，
   并独立重放 root 到 candidate/tail；Redis descriptor 只允许作为 bounded hint。
3. 按完全相同的 locator 再 `GET` archive `A2`，最后读取 `G2`。

G1/G2 必须都是 fresh、非未来时间、`ready`、writer healthy 且语义 token 相同；heartbeat 造成的
`published_at_ms` 前进允许存在，但 gate publication 必须晚于 observation/proof end 和 archive
内嵌 evidence publication。A1/A2 的 exact outer JSON bytes 及其 SHA-256 必须完全相同，外层
producer/root/view 必须匹配候选 locator；解析出的 frozen top/snapshot/reference-evidence 内层文档
还必须在 asset、condition、view、timestamp、hash、recovery、root/tail/checkpoint 上相互一致，且
evidence 的 producer/global epoch/raw gap 必须匹配 gate。缺 archive 或动态 gate
not-ready/stale/changed 可在 12 小时窗口内继续 pending，最终才 `unresolved`；不可变 archive
本身的未知 schema、malformed payload、producer/root/view/candidate identity 错误必须立即 terminal
`INVALID`，不得重试。文件证据的不可恢复 schema/digest/gap/barrier 错误按 verifier 的固定 reason
terminal `unresolved`；两次 archive 读取变化或 checkpoint 未覆盖 `tail_causal_seq` /
`max_raw_record_id` 同样不能升级为 reconciled。

## 健康 HASH

三个健康 key 都包含：

| Field | 语义 |
|---|---|
| `state` | 上层最近上报的 component 状态；未接线时为 `starting`，不得解释为 healthy |
| `source` | key 中的 source |
| `updated_at_ms` | 本次 heartbeat 的 Unix epoch 毫秒 |
| `publisher_state` | 成功写入时为 `connected` |
| `publish_failures` | publisher 累计 Redis error/timeout |
| `channel_full` | book 更新侧累计遇到 bounded channel full 的次数 |

`orderbook_validation` 还包含 `asset_count`、`synced_asset_count`、
`pending_asset_count`、`dirty_asset_count`、`resyncing_asset_count`。上层可通过非阻塞
health intent 添加旧 dashboard 需要的字段，例如 `subscribed_asset_count` 或 discovery
error；保留字段 `state/source/updated_at_ms` 由 publisher 统一覆盖。

## 故障、恢复与消费建议

- channel 内和 overflow 区都按 asset 只保留最高 revision；channel 满不会 await。若
  overflow 锁恰好竞争，更新侧只置一个原子 full-resync flag，仍不等待。
- Redis 操作默认 2 秒 timeout；失败后从 100 ms 指数退避，默认封顶 30 秒。期间
  publisher 继续接收并合并意图，内存 book 不受影响。
- Redis 恢复后，不把单个成功写当成 recovered。publisher 必须先重新读取并发布全部
  当前 asset，再成功写一轮三个健康 key，才增加 recovery counter 并回到增量模式。
- Redis 故障或 publisher 停止超过 top TTL 后，top 会自然消失；消费端应把它视为链路
  不可用并 fail closed。该语义与市场正常退役共用同一种“key 不存在”结果。
- 周期重发复用上述全量恢复机制，但仍由同一个 publisher task 串行执行，不进入 book
  应用热路径。轮内已被新鲜全量写覆盖的旧 intent 会被吸收；更晚的 intent 保留并在轮后
  写入，`published_at_ms` 不会倒退。`heartbeat_republish_rounds` 统计成功完成的周期轮，
  `heartbeat_republish_writes` 统计周期重发尝试中的成功 asset 写（包括整轮完成前已成功的
  部分）。
- 全量重发中途失败可能留下部分较新 key；每个 top 自带状态、timestamp、hash 和
  revision，消费者仍应逐 asset fail closed。下一轮重试会再次全量覆盖。
- `view_version` 在 publisher 重启后可从小值重新开始。跨重启 freshness 应使用
  `published_at_ms + timestamp + last_verified_hash`，不能只比较 revision 大小。

### Validator retirement-race observation (T3.1o)

The existing lifecycle fence is persistent for live assets and expiring only after the publisher's
atomic retirement deletion. Catalog-mode validators now read that fence and its PTTL in the same
asset-slot `EVAL_RO` operation as the view (Redis 7+; no ordinary `EVAL` fallback). A later catalog absence alone cannot explain an earlier missing
view: the original read itself must already carry the expiring tombstone, and a final atomic read
must retain the same producer/epoch/revision token with all live keys absent.

A verified retirement racing a frozen round is `RACE_INCONCLUSIVE / NOT_COMPARABLE`, accompanied
by a version1 `catalog_retirement` witness in the validator record. It retains the original expected
asset and error observation, never contributes content coverage, and does not clear prior faults.
A non-expiring lifecycle with an expired top remains UNAVAILABLE. Updated native consumers are
required to validate the witness; this adds no Redis keys and changes no Redis document schema.

Retirement witness integer fields use Rust u64 bounds; PTTL must be a positive i64. Native
consumer checks reject oversized JSON integers as well as negative, missing and boolean values.
