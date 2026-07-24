# Redis 物化视图 Schema（pm-marketdata v2）

更新时间：2026-07-23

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

默认启用的发布器心跳每 60 秒（`redis_republish_secs` /
`PM_MD_REDIS_REPUBLISH_SECS`）按 asset 顺序全量重发 top，并为当时仍为 `Synced` 的 book
同时重发 snapshot。因此 Redis 可用且 publisher 正常运行时，即使市场完全安静，当前
asset 的 `published_at_ms` 也会持续单调推进；交易所 `timestamp` 在无行情时可以保持
不变。消费端对发布链路的合理 freshness 上限应至少取
`redis_republish_secs × 2 + 调度/Redis 延迟余量`，不能要求交易所 `timestamp` 随心跳
推进。配置为 `0` 会禁用该保证并恢复仅由发布意图、启动及故障恢复触发重发的旧行为；
此时消费者必须另行约定更宽的 freshness 策略。

## Key 总览

| Key | Redis 类型 | TTL | 更新时机 |
|---|---|---:|---|
| `pm:v2:{asset:<asset_id>}:top` | STRING（紧凑 JSON） | 无 | 每次合并后的 asset 发布意图，以及启动、Redis 恢复和默认每 60 秒 publisher 心跳的全量重发 |
| `pm:v2:{asset:<asset_id>}:snapshot` | STRING（紧凑 JSON） | 默认 3600 秒 | 仅当内存 book 为 `Synced`；与 top 在同一 `MULTI/EXEC` pipeline 写入 |
| `pm:v1:runtime:<source>:market_ws` | HASH | 默认 90 秒 | 状态改变时立即写，默认每 30 秒刷新 |
| `pm:v1:runtime:<source>:discovery` | HASH | 默认 90 秒 | 状态改变时立即写，默认每 30 秒刷新 |
| `pm:v1:runtime:<source>:orderbook_validation` | HASH | 默认 90 秒 | 状态改变时立即写，默认每 30 秒刷新 |

`{asset:<asset_id>}` 是 Redis Cluster hash tag，使同一 asset 的 top 与 snapshot 落在同一
slot。top 不设 TTL，是为了让 Dirty 原因和最后更新时间保留给诊断；消费者必须检查
freshness，不能把 key 存在当成健康。snapshot 使用较长 TTL：短暂 resync 时保留最后一份
已验证快照供诊断，但持续失步后会自动消失。

健康 key 保留旧 dashboard 使用的 `pm:v1:runtime:<source>:<component>` 命名和 HASH
类型。v2 只改变 order-book 视图，不另造一套健康前缀。

## Top 文档

示例：

```json
{"schema_version":1,"view_version":42,"asset_id":"123","condition_id":"0xabc","timestamp":"1784851200123","published_at_ms":1784851200456,"sync_state":"Synced","sync_reason":null,"dirty_for_ms":null,"last_verified_hash":"9d5...","best_bid":{"price":"0.49","size":"125.5"},"best_ask":{"price":"0.51","size":"80"},"spread":"0.02"}
```

| 字段 | 类型 | 语义 |
|---|---|---|
| `schema_version` | integer | 当前为 `1` |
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
- `missing_hash`
- `hash_unavailable`：`detail`
- `conflicting_hashes`：`first`、`second`
- `resyncing`：`epoch`

Pending/Dirty/Resyncing top 的 `last_verified_hash` 固定为 null，避免把旧 hash 误写成
当前状态已经验证。最后一份已验证 hash 仍保存在旧 snapshot 文档中，但只能用于诊断。

## Snapshot 文档

示例：

```json
{"schema_version":1,"view_version":42,"asset_id":"123","condition_id":"0xabc","timestamp":"1784851200123","published_at_ms":1784851200456,"sync_state":"Synced","last_verified_hash":"9d5...","bids":[{"price":"0.49","size":"125.5"}],"asks":[{"price":"0.51","size":"80"}]}
```

snapshot 是单个预物化 JSON STRING，读侧使用一次 `GET` 即可取得完整 book，不再扫描
ZSET/HASH。`bids` 为 best → worst（价格降序），`asks` 为 best → worst（价格升序）。
publisher 只从 `SyncState::Synced` 构造 snapshot；Pending/Dirty/Resyncing pipeline
不包含 snapshot 命令，因此旧 snapshot 保留至下一次验证成功覆盖或 TTL 到期。

同一 asset 的 Synced top 与 snapshot 通过一个原子 Redis transaction 写入，并共享
`view_version`、`timestamp` 和 `last_verified_hash`。建议读侧对两个 key 使用同一次
`MGET`，再按本文开头的四项规则验证。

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
- 周期重发复用上述全量恢复机制，但仍由同一个 publisher task 串行执行，不进入 book
  应用热路径。轮内已被新鲜全量写覆盖的旧 intent 会被吸收；更晚的 intent 保留并在轮后
  写入，`published_at_ms` 不会倒退。`heartbeat_republish_rounds` 统计成功完成的周期轮，
  `heartbeat_republish_writes` 统计周期重发尝试中的成功 asset 写（包括整轮完成前已成功的
  部分）。
- 全量重发中途失败可能留下部分较新 key；每个 top 自带状态、timestamp、hash 和
  revision，消费者仍应逐 asset fail closed。下一轮重试会再次全量覆盖。
- `view_version` 在 publisher 重启后可从小值重新开始。跨重启 freshness 应使用
  `published_at_ms + timestamp + last_verified_hash`，不能只比较 revision 大小。
