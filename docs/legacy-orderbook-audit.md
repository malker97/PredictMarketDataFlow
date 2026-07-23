# 旧 Python orderbook / WebSocket 链路审计

## 审计结论

旧实现不是经过连续性证明的 mirror orderbook，而是“REST/WS 快照 + WS 增量 + Redis 当前态”的 best-effort 副本：`book` 会无条件重写深度，`price_change` 只按本地时间戳拒绝旧事件，事件 hash 只被保存或用于同时间戳去重；没有 source sequence gap、hash mismatch、snapshot/delta handoff 任一失败触发的 dirty / fail-closed 状态。`reference/polymarket-runtime/lua/replace_book_snapshot.lua:83-165`；`reference/polymarket-runtime/lua/apply_price_change_batch.lua:161-194`；`reference/polymarket-runtime/lua/apply_price_change_batch.lua:211-251`

定期校验能够诊断 REST 与 Redis 的 top/depth 差异，但 hash 不参与通过/失败判定，校验器也明确是只读工具；因此它不能把副本从“漂移”恢复为“已证明同步”。`reference/polymarket-runtime/src/polymarket_runtime/orderbook_validator.py:375-418`；`reference/polymarket-runtime/docs/orderbook-validation.md:5-10`

8 项清单中，1–5、7–8 可由代码和参考资料完整回答。第 6 项的进程/网络跳数和代码级量级可以回答，但仓库没有 `recv_ts_ms → signal decision` 的运行样本，因此实际 post-receive 延迟标为未完全可验证；现有上海回放只测量 Match Engine 到本机接收的延迟。`reference/polymarket-runtime/docs/shanghai-replay.md:18-27`；`reference/polymarket-runtime/lua/apply_price_change_batch.lua:367-387`

## 1. WS 事件到 Redis 的写入路径

正常 full-depth 模式先订阅 `level=2`、`initial_dump=true`，首个订阅还启用 `custom_feature_enabled`；`alert_only` / `top_only` 改为 `level=1`、`initial_dump=false`，本身就不承诺维护 mirror depth。`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:26-41`；`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:593-620`

| 事件 | 正常模式的应用方式 | 丢弃或简化行为 |
|---|---|---|
| `book` | 以 `asset_id` 找 mapping，调用一次 `replace_book_snapshot`；Python 将 hash、metadata、全部 bids/asks 传给 Lua，Lua 删除四个 depth key 后逐档重建，再写 top、meta 和本地 ingest sequence。`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:207-219`；`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:198-215`；`reference/polymarket-runtime/lua/replace_book_snapshot.lua:83-165` | mapping 不存在时静默返回；`alert_only` / `top_only` 只允许 alert 观察，跳过 Redis depth 和 OHLC。`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:207-218` |
| `price_change` | 优先按 `market` 找 mapping，失败时退到第一条 change 的 `asset_id`；整条消息一次 `EVALSHA`。Lua 对每条 change 做 `ZADD/HSET` 或 `ZREM/HDEL`，采用事件的 `best_bid/best_ask` 更新 top，并在同一 Lua 内判断 Yes/No ask sum。`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:221-245`；`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:217-237`；`reference/polymarket-runtime/lua/apply_price_change_batch.lua:202-318`；`reference/polymarket-runtime/lua/apply_price_change_batch.lua:320-387` | mapping 不存在时静默返回；`alert_only` / `top_only` 跳过 Redis depth，某些模式甚至在 JSON decode 前直接 fast-skip 整帧，只保留计数/延迟。`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:178-200`；`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:221-245` |
| `tick_size_change` | 写 asset meta 的新旧 tick、事件/接收时间和 `status=synced`，再写 condition hash 的 tick 与更新时间；不更新 depth、hash 或 ingest sequence。`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:282-301` | mapping 不存在、asset id 为空或处于 `alert_only` / `top_only` 时忽略。`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:247-255`；`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:282-286` |
| `best_bid_ask` | 读取当前 depth size hash 补 best size，写一个 top hash，并可调用 snapshot-close 逻辑关闭已有机会；它不修改 bids/asks depth。`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:303-350` | `alert_only` 不写 Redis；`top_only` 按 asset 节流，默认同一 asset 1 秒只写一次，并且可不读取 size。`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:16-20`；`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:257-280`；`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:293-298` |
| `market_resolved` | 标记 condition resolved，尝试关闭已有机会，再按 source 持久化或设置 TTL/移除索引。`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:282-288`；`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:452-460` | mapping 不存在或 `alert_only` 时忽略。`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:282-288` |
| `last_trade_price` / `new_market` | 不应用到 Redis。`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:290-291` | 两类事件被明确静默丢弃；其他未知 `event_type` 也只有计数，没有持久化或恢复动作。`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:202-204`；`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:282-291` |

full-depth 路径仍维护两套可能分叉的“真相”：`price_change.best_bid/best_ask` 被声明为信号所用的权威 top，而 ZSET depth 只用于 size、fallback 和 reconciliation；`best_bid_ask` 又只改 stored top、不改 depth。`reference/polymarket-runtime/lua/apply_price_change_batch.lua:1-5`；`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:303-350`

## 2. Hash 校验

结论：没有真正的 book hash 校验，也没有 hash 失败后的恢复动作。

- 全量 snapshot 的 hash 只被原样写入 top/meta 的 `last_hash`；脚本没有重算 hash、与旧 hash 比较或在不一致时拒绝写入。`reference/polymarket-runtime/lua/replace_book_snapshot.lua:34-41`；`reference/polymarket-runtime/lua/replace_book_snapshot.lua:135-165`
- 增量 hash 只用于 `(event_hash == last_event_hash && engine_ts == last_event_engine_ts)` 的重复事件识别；不同 hash、缺失 hash、hash 链断裂都会继续更新。`reference/polymarket-runtime/lua/apply_price_change_batch.lua:202-251`
- 增量把 hash 写到 top 的 `last_event_hash`，但 validator 的 `local_book_hash` 只读取 meta/top 的 `last_hash`；因此经过增量后，validator 比较的仍可能是旧 snapshot hash。`reference/polymarket-runtime/lua/apply_price_change_batch.lua:299-317`；`reference/polymarket-runtime/src/polymarket_runtime/orderbook_validator.py:88-95`
- validator 虽计算 `hash_match`，状态分支只看 top/depth/timestamp；深度完全一致时，即使 hash 不同也仍是 `EXACT`。旧文档也明确写明 hash 仅作诊断。`reference/polymarket-runtime/src/polymarket_runtime/orderbook_validator.py:375-418`；`reference/polymarket-runtime/docs/orderbook-validation.md:102-109`；`reference/polymarket-runtime/docs/orderbook-validation.md:172-178`

因此不存在“hash 校验失败后 mark dirty、阻断信号、REST resnapshot 或重订阅”的分支；hash mismatch 本身甚至不会进入 validation alert stream，因为该 stream 只接收 failure status / race-inconclusive，而 hash 不决定 status。`reference/polymarket-runtime/src/polymarket_runtime/orderbook_validator.py:36-52`；`reference/polymarket-runtime/src/polymarket_runtime/orderbook_validator.py:215-220`；`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:1069-1083`

## 3. 序列完整性、断线恢复与 snapshot/delta 对齐

结论：没有上游 sequence continuity；现有 `ingest_seq` 是 Redis 本地到达顺序，不能证明没有漏包。

- `price_change` 的 Lua 参数包含 condition、asset、timestamp、价格、size、top、hash，但不含上游 sequence；Redis 自己对 condition sequence key 执行 `INCR`。`reference/polymarket-runtime/src/polymarket_runtime/redis/args.py:48-82`；`reference/polymarket-runtime/lua/apply_price_change_batch.lua:190-200`
- snapshot 同样只递增本地 sequence；重复增量在判定 `DUPLICATE` 之前已经递增 sequence，所以该计数既不是“有效状态版本数”，也不是 source sequence。`reference/polymarket-runtime/lua/replace_book_snapshot.lua:132-167`；`reference/polymarket-runtime/lua/apply_price_change_batch.lua:194-251`
- 旧代码唯一的顺序保护是 `incoming_engine_ts < last_engine_ts` 时拒绝整条增量；相同毫秒按到达顺序接受。真实回放中同 market 重复 engine timestamp 有 87,137 个毫秒，单 market 单毫秒最多 58 个事件，timestamp 本身不足以证明连续性。`reference/polymarket-runtime/lua/apply_price_change_batch.lua:130-191`；`reference/polymarket-runtime/docs/shanghai-replay.md:23-27`
- `STALE` 返回不会设置 dirty、触发 REST fetch 或重订阅，只是无副作用返回。`reference/polymarket-runtime/lua/apply_price_change_batch.lua:190-192`

启动时，runner 先 discovery + REST reconcile，完成后才建立 WS；正常模式随后请求 `initial_dump=true`。这能提供两个基线来源，但代码没有 buffer、subscription version、snapshot watermark 或原子 handoff 来证明 REST snapshot 与后续 WS delta 对齐。`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:583-620`；`reference/polymarket-runtime/src/polymarket_runtime/reconciler.py:76-104`

snapshot Lua 不检查 snapshot timestamp 是否早于当前 top，直接 `DEL` 并重建。因此只要较旧 `book` 在较新增量之后被处理，代码允许旧 snapshot 回滚较新状态；本审计没有证据证明上游实际发生过该乱序，只能确认本地没有防护。`reference/polymarket-runtime/lua/replace_book_snapshot.lua:34-41`；`reference/polymarket-runtime/lua/replace_book_snapshot.lua:83-165`

断线后 outer loop 指数退避重连；若 discovery interval 尚未到期，它复用 cached mappings、不做 REST reconcile，恢复依赖新连接的 `initial_dump=true`。若 interval 已到期才重新全量 reconcile。`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:571-592`；`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:611-620`；`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:1030-1037`

在线新增 mapping 的顺序也是“先 REST reconcile，再发送 subscribe/initial_dump”，仍没有 snapshot/delta 对齐屏障。`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:667-699`

## 4. `--validate-orderbooks` 定期校验

### 比对方式

validator 批量调用 CLOB `/books`，再通过 Redis transaction pipeline 读取每个 asset 的 bids ZSET、asks ZSET、两个 size hash、stored top 和 meta；REST/local 都缩放为整数 price/size map 后逐价位比较，并分别比较 depth-derived top 与 stored top。`reference/polymarket-runtime/src/polymarket_runtime/orderbook_validator.py:264-338`；`reference/polymarket-runtime/src/polymarket_runtime/orderbook_validator.py:341-418`

top 价格不同会按 5 秒 timestamp 阈值分成 `STALE` 或 `DRIFT`；top 价格相同但 size/depth 不同只是 `TOP_MATCH_DEPTH_DIFF` warning；hash 不影响状态。`reference/polymarket-runtime/src/polymarket_runtime/orderbook_validator.py:30-52`；`reference/polymarket-runtime/src/polymarket_runtime/orderbook_validator.py:375-418`

默认最多做 5 次尝试（初次 + 4 retry，每次间隔 250 ms）。合并时只要任一次是 `EXACT`，最终就采用该 `EXACT`；其次只要任一次 top-match warning 就采用 warning。因此短暂 drift 可能在同一轮 retry 合并中被降级或消失。`reference/polymarket-runtime/src/polymarket_runtime/orderbook_validator.py:30-33`；`reference/polymarket-runtime/src/polymarket_runtime/orderbook_validator.py:244-262`；`reference/polymarket-runtime/src/polymarket_runtime/orderbook_validator.py:592-644`

### 30 秒 / 120 秒窗口

校验是 opt-in；CLI 默认 30 秒。validation loop 先 sleep 一个完整 interval，再执行首轮，因此在两次 poll 之间产生又自行消失的漂移不会留下记录，最坏发现时间至少接近一个 poll interval，再加 REST、Redis 读取和 retry 时间。`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:756-769`；`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:999-1001`；`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:1097-1099`

旧 README 给 daily-temperature 的运行示例使用 120 秒；该模式的瞬态不可见窗口相应扩大到接近 120 秒。`reference/polymarket-runtime/README.md:43-49`

### 发现漂移后的动作

没有自动修复。runtime 只覆盖一个带 TTL 的 health hash，并把 hard failure / race-inconclusive 追加到约 1,000 条的 alert stream；validator 文档明确它不会重写 Redis。`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:1069-1083`；`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:561-579`；`reference/polymarket-runtime/docs/orderbook-validation.md:5-10`

在线 discovery loop 只对 `new_mappings` 调用 reconcile，不会因为已有 mapping 的 validation drift 主动重抓 snapshot；已有市场只能等待未来 WS `book`、一次恰好发生的全量 outer-loop reconcile，或人工介入。`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:667-699`；`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:756-774`

## 5. Redis 数据结构与写放大

每个 asset 被拆成 bids/asks 两个 ZSET、bid/ask size 两个 HASH、top HASH、meta HASH；condition 另有 condition、arb、ingest sequence 等 key。`reference/polymarket-runtime/src/polymarket_runtime/redis/schema.py:22-77`

| 更新 | Redis 网络调用与持久 key 写入 | 写放大结论 |
|---|---|---|
| `book` / REST snapshot | Python 发一次 `EVALSHA`。脚本的 key list 固定为 7 个：四个 depth key、top、meta、ingest sequence。`reference/polymarket-runtime/src/polymarket_runtime/redis/schema.py:79-89`；`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:198-215` | 每次先删除全部四个 depth key，再对每个非零价位分别 `ZADD + HSET`，最后写 seq/top/meta；若总价位数为 N，depth 写操作是 `2N`，所以是全量线性重写。`reference/polymarket-runtime/lua/replace_book_snapshot.lua:83-108`；`reference/polymarket-runtime/lua/replace_book_snapshot.lua:132-165` |
| 普通单 asset、单 side `price_change`，无 signal | Python 发一次 `EVALSHA`；基础上写 5 个持久 key：一个 side ZSET、对应 size HASH、asset top、condition seq、condition arb。`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:217-237`；`reference/polymarket-runtime/lua/apply_price_change_batch.lua:194-245`；`reference/polymarket-runtime/lua/apply_price_change_batch.lua:299-361` | 每条 change 至少两个 depth 写操作；事件 top 跨过旧价位时，还会扫描并批量 `ZREM/HDEL` 被跨越价位。一个消息影响两 asset、各一个 side 时，基础持久 key 数是 8：四个 depth、两个 top、seq、arb。`reference/polymarket-runtime/lua/apply_price_change_batch.lua:100-122`；`reference/polymarket-runtime/lua/apply_price_change_batch.lua:230-267` |
| 重复 `price_change` | 即使全部 change 被判 duplicate，脚本已经写 seq，并对 arb 做 duplicate counter；至少写 2 个持久 key，之后才返回 `DUPLICATE`。`reference/polymarket-runtime/lua/apply_price_change_batch.lua:194-251` | 重复消息不改 book，但仍产生本地版本与计数写放大。`reference/polymarket-runtime/lua/apply_price_change_batch.lua:194-251` |
| `price_change` 触发 START / END | 在上述基础 key 外，START 再写 opportunity HASH、signal STREAM 并 Pub/Sub；END 还写 closed STREAM、TTL 和关闭状态。`reference/polymarket-runtime/lua/apply_price_change_batch.lua:390-475`；`reference/polymarket-runtime/lua/apply_price_change_batch.lua:479-600` | signal 判断与写入保持在一次 Lua 内，但一次行情更新可能扩展为多个 hash/stream/TTL/publish 操作。`reference/polymarket-runtime/lua/apply_price_change_batch.lua:367-387`；`reference/polymarket-runtime/lua/apply_price_change_batch.lua:390-600` |
| `tick_size_change` | 两次 `HSET`，写 asset meta 与 condition，共 2 个持久 key。`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:282-301` | 小但非原子，且不推进 sequence。`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:282-301` |
| `best_bid_ask` | 无 open opportunity 时，最多先做两个 size `HGET`、一次 top `HSET`、一次 arb `HGET`，基础只写 1 个 top key，但可能有 4 次顺序 Redis 调用；有 open opportunity 时再读取两个 top 并写 opportunity/arb/streams。`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:303-379`；`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:381-450` | 它不是单 Lua 原子更新；网络 RTT 放大比写 key 数更突出。`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:303-350` |

没有预物化 full-book JSON。读取完整 book 必须对两个 ZSET 做全范围读取并读取 size hashes，复杂度和返回数据量仍随 depth 增长；stored top 则可单独读取。`reference/polymarket-runtime/src/polymarket_runtime/orderbook_validator.py:300-338`；`reference/polymarket-runtime/src/polymarket_runtime/redis/schema.py:52-61`

## 6. 从 WS 到信号判断的跳数与延迟

### 跳数

以“frame 已到本机 WS socket”为起点：

1. reader coroutine 将 frame 放入 `read_queue`；主循环去重后再放入 `frame_queue`；process loop 用 `asyncio.to_thread` 调用 ingestor。这是同一个 Python 进程内的两个 queue 传递和一次线程调度，不是网络/进程 hop。`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:776-846`；`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:948-1029`
2. ingestor 调用 RedisStore，steady state 用一次 `EVALSHA` 把整个 `price_change` 送到 Redis。这是到信号判断完成前唯一额外的进程/网络边界：Python ingest process → Redis process，一次 Redis request/response RTT；首次懒加载或 `NOSCRIPT` 恢复还会增加 `SCRIPT LOAD` 往返。`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:221-241`；`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:116-134`；`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:217-237`
3. depth 更新、top 计算、Yes/No sum 判断、signal stream 写入和 Pub/Sub 都在同一个 Lua 执行内完成；信号判断本身不再经过独立 strategy process。`reference/polymarket-runtime/lua/apply_price_change_batch.lua:320-387`；`reference/polymarket-runtime/lua/apply_price_change_batch.lua:390-475`

因此，steady-state post-receive 到判断完成涉及 **2 个进程（Python + Redis）、1 个进程间网络 RTT、2 个进程内 queue 传递、1 次线程调度**。若把交易所到本机也计入端到端，则再加 1 条 WS 网络腿；若还要让独立 notifier 看见信号，则 Redis Pub/Sub/Stream 到 `signal_consumer` 又增加 1 个进程和 1 条 Redis 网络腿。`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:116-134`；`reference/polymarket-runtime/src/polymarket_runtime/signal_consumer.py:323-363`

### 延迟量级

- 上海回放实测的是 `engine_ts_ms → recv_ts_ms`：p50 46 ms、p95 122 ms、p99 591 ms；这不是 post-receive 信号处理耗时。`reference/polymarket-runtime/docs/shanghai-replay.md:18-27`
- Lua 记录 `redis_commit_us`，signal payload 同时带 `recv_ts_ms`，理论上可计算 `redis_commit_us / 1000 - recv_ts_ms`；但仓库中没有这项分布或样本，所以实际 post-receive p50/p95 无法验证。`reference/polymarket-runtime/lua/apply_price_change_batch.lua:51-54`；`reference/polymarket-runtime/lua/apply_price_change_batch.lua:367-387`
- 在 README 所描述的 localhost Redis、无 queue 积压条件下，结构量级是“进程内调度 + 一次本机 Redis RTT + 一次 Lua”，可估为毫秒级；这是架构估计，不是本仓库实测。`reference/polymarket-runtime/README.md:24-33`；`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:126-134`
- 代码没有把该估计变成严格 SLO：queue put 超时允许到 5 秒、frame processing 超时允许到 15 秒，Redis socket timeout 默认 5 秒；积压/故障时会进入秒级后才失败重连。`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:77-84`；`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:832-864`；`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:948-961`；`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:33-35`

## 7. 旧设计笔记未决问题复核

`redis-orderbook-notes.md` 的“Redis 设计开放问题”和“后续讨论清单”共 10 项，本次逐项复核如下。`reference/polymarket-kb/summaries/redis-orderbook-notes.md:24-38`

| 旧问题 | 状态 | 代码审计结论 |
|---|---|---|
| full snapshot 输出是否 O(1) | 部分解决 | 实现把 top 与 full depth 分开，top 可单 key 读；完整 book 仍需全范围 ZSET + size hash 读取，仍是 O(depth)。`reference/polymarket-runtime/src/polymarket_runtime/redis/schema.py:52-61`；`reference/polymarket-runtime/src/polymarket_runtime/orderbook_validator.py:300-338` |
| 是否预物化 JSON、如何权衡写放大 | 选择已做，量化未做 | 没有 JSON snapshot，采用 ZSET + size HASH；snapshot 做全量重写、delta 做逐档写，但没有基准数据量化 CPU/内存/RTT。`reference/polymarket-runtime/lua/replace_book_snapshot.lua:83-108`；`reference/polymarket-runtime/lua/apply_price_change_batch.lua:202-267` |
| Sorted Set 的 top 与 full scan 取舍 | 已落实 | depth 用 ZSET，stored top 用独立 HASH；信号明确采用 event top，不从 ZSET endpoint 触发。`reference/polymarket-runtime/src/polymarket_runtime/redis/schema.py:52-61`；`reference/polymarket-runtime/lua/apply_price_change_batch.lua:1-5` |
| Streams retention、consumer group、replay 点、长期边界 | 仍未解决（仅 signal 局部实现） | 只定义 signal/closed streams；consumer 用 `XREAD` 和可选 last-id，没有 consumer group，raw market-data event 没有 stream/replay log。`reference/polymarket-runtime/src/polymarket_runtime/redis/schema.py:73-76`；`reference/polymarket-runtime/src/polymarket_runtime/signal_consumer.py:337-363` |
| hash 是否足够、REST reconciliation、异常重订阅 | 仍未解决 | hash 不决定通过/失败；REST validator 只诊断；validation drift 不触发重订阅或 reconcile。`reference/polymarket-runtime/src/polymarket_runtime/orderbook_validator.py:375-418`；`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:756-774` |
| 四阶段延迟预算 | 仍未解决 | 代码记录 engine/receive/Redis commit 并设故障 timeout，但没有 ingest、Redis、strategy、gateway 四段的目标预算或验收阈值。`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:100-143`；`reference/polymarket-runtime/lua/apply_price_change_batch.lua:367-387`；`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:77-84` |
| 跨 region 多活与复制 | 仍未解决 | RuntimeConfig 只有一个 `PM_REDIS_URL`；旧 README 预期 Redis 只在 localhost，没有 region/replication 协调路径。`reference/polymarket-runtime/src/polymarket_runtime/config.py:26-49`；`reference/polymarket-runtime/README.md:24-33` |
| 每 tick 全量、增量或混合存储 | 部分实现但未形成可重放策略 | Redis 只保留当前 full-depth 状态，WS 用 snapshot + delta 更新；长期文件只保留稀疏的每秒 best-ask OHLC，不保留每 tick raw/full event。`reference/polymarket-runtime/src/polymarket_runtime/ohlc.py:1-18`；`reference/polymarket-runtime/src/polymarket_runtime/ohlc.py:109-216`；`reference/polymarket-runtime/src/polymarket_runtime/ohlc.py:249-266` |
| 专门 warm discovery 进程 | 功能已做，独立进程未做 | 同一个 realtime process 内每个 discovery interval 找新 mapping、先 reconcile 再增量订阅；默认 discovery interval 是 60 秒。`reference/polymarket-runtime/src/polymarket_runtime/config.py:9-14`；`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:667-699` |
| 长期存储优先级 | 仍未解决 | 已落地的长期文件只有 best-ask OHLC；Redis streams 只有 signal/closed/validation 等派生记录，未形成 raw events、normalized levels、trades、orders、strategy decisions 的统一保留策略。`reference/polymarket-runtime/src/polymarket_runtime/ohlc.py:1-18`；`reference/polymarket-runtime/src/polymarket_runtime/redis/schema.py:73-76`；`reference/polymarket-runtime/src/polymarket_runtime/orderbook_validator.py:30-33` |

## 8. 新架构必须规避的缺陷 → 新任务映射

| ID | 旧实现缺陷与证据 | 建议任务 | 建议验收点 |
|---|---|---|---|
| D01 | hash 只保存/去重，validator 甚至可能拿旧 snapshot hash 与当前 REST hash 比较，且 hash 不决定状态。`reference/polymarket-runtime/lua/apply_price_change_batch.lua:202-251`；`reference/polymarket-runtime/src/polymarket_runtime/orderbook_validator.py:88-95`；`reference/polymarket-runtime/src/polymarket_runtime/orderbook_validator.py:375-418` | T1.3 | 对 snapshot 和每次增量定义可复现 hash 校验；不匹配立即进入 dirty，记录 expected/actual/reason，禁止继续宣称 synced。 |
| D02 | 只有本地 Redis `INCR`，没有 source gap 检测；duplicate 也会消耗本地 seq。`reference/polymarket-runtime/lua/apply_price_change_batch.lua:190-251` | T1.3 + T2.2 | 明确定义 source continuity 能力；有 source seq 时严格查 gap，无 source seq 时用 hash/snapshot epoch 建立等价 fail-closed 规则，并测试漏帧/重复/同毫秒乱序。 |
| D03 | snapshot 不比较 timestamp/version，会无条件删除并重建，代码允许旧 snapshot 回滚新 delta。`reference/polymarket-runtime/lua/replace_book_snapshot.lua:34-41`；`reference/polymarket-runtime/lua/replace_book_snapshot.lua:83-165` | T1.3 + T2.3 | snapshot 必须带 epoch/watermark；只允许在明确 rebase 状态替换，buffer/replay 边界内 delta，并测试 snapshot 晚到。 |
| D04 | 重连可能跳过 REST reconcile，仅依赖 `initial_dump`，且没有订阅确认、恢复窗口或恢复完成标志。`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:571-620`；`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:1030-1037` | T2.2 + T2.3 | 每次断线立即让相关 books dirty；重建订阅后完成受控 resnapshot/replay 才恢复 healthy，期间不得对外发布可交易状态。 |
| D05 | 30/120 秒 polling 会漏掉间隔内自愈漂移，retry 合并又优先采用任一次 `EXACT`。`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:756-769`；`reference/polymarket-runtime/src/polymarket_runtime/orderbook_validator.py:592-644`；`reference/polymarket-runtime/README.md:43-49` | T2.3 | 增加事件驱动 consistency fault 记录；polling 只作补充，validation history 不得被单次 exact 覆盖，保留首次/持续/恢复时间。 |
| D06 | validator 只写 health/alert，不触发修复；已有 mapping 的 discovery loop 也不因 drift reconcile。`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:667-699`；`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:756-774`；`reference/polymarket-runtime/docs/orderbook-validation.md:5-10` | T2.3 | DRIFT/STALE/MISSING_LOCAL 达阈值后自动 resnapshot，有限重试；失败保持 dirty 并升级告警，成功必须重新 hash 验证。 |
| D07 | event top、stored top 与 ZSET depth 可分叉；`best_bid_ask` 只写 top 却标 `synced`。`reference/polymarket-runtime/lua/apply_price_change_batch.lua:1-5`；`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:303-348` | T1.4 + T3.1 | 暴露带一致性状态的原子 read view；策略明确选择 top-only 或 full-depth 能力，禁止把未验证 depth 的 top 标成 full mirror synced。 |
| D08 | mapping miss、未知事件、`new_market` / `last_trade_price` 被静默跳过，没有 dead-letter、错误预算或恢复触发。`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:202-291` | T2.2 | 每类事件有显式 disposition；mapping miss/parse/unsupported 进入结构化计数与采样日志，影响 orderbook 的未知事件必须 dirty/resync。 |
| D09 | snapshot 对 depth 做线性全量重写；普通 delta 虽为一个 Redis RTT，内部仍写多个 depth/top/seq/arb key，`best_bid_ask` 又产生多次顺序 RTT。`reference/polymarket-runtime/lua/replace_book_snapshot.lua:83-165`；`reference/polymarket-runtime/lua/apply_price_change_batch.lua:194-361`；`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:303-379` | T1.4 + T2.2 | hot path 在进程内完成 mirror 与 signal snapshot；Redis/外部存储移出判定关键路径，并用 benchmark 限制每事件 allocation、写入与尾延迟。 |
| D10 | signal Lua 不受 hash/dirty gate 控制，只检查 top/size 的局部状态；不完整 mirror 仍可能参与判断。`reference/polymarket-runtime/lua/apply_price_change_batch.lua:320-365`；`reference/polymarket-runtime/lua/apply_price_change_batch.lua:390-475` | T3.1 + T1.3 | 任何交易信号必须携带 book version/hash/health；dirty、恢复中、缺 size、跨 asset 非同一一致视图时 fail closed。 |
| D11 | post-receive 延迟没有实测 SLO，queue/processing/Redis timeout 允许秒级后才失败。`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:77-84`；`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:832-864`；`reference/polymarket-runtime/src/polymarket_runtime/redis/store.py:33-35` | T2.2 + T3.1 | 分段记录 socket-receive、decode、apply、signal-ready、consumer-ready；定义 p50/p95/p99 与 backlog 上限，超限时丢弃策略必须显式且触发 dirty。 |
| D12 | 没有 raw market-event stream、consumer group 或可靠 replay point，断线/进程崩溃后无法从本地日志证明重放连续。`reference/polymarket-runtime/src/polymarket_runtime/redis/schema.py:73-76`；`reference/polymarket-runtime/src/polymarket_runtime/signal_consumer.py:337-363` | T2.3 | 定义 raw/normalized 事件留存和 replay checkpoint；用录制流量验证 crash recovery、重复消费幂等和 snapshot + replay 收敛。 |
