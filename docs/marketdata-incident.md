# MarketData 事故根因取证（T0.3）

## 结论

本次材料能够确证的 MarketData 根因是一个**本地自触发的 WebSocket 重连风暴**：
运行时把 `recv_ts_ms - event.timestamp` 的滚动平均值与 15 ms 阈值比较，一旦超限就主动
关闭全部 Market WS；但日志中 994 次候选选择的最优平均值从未低于 15 ms，最低仍为
25.03 ms。每次“成功订阅”又把退避重置为 1 秒，因此进程持续执行“候选采样 → 回放约
3,000 帧 → SLO 超限 → 主动断线 → 1 秒后重连”。首个完整循环见
`reference/logs/polymarket-realtime-june.log:1-10`，最低候选值仍触发同一循环见
`reference/logs/polymarket-realtime-june.log:136-140`；对应代码见
`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:400-555`、
`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:905-946`、
`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:963-1037`。

这与 executor 的 `outcome="error"` **不是同一个已证实根因**。完整 executor 导出中的
1,720 条 `recorded order execution attempt` 实际为 1,470 条 `posted`、250 条
`error`，不是“全部 error”；首次 `error` 后下一条又是 `posted`，见
`reference/logs/polymarket-executor.log:46-47`，7 月 23 日仍是相同的混合结果，见
`reference/logs/polymarket-executor.log:1764-1769`。代码只在下单客户端返回
`Err(OrderClientError)` 时写 `outcome=error`；具体错误文本只写入 Redis attempt
stream，journal 的 INFO 行没有输出它。`reference/polymarket-executor/src/executor.rs:91-121`；
`reference/polymarket-executor/src/record.rs:60-86`；
`reference/polymarket-executor/src/redis_io.rs:64-79`

下文的“确证”只表示现有日志或源码可以直接证明；无法把 6 月 2 日冻结决定、某一条行情
事件和某一条 CLOB 错误连成因果链的部分均列入 open questions。

## 事故时间线（UTC）

| 时间 | 已观测事实 | 证据 |
|---|---|---|
| 2026-06-02 05:20:26 | executor 以 `exec_enabled=true` 启动并成功预热 CLOB v2；05:27、05:29 两次重启后，于 05:38 停止。这个时间段没有 order-attempt 日志。 | `reference/logs/polymarket-executor.log:1-18` |
| 2026-06-03 04:18:32–04:21:43 | executor 再次以 live 模式启动，首条尝试为 `outcome="posted"`，延迟 109,329 µs。 | `reference/logs/polymarket-executor.log:19-22` |
| 2026-06-04 03:33:06 | 导出中的首条 `outcome="error"`，延迟 73,983 µs；03:54:58 下一条已恢复为 `posted`。所以从一开始就是间歇性混合结果，不是连续全错。 | `reference/logs/polymarket-executor.log:43-49` |
| 2026-06-04 07:47:18–07:47:31 | executor 的 Redis `XREAD` 收到 `unexpected end of file`，进程退出，systemd 5 秒后重启并再次以 `exec_enabled=true` 预热成功。这是 stream 连接故障，不是一条 order 的 `outcome=error`。 | `reference/logs/polymarket-executor.log:61-70` |
| 2026-06-04 18:23:59–18:24:06 | MarketData 日志从一个已经在运行的循环开始：三条候选平均 71.53–83.18 ms，选中 71.53 ms；订阅 7 个 asset，回放 3,003 帧；随后 health loop 因平均 38.48 ms ≥ 15 ms 主动关闭 WS，并声明 1 秒后重连。 | `reference/logs/polymarket-realtime-june.log:1-5` |
| 2026-06-04 18:24:13–18:25:17 | 相同模式连续重复；回放后 health 平均值一度达到 1,814.15 ms 和 841.25 ms，仍由本地构造的 `latency SLO violation` 触发关闭。 | `reference/logs/polymarket-realtime-june.log:6-30` |
| 2026-06-04 18:30:03–18:30:09 | 全文件中最低的候选最优平均值为 25.03 ms，仍高于 15 ms；回放 3,009 帧后再次主动断线并以 1 秒重试。 | `reference/logs/polymarket-realtime-june.log:136-140` |
| 2026-06-04 19:30:04 | 全文件中最低的 health-loop 失败平均值仍为 24.12 ms，样本数已经是 1,000，继续触发 15 ms 阈值。 | `reference/logs/polymarket-realtime-june.log:971-975` |
| 2026-06-04 20:00:51 | MarketData 导出覆盖的 18:23:59–23:59:53 窗口内，executor 唯一一条 order attempt 是 `posted`，不是 `error`。 | `reference/logs/polymarket-executor.log:87` |
| 2026-06-04 22:15:11 | 该 MarketData 导出中唯一不是 latency-SLO 的断线由 `reader_loop[1]` 的 `ConnectionClosedError` 触发；随后仍回到相同候选/回放/SLO 循环。 | `reference/logs/polymarket-realtime-june.log:3274-3289` |
| 2026-06-04 23:59:38–23:59:53 | 导出结束时问题仍存在：最优候选 34.17 ms，回放 3,006 帧，health 平均 1,729.18 ms，再次因 15 ms 阈值关闭并 1 秒重试。 | `reference/logs/polymarket-realtime-june.log:4996-5000` |
| 2026-06-10、2026-06-11 | executor 又两次因 Redis `XREAD unexpected end of file` 退出并被 systemd 重启；每次均重新以 `exec_enabled=true` 启动。 | `reference/logs/polymarket-executor.log:274-283`；`reference/logs/polymarket-executor.log:319-328` |
| 2026-07-23 08:05:34–10:06:01 | `error` 与 `posted` 仍交错出现；10:03 的 `error` 后 10:06 即为 `posted`。 | `reference/logs/polymarket-executor.log:1764-1769` |
| 2026-07-23 22:12:39–22:15:35 | service 被停止；紧接一个 boot marker 后又以 `exec_enabled=true` 启动并成功预热。 | `reference/logs/polymarket-executor.log:1778-1785` |

全量逐行计数补充：

- `polymarket-realtime-june.log` 的 5,000 行覆盖 18:23:59–23:59:53，共有
  994 次 candidate 选择、994 次订阅、994 次 replay、994 次断线；其中 993 次由
  latency-SLO health loop 触发，1 次由 reader 连接异常触发。994 次 replay 合计报告
  2,972,982 帧。证据范围：`reference/logs/polymarket-realtime-june.log:1-5000`。
- `polymarket-executor.log` 共有 1,720 条 attempt INFO：1,470 `posted`、250
  `error`。首条 attempt 在第 22 行，末条在第 1777 行；代表性的相邻
  `error → posted` 见 `reference/logs/polymarket-executor.log:46-47` 和
  `reference/logs/polymarket-executor.log:1768-1769`。

## MarketData 根因

### 1. 直接触发器：不可达的 SLO 被实现为 fatal reconnect

1. 候选连接和运行时 health 使用的“延迟”都是本机接收毫秒时间减事件内的
   `timestamp`，不是单独测得的 socket RTT。候选快速解析见
   `reference/polymarket-runtime/src/polymarket_runtime/realtime.py:132-143`；
   正式滚动窗口计算见
   `reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:100-143`。
2. 阈值、最少样本数、连续违规次数、候选数、采样目标和保留连接数均由环境变量控制。
   `reference/polymarket-runtime/src/polymarket_runtime/realtime.py:77-89`。日志直接暴露了
   当时的关键有效值：阈值 15 ms、失败检查时 1,000 个样本、每轮 3/3 候选；
   最优候选最低仍为 25.03 ms。`reference/logs/polymarket-realtime-june.log:136-140`；
   `reference/logs/polymarket-realtime-june.log:971-975`
3. health loop 并非只报告 SLO 失败；满足样本数和连续次数后它抛出
   `RuntimeError`。supervisor 收到异常后关闭全部 live WS，并塞入 sentinel 让主循环报
   “reader stopped”。所以绝大多数日志中的 `market ws reader stopped` 是本地主动关闭
   的后果，不能当作交易所先断线的证据。
   `reference/polymarket-runtime/src/polymarket_runtime/realtime.py:905-946`；
   `reference/polymarket-runtime/src/polymarket_runtime/realtime.py:963-1006`
4. outer loop 本来会指数退避，但每次连接完成并打印 subscribed 后立即执行
   `backoff = 1.0`；health 随后失败时，下一次永远又从 1 秒开始，无法形成 circuit
   breaker。`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:571-624`；
   `reference/polymarket-runtime/src/polymarket_runtime/realtime.py:1030-1037`。日志中的每次
   `retrying in 1.0s` 与此一致，例如
   `reference/logs/polymarket-realtime-june.log:4-10`。

因此，日志支持的根因不是“上游反复随机掉线”，而是**15 ms 目标与实际测量分布不相容，
同时 SLO 违规策略错误地采用了无冷却的强制重连**。真正的上游 reader 异常在这份导出中
只有一次，见 `reference/logs/polymarket-realtime-june.log:3279-3283`。

### 2. 放大器：probe replay 立即填满 health 窗口

每条候选连接在进入 live loop 前先收集帧并保存接收时间；连接器并发打开候选、按平均值
排序，然后把所有保留连接的 sampled frames 合并后按本地接收时间排序。
`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:400-448`；
`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:480-555`

这些 probe 帧随后在 `health_loop` 启动前同步送入正常 ingestor；日志通常每轮报告约
3,000 帧。`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:776-830`；
`reference/logs/polymarket-realtime-june.log:1-4`。ingestor 的延迟窗口恰好只保留最近
1,000 个样本，见
`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:16-17`、
`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:109-143`。因此 replay
能够在第一轮正式 health 检查之前把 `latency_sample_count` 填到 1,000；第一轮检查就具备
再次主动断线的全部条件。这解释了日志中“回放后数秒即 SLO 失败”的稳定模式，例如
`reference/logs/polymarket-realtime-june.log:131-140`。

每轮连接都会重新创建只在该轮内有效的 frame fingerprint 集合；它不能跨重连去重，也不
提供 source sequence、snapshot epoch 或 gap 证明。
`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:776-806`。现有材料能证明
这种风险路径存在，但没有 raw frames，不能进一步断言某一事件确实被重复应用、乱序应用或
丢失。

### 3. 恢复与交易安全边界不足

出现 candidate sampling 的代码路径只会在 `initial_dump=false` 且处于 `top_only` 或
`alert_only` 类模式时启用；断线后的 outer loop若 discovery interval 未到，会复用 cached
mappings，直接重新订阅而不做 REST reconcile。
`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:583-620`。该路径没有
`dirty/recovering → resnapshot/replay verified → healthy` 的恢复屏障。

更重要的是，probe replay 直接调用正常 `ingestor.handle_frame`，而
`best_bid_ask`/`price_change` 的 best-ask alert 评估没有检查连接 health、事件最大年龄或
恢复 epoch。`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:808-830`；
`reference/polymarket-runtime/src/polymarket_runtime/ws_ingestor.py:221-280`；
`reference/polymarket-runtime/src/polymarket_runtime/best_ask_alerts.py:217-318`。executor
也只检查事件类型、温度市场、角色和价格阈值，不检查 `engine_ts_ms`/`recv_ts_ms` 新鲜度或
MarketData health。`reference/polymarket-executor/src/alert.rs:57-68`；
`reference/polymarket-executor/src/executor.rs:41-94`

所以代码层面存在“恢复中或 stale replay 仍可进入交易信号路径”的机制；但 journal 没有
signal payload、health state 和 order attempt 的同一 correlation id，不能断言它实际导致了
哪一条订单错误。

### 4. 与 T0.4 D01–D12 的对应

| T0.4 缺陷 | 本事故中的地位 | 本次直接证据 |
|---|---|---|
| **D11**（延迟 SLO/积压边界不足） | **直接根因**：15 ms 被实现为 fatal reconnect，实际最优候选最低仍为 25.03 ms；probe replay 又立即填满 1,000 样本窗口。 | `reference/logs/polymarket-realtime-june.log:136-140`；`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:77-89`；`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:905-946` |
| **D04**（断线恢复无受控 resnapshot/恢复完成标志） | **直接放大器**：复用 cached mapping、特定模式不请求 initial dump，连接成功即重置退避，没有 recovery barrier。 | `reference/polymarket-runtime/src/polymarket_runtime/realtime.py:571-624`；`reference/polymarket-runtime/src/polymarket_runtime/realtime.py:1030-1037` |
| **D10**（交易信号无 book health gate） | **安全影响放大器，机制已证实但本次实际触发未证实**：replay 进入正常 alert 评估，runtime 与 executor 都没有 freshness/health gate。 | `reference/polymarket-runtime/src/polymarket_runtime/realtime.py:808-830`；`reference/polymarket-runtime/src/polymarket_runtime/best_ask_alerts.py:217-318`；`reference/polymarket-executor/src/alert.rs:57-68` |
| **D12**（无 raw event/replay checkpoint） | **取证阻断因素**：当前只有聚合日志，无法证明每轮约 3,000 帧中的 gap、重复和跨连接顺序。 | `reference/polymarket-runtime/src/polymarket_runtime/redis/schema.py:73-76`；`reference/polymarket-runtime/src/polymarket_runtime/signal_consumer.py:337-363` |

T0.4 的 D01–D03、D05–D09 暴露了真实的旧 orderbook 风险，但这两份 journal 没有 hash
mismatch、source-sequence gap、validator drift 或 snapshot 回滚记录，因此不能把它们提升
为这次重连事故的已证实起因。T0.4 清单原文见
`docs/legacy-orderbook-audit.md:127-142`。

## executor 持续出现 `outcome="error"` 的精确代码路径

### 日志语义先校正

`outcome="error"` 是**客户端调用返回 Rust `Err`**的分类，不等同于 MarketData error；
`outcome="posted"` 也只表示客户端返回了 `Ok(OrderResponse)`，并不保证
`response.success == true`。`AttemptRecord::posted` 对任何 `Ok` 都写 `posted`（live
模式），同时把真实 `order_success` 单独存入 Redis；只有 `Err` 才写 `error`。
`reference/polymarket-executor/src/record.rs:35-86`

因此 journal 中 1,470 条 `posted` 不能直接解释为 1,470 笔成功成交；同样，250 条
`error` 的远端原因也不能从 journal 的 INFO 行恢复。日志范围和相邻混合结果见
`reference/logs/polymarket-executor.log:22-47`、
`reference/logs/polymarket-executor.log:1764-1777`。

### 精确调用链

1. `main` 从环境与 CLI 生成配置；`exec_enabled=true` 时创建
   `LivePolymarketClient`，否则才走 dry-run。日志确实反复记录
   `exec_enabled=true`。`reference/polymarket-executor/src/main.rs:18-40`；
   `reference/logs/polymarket-executor.log:19-21`
2. `run_stream` 对 best-ask alert stream 做 `XREAD`，逐条调用 `handle_alert`。
   `reference/polymarket-executor/src/executor.rs:125-146`；
   `reference/polymarket-executor/src/redis_io.rs:32-46`
3. alert 通过 type/role/temperature/price 与 allowed-source 过滤后，代码先检查 budget，
   在 live 模式先占用 idempotency key，然后预留 budget，以 alert 的
   `best_ask_px_i` 构造 FAK buy request。`reference/polymarket-executor/src/alert.rs:57-75`；
   `reference/polymarket-executor/src/executor.rs:41-89`
4. `handle_alert` 调用 `self.client.place_order(request).await`。
   `reference/polymarket-executor/src/executor.rs:91-95`
5. live client 可能在以下阶段返回 `Err(OrderClientError)`：
   - token id 或 amount 解析/校验失败：
     `reference/polymarket-executor/src/polymarket_live.rs:164-184`；
   - order build、sign 或 HTTP `post_order` 失败：
     `reference/polymarket-executor/src/polymarket_live.rs:247-285`；
   - 首次错误若包含 `order_version_mismatch`，只重试一次；第二次失败写
     `failed to post Polymarket order after retry`。其他错误不重试，直接写
     `failed to post Polymarket order`：
     `reference/polymarket-executor/src/polymarket_live.rs:189-224`。
6. `handle_alert` 不对这个 `Err` 使用 `?`，而是把整个 `Result` 传给
   `AttemptRecord::posted`；其 `Err` 分支写
   `outcome=error`、`order_success=false`、`order_status=error` 和具体 `error` 字符串。
   `reference/polymarket-executor/src/executor.rs:94-108`；
   `reference/polymarket-executor/src/record.rs:60-86`
7. 完整 record 被 `XADD` 到 `pm:v1:stream:order_exec_attempts`；journal INFO 只打印
   stream id、condition id、asset id、outcome 和 latency，不打印 `error`、stage 或
   CLOB response。`reference/polymarket-executor/src/redis_io.rs:64-79`；
   `reference/polymarket-executor/src/executor.rs:109-121`
8. record 写入成功后 `handle_alert` 返回 `Ok(Some(stream_id))`，`run_stream` 继续下一条
   alert；因此一次下单 `Err` 不会终止 executor，后续不同 alert 可以持续产生新的
   `outcome=error`。`reference/polymarket-executor/src/executor.rs:109-146`

可压缩为：

```text
XREAD alert
  -> handle_alert / claim_once / reserve
  -> LivePolymarketClient::place_order
  -> parse | build | sign | post | one version-mismatch retry
  -> Err(OrderClientError)
  -> AttemptRecord::posted(..., Err)
  -> outcome="error" + error=<detail>
  -> Redis XADD
  -> journal 只打印 outcome/latency
  -> handle_alert 返回 Ok，继续下一条 alert
```

另一个重要副作用是 idempotency key 在调用 CLOB 之前就已 `SET NX EX`，默认 TTL 为
14 天；下单失败后没有释放该 key，因此同一 condition/asset 的后续 alert 会被
`duplicate_skipped`，而不是重试原失败请求。
`reference/polymarket-executor/src/config.rs:13-16`；
`reference/polymarket-executor/src/executor.rs:67-94`；
`reference/polymarket-executor/src/redis_io.rs:50-60`

### 两类问题是否同源

现有证据只支持“**不同故障域，因果关系未证实**”：

- MarketData 日志的错误文本由本地 health loop明确生成，并驱动 WS 主动关闭。
  `reference/polymarket-runtime/src/polymarket_runtime/realtime.py:920-946`
- executor 的 `outcome=error` 只由 order client 的 `Err` 分支生成。
  `reference/polymarket-executor/src/polymarket_live.rs:164-224`；
  `reference/polymarket-executor/src/record.rs:78-86`
- 两份日志直接重叠的 18:23:59–23:59:53 内只有一条 executor attempt，而且是
  `posted`。`reference/logs/polymarket-realtime-june.log:1-5000`；
  `reference/logs/polymarket-executor.log:87`

stale/replayed MarketData 理论上可能使 alert limit price 在真正下单时已不可成交，但要证明
这一链路必须取得 attempt stream 中的 `error`、`engine_ts_ms`、`recv_ts_ms`、
`rest_post_start_ts_us`，并与 raw market event/connection epoch 关联；当前材料没有这些
联合证据。

## 根因 → 新架构回归测试用例（供 T3.3）

共映射 **8 个**回归测试。测试名称是建议的稳定 ID；构造与断言均避免依赖真实网络。

| 测试 ID | 对应根因/缺陷 | 构造方法 | 必须断言 |
|---|---|---|---|
| `MD-SLO-01-unattainable-threshold-circuit-breaker` | RC-MD1 / D11：不可达阈值触发无冷却重连 | fake clock + fake WS 连续生成 1,000 个固定 30 ms 样本，阈值 15 ms；让连接多次“成功后 SLO 失败”。 | health 进入 `unhealthy_latency` 且交易 fail-closed；重连受 cooldown/circuit breaker 限制；未稳定运行满规定窗口前不得把 backoff 重置为 1 秒。 |
| `MD-PROBE-02-probe-samples-do-not-poison-live-window` | RC-MD1 / D11：probe replay 立即填满 health 窗口 | 三个候选各提供相同的 1,000 个 probe 事件，再 handoff 一个 live 连接。 | probe 与 live 指标分离；live `latency_sample_count` 在 handoff 时从 0 开始；probe replay 不得让第一轮 health check 立即触发 fatal reconnect。 |
| `MD-RECOVERY-03-disconnect-marks-dirty-until-verified-rebase` | RC-MD2 / D04：无恢复屏障 | healthy book 后丢一个 delta 并断线；重连时不给 initial snapshot，再提供带 watermark 的 snapshot + buffered deltas。 | 断线立即 `dirty/recovering`；缺 snapshot/watermark 时不得发布 tradable view；只有 snapshot/hash/continuity 验证并回放收敛后才回到 `healthy`。 |
| `MD-GATE-04-stale-or-unhealthy-event-cannot-signal` | RC-MD3 / D10：信号无 freshness/health gate | 在 `latency_slo_reconnect`/`recovering` 状态注入跨阈值事件，再在 healthy 状态注入同一价格的新鲜事件。 | 前者不产生交易 signal，并记录 `marketdata_unhealthy` 或 `stale_event`；后者只产生一次 signal，且携带 event age、book version/hash、connection epoch 和 health。 |
| `MD-REPLAY-05-multi-connection-replay-is-idempotent-and-ordered` | RC-MD2 / D04+D12：多候选 replay 无连续性证明 | 三条候选流含重复、同毫秒乱序、旧 epoch 帧和一个明确 gap；重连后再次提供部分相同帧。 | 每个规范事件最多应用一次；旧 epoch 被拒绝；gap 使 book dirty 并触发受控 resync；raw journal 能重建每帧的 receive/apply/drop 决策和最终确定状态。 |
| `EX-ERROR-06-stage-taxonomy-retry-and-idempotency` | RC-EX1：所有 client `Err` 汇总成同一 outcome，且失败前已 claim once | mock 分别在 token parse、build、sign、HTTP post 失败；另测 version mismatch 首次失败/二次成功与二次失败。 | attempt 含稳定的 `error_stage`、`error_code`、retry count 和 correlation id；只按政策重试；transient 失败不会无条件占用 14 天 idempotency；处理下一条 alert 的行为明确。 |
| `EX-RESULT-07-response-success-is-not-called-posted` | RC-EX2：`Ok(response)` 无论 `success` 都记 `posted` | mock 返回 `Ok(success=true)`、`Ok(success=false)`、`Err` 三种结果。 | 三种结果分别落为无歧义的 accepted/remote-rejected/client-error（或等价枚举）；journal 与持久 record 均能直接区分，不能只靠隐藏的 `order_success` 字段。 |
| `E2E-08-marketdata-rejection-and-execution-error-stay-distinct` | RC-MD3 + RC-EX1：两故障域可能被观察层混淆 | 同一测试先送入 unhealthy/stale crossing，再送入 healthy/fresh crossing并让 mock order client 返回错误。 | 第一条在 MarketData gate 截止且不调用 client；第二条确实调用 client并记录 execution-stage error；两条共享 trace id 但 root-cause category 不同，可直接证明或否定因果链。 |

## Open questions

1. **6 月 2 日冻结决定的原始证据是什么？** executor 导出证明当日曾以
   `exec_enabled=true` 三次启动后停止，但 MarketData 导出从 6 月 4 日 18:23 才开始；
   现有材料不能证明 15 ms 重连风暴在 6 月 2 日已经发生，也不能证明它就是当时口头所称
   的“MarketData 问题”。`reference/logs/polymarket-executor.log:1-18`；
   `reference/logs/polymarket-realtime-june.log:1-5`
2. **产生 realtime 日志的确切 unit、CLI 模式和环境配置是什么？** 日志能读出 15 ms、
   1,000 samples、3 candidates 和约 3,000 replay frames，但没有记录
   `source/top_only/alert_only/live_connections/consecutive` 等完整配置。配置读取点见
   `reference/polymarket-runtime/src/polymarket_runtime/realtime.py:77-89`、
   `reference/polymarket-runtime/src/polymarket_runtime/realtime.py:1086-1122`。
3. **250 条 executor error 的具体 CLOB 原因是什么？** 需要
   `pm:v1:stream:order_exec_attempts` 原始 entries；journal 没有 `error` 字段，无法区分
   token/amount、build、sign、HTTP、认证、余额、价格或流动性等原因。
   `reference/polymarket-executor/src/record.rs:78-86`；
   `reference/polymarket-executor/src/executor.rs:109-121`
4. **1,470 条 `posted` 中多少实际成功？** 当前代码对
   `Ok(success=false)` 也写 `posted`；需要 attempt stream 的 `order_success`、
   `order_status` 和 `raw_response` 才能回答。
   `reference/polymarket-executor/src/record.rs:60-76`
5. **MarketData churn 是否曾造成某条订单失败？** 唯一直接重叠的 attempt 是
   `posted`；要判断其他时段必须把 signal payload、MarketData connection epoch、
   engine/receive timestamp、CLOB post timestamp 和 error detail 做同一 trace 关联。
   `reference/logs/polymarket-executor.log:87`；
   `reference/logs/polymarket-realtime-june.log:1-5000`
6. **约 297 万 replay frames 是否实际产生过 gap、跨连接乱序、重复状态转换或 stale
   alert？** 当前只有 replay 数量，没有 raw frame、source sequence 或本地 replay
   checkpoint，不能确证。replay 与本轮去重实现见
   `reference/polymarket-runtime/src/polymarket_runtime/realtime.py:776-830`。
7. **谁或什么机制重新启用了 executor？** 日志反复显示
   `exec_enabled=true`，并在 7 月 23 日 22:12 停止后的 boot marker 之后又自动启动；需要
   systemd unit、当时的 env 及 `.bak` 变更记录才能解释与冻结决定的偏差。
   `reference/logs/polymarket-executor.log:1778-1785`
