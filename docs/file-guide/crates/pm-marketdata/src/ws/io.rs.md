# `crates/pm-marketdata/src/ws/io.rs`

源码：[io.rs](../../../../../../crates/pm-marketdata/src/ws/io.rs)，基线 `c676e9e`。

## 职责与关联

为纯协议状态机提供可注入 transport、非阻塞 recording 和 latency sink，驱动建连、初始/动态订阅、心跳、入站存活期限、quiet-batch finalize、退避与退出。生产网络仅由 `TungsteniteTransport` 执行；`tests/ws_client.rs` 使用内存 transport 验证。`MarketWsClient::new` 不联网，`run` 才开始驱动。

接收 JSON 的顺序为 ingress guard → 单调锚定接收时间 → decode → raw acceptance/receipt → protocol/book 与 causal journal acceptance → publication intent/latency/resync hook。guard 覆盖整个接收窗口，防止 publisher 在 raw 已接收但 book/journal 未完成时发布貌似完整的证明。控制 PING/PONG 不进入 raw market recording；它们只更新存活并产生控制 disposition，需要应答时由本文件发送。不是把所有控制事件当 book 变更。

## 主要类型与约束

- `RecordingHook` 为非阻塞生产者接口；默认 receipt=None、ingress=noop。`RecordingHookError` 区分队满与 writer 关闭。`AsyncJsonlRecorder` 的克隆共享 raw id mutex、sender 和 status。
- raw v1 JSONL payload 保持原 schema；`.index.jsonl` sidecar 保存 schema/run/raw_record_id/gap_epoch/segment/line/raw_sha1。SHA-1 校验 raw 编码行（不含换行）；底层 `RecordingFileWriter` 为 epoch report 维护文件 SHA-256，两者不可混淆。
- 分段默认 256 MiB；segment zero 使用基础文件名，后继 `.000001` 等连续编号；超大单行不拆。append 路径拒绝非换行结束的旧 JSONL 与重复 run_id；epoch 路径 exclusive-create，不收编已有未哈希前缀。
- `LatencyObservation` 分开 exchange age 与本地 decode/apply/publication intent 时差；exchange 时间只是观测，不能触发断连，也不代表 Redis 已完成写入。
- `WsTransport` 返回 boxed Send future；receive=None 是 EOF，错误包装为 `TransportError`。`InboundMessage`/`OutboundMessage` 区分 text/binary/control/close，Other 只能入站。
- `MarketWsConfig` 默认 stable=60s、ping=10s、inbound=30s、operation=15s、close=1s、quiet-finalize=50ms。非零约束避免 timer panic；subscription level 只能 1–3。
- `WsCommand` 只有精确 discovery diff 与 Shutdown；`WsRunError` 是配置/订阅构造/book-set 错误，普通 transport 错误由重连循环吸收。命令关闭等价有意退出。
- `ReceiveClock` 以一次 system time 为 epoch 锚，之后累计 Instant，避免系统时钟跳变污染接收序列。连接 timer 使用 Tokio Instant；duration 使用进程 Instant，不应把测试虚拟时间与 exchange age 混用。

## 函数逐项说明

### recording 与文件路径

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `RecordingHook::try_record`（trait 声明） <!-- source-fn: try_record@52 --> | 52 | RecordingLine → Result () | 规定非阻塞接收一条已 decode 的记录；实现须用 QueueFull/WriterClosed 显式报告无法接收。 |
| `RecordingHook::try_record_with_receipt`（默认实现） <!-- source-fn: try_record_with_receipt@55 --> | 55 | line → Result Option receipt | 委托 try_record；成功返回 None，表示不支持 sidecar join key，不伪造持久化身份。 |
| `RecordingHook::begin_ingress`（默认实现） <!-- source-fn: begin_ingress@63 --> | 63 | self → RawIngressGuard | 返回 noop guard，使简单测试/noop sink 不需要维护真实证据窗口。 |
| `NoopRecordingHook::try_record` <!-- source-fn: try_record@73 --> | 73 | 忽略 line → Ok | 主动丢弃记录但不报告错误；不能据此得到 raw receipt 或证明。 |
| `AsyncJsonlRecorder::create` <!-- source-fn: create@111 --> | 111 | path/capacity → io Result(recorder,writer) | 使用默认 256 MiB 轮转限制；writer handle 要在全部 recorder clone drop 后 await，才可发现最终序列化/写盘/flush 错误。 |
| `AsyncJsonlRecorder::create_rotating` <!-- source-fn: create_rotating@123 --> | 123 | path/capacity/段大小 → io Result | 生成新的 evidence run id 后走显式 run 构造；创建身份失败也返回 I/O 错误。 |
| `AsyncJsonlRecorder::create_rotating_with_run_id` <!-- source-fn: create_rotating_with_run_id@133 --> | 133 | 路径/队列/段大小/run → io Result | 以 append 模式调用 open_rotating，允许续最高连续段，但同一 run 不可再次使用已有 sidecar 前缀。 |
| `AsyncJsonlRecorder::create_epoch` <!-- source-fn: create_epoch@151 --> | 151 | 同上 → io Result | 以 create_new 模式建立 epoch raw/index；已有路径被拒绝，保持 writer report 可覆盖全部文件字节。 |
| `AsyncJsonlRecorder::open_rotating` <!-- source-fn: open_rotating@167 --> | 167 | path/capacity/大小/run/create_new → io Result | 拒绝零容量/零大小/空 run；append 前检查 raw/index 换行边界及 run 未用，打开文件并统计既有行。后台 task 按队列写 raw，再写含 SHA-1 的 sidecar 才推进 persisted id；跨阈值先 finish 旧段并 flush index，关闭队列后 finish 两个文件；任何 writer 结果都会标 stopped，错误经 JoinHandle 内层结果返回。 |
| `AsyncJsonlRecorder::status` <!-- source-fn: status@280 --> | 280 | self → RawRecordingStatus | 克隆共享 checkpoint 句柄，不等待 writer 排空。 |
| `recording_segment_path` <!-- source-fn: recording_segment_path@285 --> | 285 | base/segment → io Result path | 0 返回基础路径，其他在文件名追加六位编号；非零段但没有文件名时 InvalidInput。 |
| `recording_index_path` <!-- source-fn: recording_index_path@300 --> | 300 | base → io Result path | 在文件名追加 .index.jsonl；不接受没有文件名的路径。 |
| `latest_recording_segment` <!-- source-fn: latest_recording_segment@312 --> | 312 | base → io Result(segment,path) | 顺次 metadata 探测，首个 NotFound 终止；其他文件系统错误返回，不跨越编号空洞搜集后续段。 |
| `recording_segment_line_count` <!-- source-fn: recording_segment_line_count@326 --> | 326 | path → io Result u64 | 用异步 BufReader 按换行计数，饱和累加；打开/读取失败返回错误，append 边界验证由调用方先做。 |
| `RecordingHook for AsyncJsonlRecorder::try_record` <!-- source-fn: try_record@342 --> | 342 | line → Result () | 复用 receipt 路径并丢弃 receipt，仍保留同样的排序与 gap 统计。 |
| `RecordingHook for AsyncJsonlRecorder::try_record_with_receipt` <!-- source-fn: try_record_with_receipt@346 --> | 346 | line → Result Option receipt | 持共享 mutex 跨 id 分配与 try_send，使 clone 的物理入队顺序与 raw id 一致；仅入队成功才提交新 id/accepted，失败推进 gap epoch 并区分 Full/Closed。返回 Some 代表 accepted 而非已 flush。 |
| `RecordingHook for AsyncJsonlRecorder::begin_ingress` <!-- source-fn: begin_ingress@375 --> | 375 | self → guard | 从共享 status 开始真实 ingress interval，guard drop 完成该窗口。 |

### 延迟、错误与 transport

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `LatencyObservation::exchange_to_receive_us` <!-- source-fn: exchange_to_receive_us@406 --> | 406 | self → Option i128 | 有 exchange ts 才返回有符号 receive−exchange；允许负值，不用于断连。 |
| `LatencyObservation::socket_to_decode_us` <!-- source-fn: socket_to_decode_us@413 --> | 413 | self → u64 | 对 decode−socket 作饱和差，异常逆序不下溢。 |
| `LatencyObservation::decode_to_apply_us` <!-- source-fn: decode_to_apply_us@420 --> | 420 | self → u64 | 饱和计算 apply−decode，衡量本地路由与 book apply。 |
| `LatencyObservation::apply_to_publish_intent_us` <!-- source-fn: apply_to_publish_intent_us@427 --> | 427 | self → u64 | 饱和计算 publication intent−apply，不是 Redis 网络延迟。 |
| `LatencyObserver::observe`（trait 声明） <!-- source-fn: observe@436 --> | 436 | observation → () | 只接受样本，没有控制连接的返回值；实现应保持轻量。 |
| `NoopLatencyObserver::observe` <!-- source-fn: observe@444 --> | 444 | 忽略 observation → () | 丢弃样本，不变更连接与账本。 |
| `TransportError::new` <!-- source-fn: new@486 --> | 486 | Into String → Self | 封装适配器无关错误文本，无 I/O。 |
| `Display for TransportError::fmt` <!-- source-fn: fmt@494 --> | 494 | formatter → fmt Result | 原样输出包装文本；日志处另行做限长和 URL 隐去。 |
| `bounded_diagnostic_text` <!-- source-fn: bounded_diagnostic_text@502 --> | 502 | 不可信文本 → String | 含 :// 时完全替换为 URL omitted 标记，否则最多 256 个字符，降低日志泄露/膨胀风险。 |
| `WsTransport::connect`（trait 声明） <!-- source-fn: connect@516 --> | 516 | &mut self/endpoint → future Result () | 定义建连边界与借用寿命，超时由 client 驱动而非 trait 强制。 |
| `WsTransport::send`（trait 声明） <!-- source-fn: send@522 --> | 522 | outbound → future Result () | 定义异步发送，不包含协议状态更新。 |
| `WsTransport::receive`（trait 声明） <!-- source-fn: receive@528 --> | 528 | self → future Result Option inbound | 等待一帧，None 表示流终止；client select 会取消未选中的 receive，适配器应避免丢失未消费消息。 |
| `TungsteniteTransport::new` <!-- source-fn: new@544 --> | 544 | 无 → Self | 创建 stream=None 的断开适配器。 |
| `WsTransport for TungsteniteTransport::connect` <!-- source-fn: connect@550 --> | 550 | endpoint → boxed future Result | connect_async 执行实际网络连接，成功替换 stream；失败转为 TransportError。 |
| `WsTransport for TungsteniteTransport::send` <!-- source-fn: send@563 --> | 563 | outbound → future Result | 未连接立即错误，否则把 text/ping/pong/close 映射到 tungstenite 消息并 await sink.send；底层失败包装返回。 |
| `WsTransport for TungsteniteTransport::receive` <!-- source-fn: receive@584 --> | 584 | self → future Result Option inbound | 从 stream.next 映射各帧，Close 记录限长原因，底层 Frame 转 Other；未连接/底层错误返回 Err，EOF 返回 None。 |

`impl Error for TransportError` 是无方法的标准错误标记 impl，无额外具名声明。

### 配置、时钟与 client

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `Default for MarketWsConfig::default` <!-- source-fn: default@643 --> | 643 | 无 → config | 建立上文默认时间与 subscription 设置，只保存 endpoint 字符串不连接。 |
| `MarketWsConfig::validate` <!-- source-fn: validate@659 --> | 659 | config → Result () | 拒绝空 endpoint、零 stable/ping/inbound/operation/close/quiet period 与非法 level；不验证网络可达性。 |
| `ReceiveClock::new` <!-- source-fn: new@739 --> | 739 | 无 → clock | 采样 Unix 微秒并记录 Instant；系统时间早于 epoch 用零，溢出用 u64::MAX。 |
| `ReceiveClock::monotonic_us` <!-- source-fn: monotonic_us@752 --> | 752 | self → u64 | 返回 origin elapsed 微秒，转换溢出饱和为最大值。 |
| `ReceiveClock::monotonic_duration` <!-- source-fn: monotonic_duration@760 --> | 760 | self → Duration | 返回进程时钟 elapsed，传给纯 backoff 状态机。 |
| `ReceiveClock::capture_receive` <!-- source-fn: capture_receive@764 --> | 764 | self → (mono_us,unix_us) | 只采一次单调偏移，用饱和加法产生同锚定 Unix 接收时间。 |
| `Debug for MarketWsClient::fmt` <!-- source-fn: fmt@798 --> | 798 | formatter → fmt Result | 展示 config/protocol/transport/recording/latency 与 hook enabled 状态，不展开 sender 内部；并不替 config endpoint 作脱敏。 |
| `MarketWsClient::new` <!-- source-fn: new@820 --> | 820 | transport/books/config/recording/observer → Result Self | 先校验 config，再创建 protocol 与 receive clock，hook 初始为空；不建连，非法配置直接返回。 |
| `MarketWsClient::with_resync_sender` <!-- source-fn: with_resync_sender@846 --> | 846 | sender → Self | 安装非阻塞 unbounded resync 出口；没有该 hook 时请求仍留在 protocol。 |
| `MarketWsClient::with_metrics` <!-- source-fn: with_metrics@853 --> | 853 | metrics → Self | 同时设置 protocol 与 client 的 metrics sink，使计数和 latency 使用同一 registry。 |
| `MarketWsClient::with_health_sender` <!-- source-fn: with_health_sender@861 --> | 861 | watch sender → Self | 先发送当前 health 再保存 sender；无 receiver 的发送失败被忽略，不终止 driver。 |
| `MarketWsClient::protocol` <!-- source-fn: protocol@872 --> | 872 | self → &protocol | 借用纯协议入口，便于读取状态/共享句柄。 |
| `MarketWsClient::protocol_mut` <!-- source-fn: protocol_mut@877 --> | 877 | self → &mut protocol | 暴露可变协议，可在运行前安装 journal/publisher 等。 |
| `MarketWsClient::into_parts` <!-- source-fn: into_parts@882 --> | 882 | 消费 client →四元组 | 返回 protocol、transport、recording、latency，供测试检查；不执行 shutdown 或自动 await writer。 |
| `MarketWsClient::run` <!-- source-fn: run@890 --> | 890 | 命令 receiver → async Result () | 无资产时仅等 diff/shutdown；有资产时以 operation timeout 建连、发送初始订阅并驱动 run_connected。网络失败先断代/dirty/导出 resync，再退避重试；成功订阅不清 backoff；NoSubscriptions/Shutdown 有意断开不计失败，配置/订阅/diff 错误向上传播。connect/send 阶段不直接 select 命令，退出由有限超时保证。 |
| `MarketWsClient::run_connected` <!-- source-fn: run_connected@1013 --> | 1013 | receiver → async Result ConnectedExit | 为已订阅连接设置入站期限，select 接收、命令、文本 PING、quiet finalize、一次 stable timer；坏流量不能续期限，发送失败/EOF/入站超时转 Disconnected。diff 先改内存再发 unsubscribe/subscribe，资产清空或命令结束 best-effort Close；静默 batch 定时器在 ingress guard 内 finalize 并导出 resync。 |
| `MarketWsClient::connection_generation` <!-- source-fn: connection_generation@1121 --> | 1121 | self → u64 | 从共享 connection snapshot 读代数，用于主连接日志归属。 |
| `MarketWsClient::log_connection_exit` <!-- source-fn: log_connection_exit@1128 --> | 1128 | 静态 cause → () | 输出 component/source/main role/generation 的 info 日志，不自行更新连接状态。 |
| `MarketWsClient::log_send_failure` <!-- source-fn: log_send_failure@1140 --> | 1140 | cause/error → () | 分类 initial_subscription/heartbeat/其他发送失败，脱敏限长 error；日志明确 main connection role。 |
| `MarketWsClient::send` <!-- source-fn: send@1158 --> | 1158 | outbound/cause → async Result () | Close 用 close_timeout，其他用 operation_timeout；非 Close 若已有入站 deadline 则取两者最早，防 stalled PING 拖延断连。返回底层错误或超时 TransportError，并记录具体 timeout 分类，不自行发送重试。 |
| `MarketWsClient::send_subscription_update` <!-- source-fn: send_subscription_update@1206 --> | 1206 | BookSetUpdate → async Result () | removed 非空先 unsubscribe、added 非空后 subscribe，各消息成功才增加动态成功计数；构造/发送失败立即返回，后续连接重建负责恢复一致性。 |
| `MarketWsClient::handle_inbound` <!-- source-fn: handle_inbound@1244 --> | 1244 | inbound → async Result bool | bool 表示应断开；text/control PING/PONG 续命并分派控制、PING 回对应 PONG，Close 退出。UTF-8 binary 计数后按 JSON 处理，非 UTF-8/Other 走全局 continuity barrier/resync、不续命；控制帧不经过 recording。 |
| `MarketWsClient::process_market_text` <!-- source-fn: process_market_text@1309 --> | 1309 | raw &str → () | guard 覆盖接收时间、raw 与 journal acceptance；任何语法有效 JSON 都更新 last_valid_inbound（不要求业务事件通过校验），尝试 raw recording 再带 receipt 路由。录制失败撤销 proof、记 metrics/log，但仍 apply；JSON 解析失败走全局保守 dirty；最后还原 apply 时间、flush resync 并向协议/metrics/observer 报 latency。 |
| `MarketWsClient::flush_resync_requests` <!-- source-fn: flush_resync_requests@1367 --> | 1367 | self → () | 有 sender 才 drain 去重队列；接收方关闭时计交付失败并日志，不把请求重新塞回，不修改 book/connection。 |
| `MarketWsClient::publish_connection_health` <!-- source-fn: publish_connection_health@1386 --> | 1386 | self → () | 向可选 watch sender 发送协议 health，忽略无接收者错误。 |
| `MarketWsClient::wait_for_retry` <!-- source-fn: wait_for_retry@1392 --> | 1392 | delay/receiver → async Result RetryWait | 固定 sleep 与命令并行等待，diff 在 ingress 内更新但不重设退避 timer；Shutdown/通道关闭提前返回，非法 diff 向上传播。 |
| `first_exchange_timestamp_us` <!-- source-fn: first_exchange_timestamp_us@1416 --> | 1416 | JSON → Option u64 | 数组只看首元素，否则看对象 timestamp 字符串，解析毫秒后 checked_mul(1000)；缺字段、数值类型、溢出均 None，不扫描后续事件。 |

## 阅读与验证提示

结合 `protocol.rs` 理解 generation 与 initial subscription success，不要把动态订阅计数当重新授权整条 session。结合 `book_set.rs` 和 `reference_evidence.rs` 区分 raw accepted、journal accepted、writer persisted 与 publisher fence；`RecordingFileWriter`/epoch 的报告属于 retention 层。

本文件无内嵌具名测试，相关测试在 `crates/pm-marketdata/tests/ws_client.rs`，可运行 `cargo test -p pm-marketdata --test ws_client`（本次文档未执行）。入站存活依据是 heartbeat 或语法有效 JSON，不是 exchange timestamp 新鲜，也不是深度已验证；这是当前实现边界，不应描述为严格业务健康探测。
