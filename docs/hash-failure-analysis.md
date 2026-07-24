# T3.2a — hash 失败定性分析

## 结论

首要嫌疑 **T1.3 遗留问题第 1 条已被证实，但要更精确地表述**：
`price_change[].hash` 的确可以重建为官方完整 `OrderBookSummary` hash；错误在于当前代码
把它解释为“每个反序列化后的 `PriceChangeEvent` 应用后立即成立”。真实流里同一个
`market + timestamp + asset hash` 会跨连续多个 WebSocket event/frame 重复出现，hash
对应的是整组 change 的**末态**。当前代码在第一条中间态就校验，因此产生伪
`HashMismatch`。

在 25,000 行录制的确定性 T1.4 回放中：

- 33,994 次 hash 成功，893 次失败，失败率 2.56%；893/893 均已采集上下文，没有抽样。
- 最大机制是跨 event 的 batch-final hash：648 次纯 batch，加上 24 次
  batch + `last_trade_price` 联合作用，共 **672 次（75.25%）**。
- 第二个明确产品 bug 是 resync handoff 丢 delta：**125 次（14.00%）**可通过补回
  REST snapshot 之后、恢复期间被拒绝的 change 精确重建 expected hash。
- `last_trade_price` 元数据单独解释 74 次；连同与 batch 重叠的 24 次，共参与
  **98 次（10.97%）**。但“已经收到却被忽略的 `last_trade_price` 事件”并不是主因：
  只有 3 次失败发生在这种事件之后，且没有一次能由该先前事件单独精确解释。
- 录制中 **0 个 `tick_size_change`**，因此本数据集既没有支持也不能排除 tick 假设。
- 剩余 22 次中，12 次 expected hash 能在随后 REST 权威 snapshot 中逐字节验证；
  只有 10 次（1.12%）未被当前反事实集合解释。

因此不应删除 `price_change` hash 校验，也不应把 2.6% 当成只能长期依赖 resync 的正常
噪声。头两类占 89.25%，都可以通过正确的 batch 边界与 snapshot/delta handoff 在本地
修复。

## 数据与方法

输入：

- `data/recordings/smoke-20260724-crypto-hourly.jsonl`
- 25,000 个 JSONL v1 物理行、48 个资产
- 21,943 个 `price_change` event；每个 event 都有 2 个 change，分别属于二元市场的
  两个资产
- 成功校验按来源为：`price_change` 32,744、REST snapshot 1,064、WS book 186；
  893 次失败全部来自 `price_change`

一次性工具位于：

`crates/pm-orderbook/examples/analyze_hash_failures.rs`

复现命令：

```bash
cargo run --offline -q -p pm-orderbook \
  --example analyze_hash_failures -- \
  data/recordings/smoke-20260724-crypto-hourly.jsonl
```

工具做两遍扫描：

1. 第一遍索引 `last_trade_price`、tick、REST snapshot，以及每个资产的连续
   `price_change` 候选组。
2. 第二遍按资产分流，每个资产持有一个 T1.4 `OrderBookReplayer`。所有 snapshot、
   change、tick 与 ignored event 都通过 T1.4/T1.3 的公开入口应用，不复制产品状态机。
3. 每次 hash failure 保存物理行号、event/frame 形状、同帧资产数、距上一目标事件的
   间隔、ignored-event 上下文、expected/actual hash、top、level 数、tick 和
   `last_trade_price`。
4. 在产品代码之外，用 `generate_orderbook_summary_hash` 做反事实：完整应用同
   timestamp/hash 的后续 change、补回恢复期间被拒绝的 change、替换录制中实际出现过
   的 last-trade/tick 值，并与随后 REST 权威 snapshot 交叉核对。

工具还用独立构造的 summary 重算每次 failure 的 local actual hash；与
`DirtyReason::HashMismatch.actual` 的差异为 **0/893**，说明聚类不是由分析器的
level 顺序、decimal spelling 或 metadata 重建误差造成。

## 计数边界：线上 698 与确定性回放 893

任务卡记录的 live 指标是 25,653 success / 698 failure（2.65%）和 797 次 resync
success；同一文件按 T1.4 物理顺序回放得到 33,994 / 893（2.56%）以及 1,064 个
REST snapshot hash success。两者失败率接近，但绝对计数不能逐项对应。

原因不是抽样，而是 JSONL v1 没有保存 live apply 顺序：

- REST worker 在调用 `complete_resync` **之前**就把 `rest_book` 送入异步 recorder。
- 文件没有 resync attempt id、`begin_resync` epoch、snapshot 的 apply/reject
  disposition，也没有 book lock 与 WS apply 的先后关系。
- T1.4 明确定义“物理文件顺序权威”，并用 snapshot 自身 timestamp 开始重放 resync。
  因而它会把每个合法 REST 响应当成可安装 snapshot；live 中的
  `SnapshotRollback`、stale request 或并发顺序无法从 v1 还原。
- 工具的 raw T1.4 模式（`--raw-t1.4`）与用当前 book timestamp 做可见 epoch
  下界的模式都得到 893 次，后者观察到 0 个可见 rollback；这与 live 已记录过
  rollback 的事实本身就证明缺的是录制时的并发/apply 元数据。

所以本文的比例以**全部 893 次可确定复现的 mismatch**为分母；它覆盖完整录制而非对
698 次做抽样，但不能诚实地声称哪 698 条恰好对应 live counter。建议在 recording v2
补齐 apply/resync journal，见后文。

## 聚类结果

下表为互斥首要分类，合计 893：

| 模式 | 次数 | 占比 | 精确判据 |
|---|---:|---:|---|
| 跨 event batch 的末态 hash | 648 | 72.56% | 从失败前状态继续应用后续相同 `market + timestamp + hash` 的 event 后，官方 hash 精确等于 expected |
| resync handoff 丢失 change | 125 | 14.00% | 在 REST snapshot 上补回恢复期间被拒绝且晚于 snapshot 的 change，再应用当前 change 后精确等于 expected |
| last-trade 由随后 snapshot 揭示 | 72 | 8.06% | levels 完全不变，仅把 `last_trade_price` 换为约 0.1 秒后 REST 中的值即精确等于 expected |
| batch + last-trade 联合 | 24 | 2.69% | 同时完成 batch 并替换实际录制过的 last-trade 值才等于 expected |
| expected 等于随后 REST 权威状态 | 12 | 1.34% | 随后 REST snapshot 自带相同 hash，且本地重算通过；录制 change 仍不足以重建其 levels |
| 未解释的完整 summary 差异 | 9 | 1.01% | 上述反事实均不匹配 |
| 历史 last-trade 值匹配、时序不近 | 2 | 0.22% | 替换为较早 REST 中的值可匹配，但距失败约 8.8–9.0 秒，因果性较弱 |
| ignored BBA 后的剩余未知 | 1 | 0.11% | 与 ignored BBA 相关，但没有可证明的 hash 机制 |

组合口径：

- batch 校验时机：648 + 24 = **672/893（75.25%）**
- last-trade 参与：72 + 24 + 2 = **98/893（10.97%）**
- 完全未解释：9 + 1 = **10/893（1.12%）**

### Event/frame 形状

所有 893 次失败的形状都相同：

- 一个物理 WebSocket frame 中只有 1 个 `price_change` event；
- event 内有 2 个 change、2 个资产；
- 对单个 `OrderBook` 而言只有 1 个 matching change。

因此这里的“多 change batch”**不是**同一个 `price_changes[]` 中包含多个同资产 change：
整个录制中这种情况为 0。真正的 batch 横跨连续 event/frame，由相同 timestamp 和
相同 per-asset hash 关联。

672 次 batch failure 的组大小和时间跨度：

- event 数：2 个 532 次；3 个 43 次；4 个 41 次；5 个 30 次；其余为
  7–10 个 event。
- 从第一条中间态到可验证末态：p50 161 µs、p95 430 µs、最大 15.140 ms。

### 事件间隔

失败距该资产上一目标事件的本机接收间隔：

| 间隔 | 次数 | 占比 |
|---|---:|---:|
| `<1 ms` | 268 | 30.01% |
| `1–10 ms` | 98 | 10.97% |
| `10–100 ms` | 205 | 22.96% |
| `100 ms–1 s` | 198 | 22.17% |
| `>=1 s` | 119 | 13.33% |
| 无前序样本 | 5 | 0.56% |

间隔本身不是充分判据；更强的判据是 timestamp/hash 相同且应用整组后 SHA-1 精确相等。

## 头部模式与单条证据

### 1. 跨 event 的 batch-final hash：主因

录制行 220–221 是最小复现：

- 两行都是同一 market、timestamp `1784856988230`。
- 对资产
  `13980761799858418493495662681577206795005548212063571894825614861245416464350`，
  两行都携带 expected
  `170f0a5f567dee10c3538313d251e4107ae906e2`。
- 只应用行 220 后，local actual 是
  `6f875e9a7a6586a9f98abeae1cf5c3233c7f8a2b`；继续应用行 221 后，官方 summary
  hash 精确变为 expected。两个 event 的接收间隔只有 130 µs。

这说明 hash 是完整 summary hash，但边界是 timestamp/hash 关联的 change 组末尾，而
不是每个 Rust `PriceChangeEvent` 的末尾。

更复杂的行 9584–9586 包含 3 个同 timestamp/hash event；必须应用三条并使用随后
REST 行 9626 实际出现的 `last_trade_price=0.830` 才能重建 expected。这 24 次被单列为
batch + last-trade 联合作用。

### 2. Resync handoff 丢 delta：明确产品 bug

录制行 140 的失败可以从行 138–140 精确重建：

- REST 行 139 安装 snapshot timestamp `1784856987884`。
- 该 dirty/resync 周期中，行 138 的 change timestamp 是 `1784856987887`，但因为
  book 非 Synced 被拒绝。
- 当前实现允许行 139 的 snapshot 完成恢复，却不 buffer/replay 行 138。
- 行 140 应用后 expected 是
  `c601328a2d8e256ad5465e2e0cb5a4fed97be132`，local actual 是
  `33d11334421f37538841c4d51e8977726f2ccde6`。
- 在行 139 snapshot 上先补回行 138、再应用行 140，官方 hash 精确等于 expected。

125 次均通过同样的字节级判据；需补回的 event 数从 1 到 54 不等。问题不是 REST
snapshot 自身不可信，而是 `begin_resync` 只用旧 book timestamp 做下界，同时
Resyncing 期间拒绝 delta 又不保留更高的 observed timestamp。

### 3. `last_trade_price` metadata lag

录制行 240 提供最干净的证据：

- 资产
  `107770052970157419586437539083655250931396346912281072339521667497424828487487`
  的 local levels 与 REST 行 246 完全相同（bid/ask level diff 都是 0）。
- 行 240 校验时本地 `last_trade_price=0.160`；REST 行 246 在相同 book timestamp
  给出 `0.790`。
- 只替换该字段，local hash 从
  `fd46e95e1905215aaf0543dc32d628095ea22251` 精确变为 expected
  `0ebe99bfab3795930889bce8a5fde8e88ee92682`。

这类随后 REST 候选的绝对时间差 p50 约 101 ms、p95 约 111 ms。录制共包含 162 个被
显式忽略的 `last_trade_price` WS event，但只有 3/893 failure 在最近一次 verified
状态后见过这种 ignored event，且没有一条由该先前 event 单独解释。因此：

- “本地 last-trade metadata 没有随 server summary 更新”成立；
- “主要因为我们忽略了已经先到的 `last_trade_price` notification”不成立；
- 仅添加该 notification 的 setter 会改善一部分时序，但不足以修掉本录制的主类。

### 4. 权威 REST 状态显示增量不完整

行 5997 的 expected
`9fb94c5bc85443e50a547e31ec187912c140c88a` 与 REST 行 6008 的 hash 完全相同且
REST 本地重算通过；但即使应用同 timestamp/hash 的全部连续 change，仍与 REST 相差
3 个 bid level 和 4 个 ask level。该资产距上一事件约 49.6 秒。

此类共有 12 次。录制能证明 expected 是合法完整 summary hash，却不能证明缺 level
发生在 server delta 省略、订阅/snapshot handoff，还是 v1 未记录的 live apply 顺序；
在协议能力补齐前应继续 fail closed 并 resync。

## 三类指定假设的判定

| 假设 | 判定 | 证据 |
|---|---|---|
| 多 change batch 中间态 | **证实，且为主因** | 672 次；batch 跨 event/frame，不是同数组的多同资产 change；应用整组后 hash 精确匹配 |
| `last_trade_price` 未及时更新 | **部分证实** | 98 次涉及该字段；但先前 ignored notification 不是主路径，通常由随后 REST 才揭示 |
| tick 变更语义不一致 | **本录制不可判定** | `tick_size_change` 为 0，且所有 mismatch 的 tick 候选替换均不匹配 |

`best_bid_ask` 共忽略 1,468 次；163/893 failure 在最近一次 verified 后见过 BBA，但在
精确机制分类后只剩 1 条未知与之相关。官方 summary hash 不直接包含 BBA，所以相关性
不能提升为因果。

## 修复建议

本任务没有修改以下产品逻辑；建议由协调者分别开修复任务。

### P0：按真实 batch 边界校验

1. 不要在每个 `PriceChangeEvent` 后立即校验。
2. 按资产维护 pending group，key 至少包含
   `(market, timestamp, non-empty hash)`；同 key 的连续 change 全部应用到候选状态，
   只在 group closure 时计算一次完整 hash。
3. closure 可由该资产出现更新的 timestamp/hash、同 timestamp 的 full `book`、
   或有上限的短 timer 触发。当前样本 p95 430 µs、最大 15.140 ms；timer 必须可配并由
   更长 soak 验证，不能把 430 µs 当协议保证。
4. pending 中间态不得发布为 tradable verified view；可以保留上一 verified view，
   或显式标记 `BatchPending`。
5. 新测试至少固定行 220–221、行 9584–9586，以及 2/3/10-event batch、跨 market
   interleave、timer closure 和 batch 末态 mismatch。

### P0：补齐 snapshot/delta handoff

1. Dirty/Resyncing 期间不要只拒绝 change；至少记录 per-asset 最大 observed timestamp，
   最好 buffer 原始 change。
2. REST snapshot 必须不早于最大 observed timestamp；否则继续等待/重拉，而不是仅和
   触发 dirty 的旧 book timestamp 比较。
3. 安装 snapshot 后 replay 所有晚于 snapshot watermark 的 buffered change，并在
   batch closure hash 通过后才回 Synced。
4. buffer overflow、未知顺序或 hash 仍不匹配时保持 fail closed 并重新 resync。

### P1：显式建模 last-trade metadata

1. 为已经收到的 `last_trade_price` notification 增加明确的 metadata 更新路径，但该
   event 本身无完整 hash，不能因 setter 成功就宣称 Synced。
2. batch closure 校验时若 levels/top 一致而仅 metadata 不足，应记录独立
   `HashMetadataLag(last_trade_price)`，避免把深度损坏与 metadata 不可用混成一个
   指标；交易仍应 fail closed。
3. 不建议在产品代码中枚举历史价格“猜”一个能过 SHA-1 的 last-trade 值。当前协议未在
   每次 change 前提供该字段的 72 次，仍需 REST 或更完整上游事件作为权威来源。

### P1：让下一版录制可重现 live 698

JSONL v2 或配套 apply journal 应增加：

- connection epoch、per-frame decode/apply ordinal；
- 每个资产的 apply/reject disposition 与 apply 前后 SyncState；
- resync request/attempt id、`begin_resync` epoch；
- REST response 的 complete outcome（verified、rollback、stale、mapping mismatch）；
- batch pending/open/close 记录。

这样下次才能把 live counter 的 698 条逐一映射到物理行，而不是只能得到物理顺序的
确定性 893 条。

> 2026-07-24 follow-up：该观测缺口已定界为
> `docs/tasks/T1.4b-live-apply-resync-journal.md`。v1 的 kind/envelope 契约保持冻结；未来只能
> 采用正式 v2 或独立 versioned companion journal，并在真实 book mutation 临界区捕获
> causal sequence。该项低优先、非 M1 correctness blocker，当前已 defer。

## 验收

- `cargo build --offline`：通过（exit 0）。
- `cargo test --offline`：通过（exit 0，workspace 全部 unit/integration/doc tests
  零失败）。
- `cargo clippy --all-targets --offline -- -D warnings`：通过（exit 0，零 warning）。

任务卡的执行摘要见
`docs/tasks/T3.2a-hash-failure-analysis.md` 的“结果记录”。
