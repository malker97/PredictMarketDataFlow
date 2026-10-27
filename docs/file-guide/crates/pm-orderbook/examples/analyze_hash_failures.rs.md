# `crates/pm-orderbook/examples/analyze_hash_failures.rs`

源码：[analyze_hash_failures.rs](../../../../../crates/pm-orderbook/examples/analyze_hash_failures.rs)；基线：`c676e9e`。

## 职责与关联

一次性离线 hash 失败取证工具：先完整扫描录制流建立辅助索引，再按原始顺序为每资产维护一个 [OrderBookReplayer](../src/replay.rs.md)，以当前 [订单簿实现](../../../../../crates/pm-orderbook/src/lib.rs) 的计数器增量定位失败，并在业务代码之外构造反事实 summary，寻找与服务器 expected hash 相符的解释。只读取输入并打印 stdout，不写修复盘口、不下单、不请求服务。注释中的 T3.2a/T1.4 是工具背景，不表示旧版本行为仍是当前实现。

## 主要类型与约束

### 输入、回放和完整性

- 命令行接受一个普通录制路径，或 `--epoch-manifest <closed.json>`，二者互斥；无输入参数时使用源码中的本地历史录制默认路径（运行前须自行确认存在）。`--raw-t1.4` 选择 `RawT14`，默认 `LiveRestEpoch`。
- `RecordingInput` 包含按顺序读取的 `RecordingFile`；受管清单的 raw segment 必须从 0 连续，跨文件延续全局物理行号。普通路径 `expected=None` 不进行 manifest 身份/摘要校验，仍支持旧 JSONL。
- `EpochReplayManifest`/`EpochReplayFile` deny_unknown_fields，要求 closed v1、合法 source/run_id、正确受管布局、未 deleted、唯一文件集合、raw_index/reference_journal 各一份、字节总数相等。与二元 ask 工具不同，本工具校验 sidecar 的字节与 SHA，但**不解析 journal/index 内容或以其证明在线状态**，也没有验证 started manifest 的对应逻辑。
- `ExpectedRecordingFile` 记录长度、SHA 和 `FileIdentity`。Unix 身份为 dev/inode；非 Unix 降级为 device=0/inode=长度，替换检测较弱。raw 在索引与分析两遍中各重新打开，遍历前后比对身份并计算完整摘要；这些检查不是对恶意并发修改的操作系统快照隔离。
- `DigestingReader` 在 Read 层累计所有实际读字节（包括空行和换行），`Location` 为全局一基物理行与零基帧内事件索引；空行计物理位置但不计 `Analysis.lines_processed`。
- `AssetState` 保存单资产 replayer、分析元数据、上次目标接收时间、最近验证位置、被称为 ignored 的事件位置和恢复窗口。price_change 只投递已有 book 的目标资产；last_trade 会投递已知同市场所有资产，以保留互补候选处理。每次借单行 `replay_incremental`，**不在输入 EOF 统一 finalize**；最后 Pending 可能尚未形成失败计数。
- `ReplayPolicy::LiveRestEpoch` 的额外分支实际上在 WS book 路径：Dirty 且快照时间能按 u128 证明更旧时提前拒绝，计入 rest_snapshot_rollbacks/rejected。`RawT14` 跳过这一额外检查，但两者仍使用当前 replayer/OrderBook 的恢复约束；policy 名称不意味着回退到历史源码。REST 路径两者相同。

### 反事实与证据语义

- `HashMetadata` 保存 min_order_size、tick、neg_risk、last_trade 和线序推断；`SummaryState` 复制价格树/时间/元数据，用 `generate_orderbook_summary_hash` 重建官方完整 summary。更新只改变影子 state，不回写产品。缺必要元数据返回 None，不能当匹配。
- `AuxiliaryIndex` 是**整份输入**的 last_trade、tick、按资产批次、REST 快照索引，包含失败之后的观测。`CandidateMatch.delta_us = 候选recv - 失败recv`；`<=0` 被标 is_prior，依据接收时间而非严格 Location 因果顺序。因此“prior”不是在线当时一定已可用的证明。
- `best_last_trade_match`/`best_tick_match` 只替换一个元数据字段后重算 hash；全流候选择绝对接收时间差最小、同距偏好 prior。`matching_last_trade_override` 甚至按索引顺序取第一个匹配，或尝试批内价格，不强制因果窗口。这些是可复核的**反事实匹配解释**，不是已确认的丢包根因或在线应采用的修复值。
- `MultiEventBatchMatch` 从当前事件往后试连续同市场、同时间、同 expected hash 的资产片段，至少两个事件才能命中；允许用后续 last_trade 等信息解释。因此 final_hash 标签不等于当前实现已经把批首当失败；当前 Pending 语义可能让历史失败不再出现。
- `RecoveryGapMatch` 将恢复前曾被拒绝的增量按三种时间规则补入影子状态再应用当前事件，能匹配说明这一假设可重建 hash，不代表当前生产恢复队列仍会丢增量。
- `RestSnapshotMatch` 要求 REST 自报 hash 等于 expected 且本地重算也匹配，再报告档位差；不把“REST 权威”解释为无条件回滚许可。
- 分类是**有优先级的单标签启发式**：批次+last_trade → 批次 → 恢复补量 → 多条目中间态 → last_trade → tick → 旧状态/旧档位/旧时间 → REST → top 分歧 → BBA 相关 → 无解释。多个假设可同时匹配，FailureRecord 仍保存各类证据供检查；标签本身不是唯一因果结论。
- `last_ignored_last_trade` / `ignored_last_trade_since_verified` 是保留的诊断命名，当前 `process_last_trade_price` 实际已把事件送入 replayer，并同步 wire last_trade；不能由字段名声称当前产品忽略该事件。BBA 确实不更新深度。
- `Analysis` 和 `PriceChangeStats` 依据 OrderBookCounters 差值统计验证，不简单以报告 applied 计为 hash 成功。失败数与 failures_captured、reconstruction_disagreements 是覆盖/重建检查，不保证恒等；某次操作可能结算旧 Pending，不能仅按触发事件名断言 hash 所属业务批。

## 函数逐项说明

### 入口与受管输入

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `main` <!-- source-fn: main@34 --> | 34 | 命令行 → `Result<()>` | 解析单路径、epoch 清单和 policy，拒绝缺值/重复路径或清单/互斥输入及未知开关；先建立全流辅助索引，再回放分类，最后 stdout 打印本次分析。IO、JSON、回放错误一路传播。 |
| `RecordingInput::from_epoch_manifest` <!-- source-fn: from_epoch_manifest@151 --> | 151 | 清单路径 → RecordingInput 或错误 | 验证 closed 元数据、受管目录、文件名称/集合/长度/身份/摘要格式、各一份 sidecar 和总字节；sidecar 完整读并核 SHA，raw 延至两遍扫描验证。按连续 segment 顺序返回 raw 路径及期望身份，缺段、额外文件、链接、deleted 等失败。 |
| `read_epoch_manifest` <!-- source-fn: read_epoch_manifest@409 --> | 409 | 路径 → 规范路径、清单或错误 | 比对原路径、canonical 路径和 FD 的普通文件身份，读完再比对身份与读入长度，拒绝直接 symlink/路径替换并反序列化 JSON；Unix 身份比较不含 mtime，勿视为内容原子快照。 |
| `valid_sha256` <!-- source-fn: valid_sha256@459 --> | 459 | 文本 → bool | 验证恰好 64 字节且全为小写十六进制；不是内容校验。 |
| `DigestingReader::new` <!-- source-fn: new@479 --> | 479 | reader → 包装 reader | 初始化 SHA-256 和零字节计数，不提前读输入。 |
| `DigestingReader::finish` <!-- source-fn: finish@487 --> | 487 | 消费包装 → 原 reader、字节、摘要 | finalize 已读取字节的 SHA 并返回十六进制摘要；不自行读到 EOF，调用者须确保完整遍历。 |
| `Read for DigestingReader::read` <!-- source-fn: read@493 --> | 493 | 可变 buffer → 读取长度或 IO 错误 | 委托底层读取，对实际填充部分累加 SHA 和 checked 字节数；底层错误或计数溢出传播。 |
| `verify_manifest_auxiliary_file` <!-- source-fn: verify_manifest_auxiliary_file@504 --> | 504 | 路径、期望 → `Result<()>` | 安全打开 index/journal，io::copy 到 sink 读完整内容，再校验身份、字节与摘要；不解析文件语义。 |
| `open_manifest_file` <!-- source-fn: open_manifest_file@517 --> | 517 | 路径、期望 → OpenedManifestFile 或错误 | 打开前拒绝 symlink、非普通文件、错长度/捕获身份，打开后再次比对路径和 FD；返回带初始元数据的 DigestingReader，任何替换或 IO 问题失败。 |
| `finish_manifest_file` <!-- source-fn: finish_manifest_file@556 --> | 556 | 路径、期望、前元数据、reader → `Result<()>` | 取累计摘要并重查路径/FD 身份和长度；分别报告 replay 中替换、字节数变化、digest 不符，不修改录制文件。 |
| `file_identity`（Unix） <!-- source-fn: file_identity@604 --> | 604 | Metadata → FileIdentity | 用 dev/inode 标识打开的文件，供替换检测；原地同尺寸内容变化需依赖 SHA 捕获。 |
| `file_identity`（非 Unix） <!-- source-fn: file_identity@614 --> | 614 | Metadata → FileIdentity | 条件编译的退化实现以 device=0、inode=长度代替系统文件 ID；相同长度路径替换无法仅靠此值检测。 |
| `same_file_identity` <!-- source-fn: same_file_identity@621 --> | 621 | 两份 Metadata → bool | 比较平台分支生成的 FileIdentity，不比较内容、mtime 或完整 Metadata。 |
| `validate_safe_component` <!-- source-fn: validate_safe_component@625 --> | 625 | 值、标签 → `Result<()>` | source/run_id 必须 1–128 字节且只含 ASCII 字母数字/-/_；否则 InvalidData，防止受管路径拼接越界。 |

### 辅助索引与影子 summary

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `WireOrder::infer` <!-- source-fn: infer@654 --> | 654 | 档位切片 → 可选方向 | 找第一对不等价格，升/降决定线序；全等、空或单档返回 None，不验证整个切片单调性。 |
| `LastTradeSource::label` <!-- source-fn: label@673 --> | 673 | source → 静态文本 | 映射 last_trade 通知、WS book、REST book 来源为输出标签，不推断因果顺序。 |
| `TickSource::label` <!-- source-fn: label@698 --> | 698 | source → 静态文本 | 为 tick change、WS book、REST book 返回稳定来源名称。 |
| `index_auxiliary_observations` <!-- source-fn: index_auxiliary_observations@740 --> | 740 | 全部输入 → AuxiliaryIndex 或错误 | 第一遍按行和帧内位置索引 last_trade/tick（change 的 old/new 都收录）、分资产 price batch 和 REST 快照；WS book 只索引其元数据。保留整流未来观测，解码/完整性错误传播。 |
| `visit_recording_lines` <!-- source-fn: visit_recording_lines@879 --> | 879 | 输入、可失败 visitor → `Result<()>` | 空文件列表报 InvalidInput，否则按文件顺序维护统一 global_line；manifest 文件走完整性包装，普通文件直接 BufReader，不排序接收时间。visitor 错误立即终止。 |
| `visit_manifest_recording_file` <!-- source-fn: visit_manifest_recording_file@903 --> | 903 | 文件、期望、全局行号、visitor → `Result<()>` | 安全打开后包装 BufReader，遍历到 EOF，再用累计 digest 核对内容/身份；遍历或 visitor 失败直接返回，不生成正常分析结果。 |
| `visit_reader_lines` <!-- source-fn: visit_reader_lines@925 --> | 925 | BufRead、行号、visitor → `Result<()>` | read_line 到 EOF，每物理行饱和加一，跳纯空白；有效行先验证 RecordingLine 再回调，IO/JSON/visitor 错误传播。 |
| `HashMetadata::install_ws_snapshot` <!-- source-fn: install_ws_snapshot@955 --> | 955 | WS 快照、是否同标的 → 无 | 换标的先清空 metadata；同标的保留缺失字段，有值则替换，线序只在可推断时更新。只是分析影子元数据，不决定产品是否同步。 |
| `HashMetadata::install_rest_snapshot` <!-- source-fn: install_rest_snapshot@967 --> | 967 | REST 快照、是否同标的 → 无 | 换标的先清空，必需 min/tick/neg_risk 直接覆盖；缺 last_trade 或无法推断线序时保留已有值。 |
| `SummaryState::from_book` <!-- source-fn: from_book@991 --> | 991 | book、metadata → Option<Self> | 复制标识、价格树和分析元数据；订单簿没有时间戳则返回 None，不要求其 Synced。 |
| `SummaryState::apply_change` <!-- source-fn: apply_change@1002 --> | 1002 | change → 无 | 按 Buy/Sell 选价格树，先删除原价再在 size 非零时插入；只修改影子深度，不更新时间戳、不验证 asset 或 hash。 |
| `SummaryState::calculate_hash` <!-- source-fn: calculate_hash@1013 --> | 1013 | `&self` → Option<String> | 用指定线序（未知时 bid 降、ask 升）构造 REST summary 并调用官方 hash 生成器；min/tick/neg_risk 缺失或 hash 计算错误返回 None。 |
| `SummaryState::best_bid` <!-- source-fn: best_bid@1035 --> | 1035 | `&self` → Option<Price> | 取 bid BTreeMap 最大 key；空树返回 None，不要求已验证状态。 |
| `SummaryState::best_ask` <!-- source-fn: best_ask@1039 --> | 1039 | `&self` → Option<Price> | 取 ask BTreeMap 最小 key；只读影子价格。 |
| `ordered_levels` <!-- source-fn: ordered_levels@1044 --> | 1044 | 价格树、方向 → Vec<BookLevel> | 按 Ascending 正迭代或 Descending 反迭代复制档位，用于保留 wire order 对 summary hash 的影响。 |
| `CandidateMatch::is_prior` <!-- source-fn: is_prior@1099 --> | 1099 | 候选 → bool | `delta_us <= 0` 就视为 prior，零差也算；不比较事件 Location，不能单独证明严格先因后果。 |
| `ReplayPolicy::label` <!-- source-fn: label@1205 --> | 1205 | policy → 静态文本 | 返回 raw_t1.4_snapshot_epoch 或 t1.4_with_live_rest_epoch，仅用于报告标识，并不加载历史实现。 |

### 回放、计数与失败捕获

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `Analysis::new` <!-- source-fn: new@1214 --> | 1214 | policy → Analysis | 初始化空资产表、失败列表和统计，保存本次回放策略；无 IO。 |
| `analyze_recording` <!-- source-fn: analyze_recording@1236 --> | 1236 | 输入、辅助索引、policy → Analysis 或错误 | 第二遍遍历有效录制行；WS 先统计帧事件数与去重资产数，再逐事件附上下文分发，REST 直接处理。返回当前计数，不在末尾逐 book finalize Pending。 |
| `Analysis::process_ws_event` <!-- source-fn: process_ws_event@1294 --> | 1294 | WS、context、索引 → `Result<()>` | 按事件种类分派到 snapshot/price/tick/BBA/last_trade；new_market/resolved 无状态处理直接成功。 |
| `Analysis::process_ws_snapshot` <!-- source-fn: process_ws_snapshot@1310 --> | 1310 | BookEvent、context → `Result<()>` | 取得或创建资产状态；LiveRestEpoch 对 Dirty 且数值时间更旧的 WS 快照提前拒绝。其余送 replayer，实际 applied 才安装影子元数据，验证成功清恢复历史，失败捕获非 price 记录，最后放回资产表。 |
| `Analysis::process_rest_snapshot` <!-- source-fn: process_rest_snapshot@1358 --> | 1358 | REST、context → `Result<()>` | 取得/创建资产并通过当前 REST 回放恢复路径应用；成功安装影子 metadata，验证成功后将此前未同步时拒绝的 changes 转移为 RecoveryWindow，失败则捕获 snapshot mismatch。 |
| `Analysis::process_tick_change` <!-- source-fn: process_tick_change@1396 --> | 1396 | tick 事件、context → `Result<()>` | 总计 tick 次数；未知资产不建 book，已知资产回放并在 applied 时更新影子 tick，更新目标接收时间和计数差。 |
| `Analysis::process_best_bid_ask` <!-- source-fn: process_best_bid_ask@1421 --> | 1421 | BBA、context → `Result<()>` | 增加 ignored_BBA 总数；已知资产仍喂 replayer（其忽略深度），保存本次位置/接收时间供后续相关性标记，未知资产直接结束。 |
| `Analysis::process_last_trade_price` <!-- source-fn: process_last_trade_price@1443 --> | 1443 | last_trade、context → `Result<()>` | 对已知同市场全部资产回放该通知，随后复制每本实际 wire last_trade、记录目标时间与历史命名的 last_ignored 位置。并非当前忽略通知的证据；不在此累加 hash 计数差。 |
| `Analysis::process_price_change` <!-- source-fn: process_price_change@1475 --> | 1475 | change、context、辅助索引 → `Result<()>` | 对事件内去重且已有 book 的资产，保存前影子态和间隔，统计同资产批次，再将完整事件回放。根据计数差捕获 mismatch、核对重建 actual 后分类，或把未同步期间的 rejected changes 存入恢复假设；错误传播，不把影子反事实回写 book。 |
| `Analysis::record_same_asset_batch_stats` <!-- source-fn: record_same_asset_batch_stats@1574 --> | 1574 | 事件、匹配 change 引用、可选前态 → 无 | 只处理同资产多条目事件，统计不同 hash；有前态则按事件时间逐条变更并要求每条前缀 hash 等于该 change.hash，全部匹配才计 all_prefixes，不替代产品批次逻辑。 |
| `Analysis::record_counter_delta` <!-- source-fn: record_counter_delta@1605 --> | 1605 | 事件名、前后 counters → 无 | 饱和相减计算成功/失败/rejected/unverified 增量，累计总数和按触发事件名计数；不假定每次操作只有一个验证。 |
| `Analysis::record_non_price_failure` <!-- source-fn: record_non_price_failure@1627 --> | 1627 | 事件名、资产、context、state → 无 | 仅在最终状态能取 HashMismatch 且可重建 summary 时追加 snapshot_hash_mismatch，填当下深度/元数据，其他假设留空；不满足条件直接返回，故捕获覆盖率需检查。 |
| `Analysis::print` <!-- source-fn: print@1672 --> | 1672 | 分析、输入标签 → 无 | stdout 打印策略、计数、捕获覆盖率、重建差异、分类/形状/间隔、batch 与候选分位数、landmarks 及每类最多三个样例。预设 landmark 698 只是抽样位置，不意味着当前一定有该失败数；所有数量来自本次运行。 |

### 分类与反事实候选

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `classify_price_failure` <!-- source-fn: classify_price_failure@1849 --> | 1849 | PriceFailureInput → FailureRecord | 同时求多事件批次、恢复补量、last_trade/tick/REST、中间态与旧时间/档位匹配；按上述优先级选一个分类，保留各匹配证据和当前摘要。只做影子计算，无业务 IO/状态修复；无法解释时明确 unexplained。 |
| `best_rest_snapshot_match` <!-- source-fn: best_rest_snapshot_match@1993 --> | 1993 | REST 观测、后态、expected、context → Option<RestSnapshotMatch> | 在整个资产索引中要求自报 hash 和重算都等于 expected，记录后态与 REST 的买卖档差数、时间、last_trade；选绝对接收时间差最近者，同距保留先见者，可命中未来快照。 |
| `level_difference_count` <!-- source-fn: level_difference_count@2030 --> | 2030 | 本地价格树、权威档位切片 → usize | 将权威档位按价建树，在两边价格 key 并集中计算 size 不同或一边缺失的价位数；不是数量差之和，重复权威价格以最后值覆盖。 |
| `match_multi_event_batch` <!-- source-fn: match_multi_event_batch@2044 --> | 2044 | 批次索引、last_trade、前态、expected、context → 可选批次证据 | 定位当前 Location 并要求当前 common hash=expected，向后连续应用同市场/时间/hash 的片段；至少两个事件后测试完整 hash，必要时尝试 last_trade override。首个匹配即返回跨度、条目数和来源，不约束未来信息可在线使用。 |
| `matching_last_trade_override` <!-- source-fn: matching_last_trade_override@2101 --> | 2101 | 影子态、expected、通知索引、批内价 → 可选值/来源 | 先遍历全流 last_trade 替换元数据求 hash，再尝试每个 batch price 作为成交价；首个命中返回，不按时间最近排序、不限制 prior，属于诊断假设。 |
| `match_recovery_gap` <!-- source-fn: match_recovery_gap@2127 --> | 2127 | 恢复窗口、前态、当前事件/条目、expected → Option<RecoveryGapMatch> | 依次试严格新于快照、不早于快照、全部 rejected 三种规则，将选中拒绝增量按原顺序补入前态，再应用当前增量测试 hash；命中返回原窗口与补量数量，不宣称当前真实队列遗漏。 |
| `include_buffered_timestamp` <!-- source-fn: include_buffered_timestamp@2184 --> | 2184 | 增量时间、快照时间、规则 → bool | 前两种规则仅 u128 可比较时间通过，all_rejected 无条件 true，未知规则 false；与产品通用时间域比较器不同。 |
| `best_last_trade_match` <!-- source-fn: best_last_trade_match@2195 --> | 2195 | last_trade 索引、后态、expected、context → Option<CandidateMatch> | 为每条观测只替换 last_trade 后计算 hash，匹配者附来源、行号和有符号 recv 差并用 chooser 择优；允许事后快照/通知提供值。 |
| `best_tick_match` <!-- source-fn: best_tick_match@2219 --> | 2219 | tick 索引、后态、expected、context → Option<CandidateMatch> | 只替换 tick_size 后重算完整 hash，保留最优候选；包括 tick change 的 old/new 及前后快照，不将命中值直接安装到盘口。 |
| `choose_better_match` <!-- source-fn: choose_better_match@2243 --> | 2243 | 可变 best、候选 → 无 | 选绝对 delta_us 较小者，同绝对差时 prior 优于 future；其他相同分数保留已有候选，prior 仅按接收时间判定。 |
| `matches_intermediate_state` <!-- source-fn: matches_intermediate_state@2255 --> | 2255 | 前态、事件、同资产条目、expected → bool | 至少两个条目且有前态才试验；设置事件时间后按条应用，仅检查最终条目之前的前缀是否等于 expected，最终态不算中间态。 |
| `declared_top_matches` <!-- source-fn: declared_top_matches@2279 --> | 2279 | 后态、匹配条目 → Option<bool> | 分别从后往前取最后一个存在的 best_bid/best_ask 与后态最佳价比较；两者皆未声明返回 None，只有一侧则仅约束该侧，不验证最佳档数量。 |
| `ignored_since_verified` <!-- source-fn: ignored_since_verified@2300 --> | 2300 | ignored 位置、最后验证位置 → bool | 有记录且 Location 晚于上次验证（或未有验证）即 true；recv 时间字段在此不参与判断。仅记录事件关系，不证明该事件造成 mismatch。 |
| `mismatch_hashes` <!-- source-fn: mismatch_hashes@2307 --> | 2307 | OrderBook → expected/actual 或错误 | 只接受 Dirty(HashMismatch) 并复制其 hash；别的状态返回带 Debug 状态的错误，用来检查失败计数与最终状态是否相容。 |
| `timestamp_is_older` <!-- source-fn: timestamp_is_older@2320 --> | 2320 | incoming、可选 current → bool | 无当前时间返回 false；仅在双方可解析 u128 且 incoming 更小时 true，非数值/不可比较不是“更旧”。 |
| `compare_numeric_timestamps` <!-- source-fn: compare_numeric_timestamps@2327 --> | 2327 | 两时间字符串 → Option<Ordering> | 解析为 u128 后比较数值，解析失败返回 None；不支持 ISO 域，不应用词典序 fallback。 |

### 协议适配与统计输出辅助

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `replay_ws_event` <!-- source-fn: replay_ws_event@2331 --> | 2331 | replayer、recv、WS → 报告或错误 | 把单事件序列化为 WsEvent RecordingLine 并交给 replay_one_line；序列化/回放错误传播。完整 price_change 仍保留同帧所有资产。 |
| `replay_rest_book` <!-- source-fn: replay_rest_book@2344 --> | 2344 | replayer、recv、REST → 报告或错误 | 构造 RestBook envelope 后单行增量回放，使用当前 replayer 的 Pending finalize 和 Dirty→Resyncing 路径。 |
| `replay_one_line` <!-- source-fn: replay_one_line@2357 --> | 2357 | replayer、RecordingLine → 报告或错误 | 序列化成 bytes 并追加换行，通过 Cursor 调 replay_incremental；每次报告物理行号为该片段内行号，外部 Location 才是全局证据位置。 |
| `decode_recording_line` <!-- source-fn: decode_recording_line@2366 --> | 2366 | 文本、行号 → RecordingLine 或错误 | 解码外壳并 validate_version，错误包装为包含全局行号的 envelope/version 描述；不解码 payload。 |
| `decode_payload` <!-- source-fn: decode_payload@2380 --> | 2380 | JSON Value、行号、kind → 泛型 T 或错误 | serde from_value 解码指定协议类型，失败附 kind/行号，避免只见无位置 JSON 错误。 |
| `frame_events` <!-- source-fn: frame_events@2393 --> | 2393 | MarketEventFrame → Vec<MarketEvent> | 单事件包成单元素 Vec，Batch 移出原 Vec，保留帧内顺序。 |
| `common_change_hash` <!-- source-fn: common_change_hash@2400 --> | 2400 | 同资产 change 切片 → Option<String> | 第一项须有非空 hash，且所有条目均完全相同才返回复制值；空切片、缺失/空/冲突均 None。 |
| `frame_assets` <!-- source-fn: frame_assets@2416 --> | 2416 | 帧事件切片 → 资产引用集合 | 从普通事件提 asset_id、price_change 所有条目及生命周期 assets_ids，BTreeSet 去重；仅用于上下文形状统计，不创建 book。 |
| `last_trade_label` <!-- source-fn: last_trade_label@2451 --> | 2451 | Option<LastTradePrice> → String | 区分 `<empty>`、实际价格与 `<missing>`，保留 wire 空字符串已知和字段缺失的不同语义。 |
| `option_display` <!-- source-fn: option_display@2459 --> | 2459 | Option<ToString> → String | Some 用其字符串，None 输出 `<none>`，只用于可读诊断。 |
| `interval_bucket` <!-- source-fn: interval_bucket@2465 --> | 2465 | 可选微秒间隔 → 静态分桶 | 分为 unknown、<1ms、1–10ms、10–100ms、100ms–1s、>=1s；整数边界按 match 区间实现，不计算概率。 |
| `percentage` <!-- source-fn: percentage@2476 --> | 2476 | count、total → f64 | 总数零时返回 0，否则 count/total*100，仅用于报告百分比，非价格/hash 运算。 |
| `percentile_u64` <!-- source-fn: percentile_u64@2484 --> | 2484 | 可变 u64 切片、p → u64 | 原地排序，再按 percentile_index 取值；空或索引超范围返回 0，调用会改变原列表顺序。 |
| `percentile_u128` <!-- source-fn: percentile_u128@2492 --> | 2492 | 可变 u128 切片、p → u128 | 同样原地排序并取分位，供绝对候选 delta_us 统计；空集合输出 0 而非可选值。 |
| `percentile_index` <!-- source-fn: percentile_index@2500 --> | 2500 | len、p → usize | 用饱和 `(len-1)*p/100` 求向下取整索引；不校验 p 是否在 0–100，调用方用固定合法百分位。 |
| `sorted_counts` <!-- source-fn: sorted_counts@2504 --> | 2504 | 静态 str→count 表 → 排序 Vec | 复制键引用与计数，按次数降序、同次数键升序，确保分类输出稳定；不修改原表。 |
| `sorted_owned_counts` <!-- source-fn: sorted_owned_counts@2513 --> | 2513 | String→count 表 → 借用 str 的排序 Vec | 与前者同排序规则，但借用拥有型 String 的 str，供动态形状统计输出。 |
| `print_failure` <!-- source-fn: print_failure@2522 --> | 2522 | FailureRecord → 无 | 格式化候选来源/行号/值/有符号时间差、恢复补量与批次/REST 细节，stdout 打印整条证据摘要；缺匹配写 none，不重新分类或重算盘口。 |

### `epoch_input_tests` 模块

这些是本地文件完整性/旧输入兼容测试，不是在线运行记录。fixture 操作只针对各自创建的测试目录。

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `closed_epoch_manifest_preserves_segment_order_and_rejects_gaps` <!-- source-fn: closed_epoch_manifest_preserves_segment_order_and_rejects_gaps@2629 --> | 2629 | 无 → 测试 | 创建 [0,1] 清单并断言顺序，删除该测试受管子树后建 [0,2]，断言 raw segment gap 错误；失败 panic。 |
| `same_size_in_place_mutation_between_replay_passes_is_rejected` <!-- source-fn: same_size_in_place_mutation_between_replay_passes_is_rejected@2644 --> | 2644 | 无 → 测试 | 索引后原地改 raw 为同长度不同 recv 内容，确认文件身份相同，分析第二遍须因 digest changed 失败，验证 SHA 补足 inode 检查。 |
| `same_content_path_replacement_after_manifest_validation_is_rejected` <!-- source-fn: same_content_path_replacement_after_manifest_validation_is_rejected@2665 --> | 2665 | 无 → Unix 测试 | 清单验证后用相同 bytes 新文件 rename 替换 raw，断言 inode 身份不同且索引因 changed after manifest validation 拒绝，即便 SHA 一样也不接受路径替换。 |
| `same_size_path_replacement_during_replay_is_rejected` <!-- source-fn: same_size_path_replacement_during_replay_is_rejected@2687 --> | 2687 | 无 → Unix 测试 | visitor 首次执行时用相同内容新文件替换路径，读完须因路径/FD 身份不一致报 changed while it was replayed。 |
| `legacy_recording_path_remains_supported` <!-- source-fn: legacy_recording_path_remains_supported@2709 --> | 2709 | 无 → 测试 | 写无 manifest 的单行录制，以 expected=None 建输入，断言辅助索引和默认 policy 分析都成功，保留旧路径兼容。 |
| `write_manifest` <!-- source-fn: write_manifest@2725 --> | 2725 | 测试 root、段号切片 → manifest 路径 | 创建受管 epochs/manifests，按参数写 raw 录制和两个 sidecar，计算每份 SHA/字节并生成 closed v1 清单；可故意传非连续段，IO unwrap 失败 panic。 |
| `recording_bytes` <!-- source-fn: recording_bytes@2789 --> | 2789 | recv → Vec<u8> | 序列化 WsEvent 空数组 RecordingLine 并追加换行，为长度相同但内容可变化的完整性测试提供样本。 |
| `TestRoot::new` <!-- source-fn: new@2805 --> | 2805 | 无 → 测试目录包装 | 在工作目录 target/epoch-replay-tests 下用进程 ID、系统时间纳秒和原子序号创建唯一目录；系统时钟/目录 IO 失败 unwrap panic。 |
| `Drop for TestRoot::drop` <!-- source-fn: drop@2823 --> | 2823 | `&mut self` → 无 | 尝试递归清理自己记录的测试目录，故意忽略删除错误，不把清理失败变成额外 panic。 |

## 阅读与验证提示

- 本地验证命令：`cargo test -p pm-orderbook --example analyze_hash_failures`；分析指定输入可用 `cargo run -p pm-orderbook --example analyze_hash_failures -- <本地录制文件>` 或以 `--epoch-manifest <本地closed清单>` 替换路径。这里仅列命令，不运行默认历史数据路径。
- 与 [回放集成测试](../tests/replay.rs.md) 对照 report、计数与 EOF 行为；分类函数是分析器假设，不可反向当成 OrderBook 状态机契约。
- 本工具两遍读取、内存持有全量索引与失败记录；不适合据此声称实时低内存实现。普通输入不具备受管摘要防变保障；受管完整性与 strict-causal journal 资格是不同层次。
- 排查时先看 `failures_captured/hash_failed` 和 `reconstruction_disagreements`，再检查每条候选的时间方向及来源。历史默认文件名、标签或硬编码 landmark 都不提供当前在线状态或当前失败数量的证据。
