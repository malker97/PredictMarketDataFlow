# `crates/pm-orderbook/examples/analyze_binary_ask_efficiency.rs`

源码：[analyze_binary_ask_efficiency.rs](../../../../../crates/pm-orderbook/examples/analyze_binary_ask_efficiency.rs)；基线：`c676e9e`。

## 职责与关联

离线、仅纸面分析的二元市场最佳卖价工具，不下单、不联网、不把两本异步盘口拼成报价。读取 [录制协议](../../../../../crates/pm-core/src/types/recording.rs) 的 JSONL，从单个 `price_change` 内提取两个资产的声明 `best_ask`，用定点整数测试 `ask_a + ask_b < 1`，生成观测、episode、输入指纹与报告。它**不调用 OrderBookReplayer，不验证盘口 hash，不重放在线 apply/resync disposition**。可选 catalog 只补标签，不参与价格筛选。

## 主要类型与约束

### 三个不能混淆的定义

1. **原子观测**：一个 `PriceChangeEvent` 内按 asset 去重后恰好两个资产，二者均有 `best_ask`。不是要求恰好两个 change 条目；同资产多个条目时 BTreeMap 保留最后条目。资产按字典序成为 a/b，不依赖 catalog 证明二元互补结算关系。hash 只保留为证据字段，未验证；change 的 size 是变动档位数量，**不是最佳 ask 数量**，所以 direct size、容量输出始终为 null。
2. **raw episode**：每市场独立，从 `<1` 开始，连续 `<1` 延长，首次 `>=1` 关闭。若边界后首次观测已 `<1`，记 left_censored；硬边界结束则 right_censored。只有左右均不删失，`duration_us` 才为关闭接收时间减首次 `<1` 接收时间；这是采样观测间隔，不是交易所精确可成交寿命。删失时保留 observed_lower_bound；有 closure 时用 closure-start，否则用最后 `<1`-start，不向边界时间外推。
3. **strict-causal**：`AtomicRawManagedClosed` 仅表示经过受管 closed manifest 结构/原始分段完整性检查的 raw 组，不等于 journal 已证明镜像连续。当前工具只检查 index/journal 文件存在、大小、名称、清单结构，**不解析它们，也不核对其内容 SHA**；扫描时核对的是 raw 段 SHA。managed 有候选时 summary 明确要求后续 index/journal qualification；没有 managed 输入则无法作 strict-causal 结论；managed 有原子观测且零 `<1` 时，只能得到该输入候选集合为空的零机会结论，不能推广到未录制时段。不得把历史结果当本次输出。

### 状态、输入和输出

- `Cli`：必需 `--host LABEL`（一个无空白 token，仅标签）和 `--output-dir DIR`；输入可重复 `--recording` / `--input-list` / `--epoch-manifest`。`max_gap_us` 默认 5,000,000 且大于零；带宽限制默认 0（关闭）；catalog 最多一次。
- `InputArgument`、`InputGroupSpec`/`InputFileSpec`、`PreparedGroup`/`PreparedFile`：保留输入组与文件顺序；closed manifest 的 raw 段按 0 开始连续编号排序。同组相邻文件允许延续 episode，不跨组。input-list 相对路径按进程工作目录解释，不按列表所在目录拼接。
- `FileIdentity` 使用 Unix dev/inode/长度/mtime 秒及纳秒；拒绝直接符号链接，预先打开所有输入，扫描后核对 FD 元数据与字节数。原始输入可缺期望摘要，但输出始终计算摘要。此文件无非 Unix 实现。
- `EpochManifest`/`EpochManifestFile` 拒绝未知字段；要求受管 `.pm-recording-v1/<source>/{manifests,epochs}` 布局、closed 时间、started 普通文件、未 deleted、唯一且完整文件集合，raw_index 与 reference_journal 各一份。source/run_id 仅限 1–128 个字母数字/下划线/连字符。
- `PairObservation` 携带定点 ask、交易所时间、接收时间、hash、完整 change 指纹、输出 occurrence 与 `SourceLocation`（file_id/segment/物理行/event ordinal）。`OpenEpisode` 和 `MarketState` 保存 pair、已见基准和开放区间。
- `Analysis` 聚合市场状态、计数、观测和 episode；全部候选/episode 保留内存。`OutputObservation` 只输出机会和用于关闭开放 episode 的非机会观测；不输出所有普通历史。fingerprint occurrence 只对输出事件递增（从 0 开始），不是原始事件总出现次数，也不去重删除重复事件。
- `OutputEpisode`、`MarketSummary`、`Counters`、`DurationSummary` 用于统计；duration 分位数仅纳入完整闭合区间。`OUTPUT_SCHEMA_VERSION=1`。
- 全局接收时间倒退或相邻**录制行**间隔 `> max_gap_us` 切断全部市场；等于阈值不切断。某市场很久无观测但其他市场持续有行，不自动触发逐市场 gap。REST/book/BBA/生命周期/不完整 pair 切断对应市场；tick/last_trade 不切断。
- 输出目录必须不存在，写 `observations.jsonl`、`episodes.jsonl`、`summary.json`、`input-manifest.json`、`REPORT.md`；排他创建避免覆盖，但不是事务，失败可能留下部分输出目录。

## 函数逐项说明

### 入口、输入与文件完整性

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `main` <!-- source-fn: main@30 --> | 30 | 命令行 → `Result<()>` | 解析参数和 catalog，准备全部组，按组/文件扫描并在组末切断 episode；结束后写五份输出并打印概要，任何输入/写盘错误传播且不继续产出正常报告。 |
| `Cli::parse` <!-- source-fn: parse@76 --> | 76 | 字符串迭代器 → Cli 或错误 | 读取各开关、数值与输入组，验证 host/output/input 必填、host token 和正 gap；拒绝未知参数、缺值、重复 catalog。help 打印 usage 后直接进程 exit(0)。 |
| `usage` <!-- source-fn: usage@153 --> | 153 | 无 → 静态字符串 | 返回支持的参数及三类输入用法，不读取文件或退出。 |
| `invalid_input` <!-- source-fn: invalid_input@160 --> | 160 | 文本 → 装箱错误 | 统一构造 `io::ErrorKind::InvalidInput`，供参数和清单验证失败返回。 |
| `FileIdentity::from_metadata` <!-- source-fn: from_metadata@213 --> | 213 | 文件元数据 → 身份值 | 提取 dev/inode/长度和纳秒 mtime，用于打开前后、扫描前后精确比较；不计算内容摘要。 |
| `build_input_groups` <!-- source-fn: build_input_groups@249 --> | 249 | Cli → 有序组或错误 | 普通文件包装为 continuity_unproven 单文件组；列表与 closed manifest 分别交给读取器，保持命令行输入次序。 |
| `read_input_list` <!-- source-fn: read_input_list@270 --> | 270 | 列表路径 → raw 组或错误 | 读 UTF-8 文本，去空行和以 # 开头的注释，按剩余行原顺序构造文件路径；无路径报错，不替列表承诺连续性或计算摘要。 |
| `read_epoch_manifest` <!-- source-fn: read_epoch_manifest@299 --> | 299 | closed 路径 → managed 组或错误 | 验证稳定 manifest、布局/名称/epoch、started/deleted、目录规范性及所有文件集合、大小、摘要格式与总字节数；raw 必须从 0 连续，sidecar 各一份。只返回按段排序的 raw 文件规格，sidecar 内容未读、其 SHA 未核对。 |
| `read_stable_epoch_manifest` <!-- source-fn: read_stable_epoch_manifest@495 --> | 495 | 路径 → 规范路径与反序列化清单 | 拒绝非普通文件/直接链接，比对路径、规范路径和已打开 FD 的身份，读完整 bytes 后再比对身份/长度；发生替换、修改、IO 或 JSON 错误则失败。 |
| `valid_sha256` <!-- source-fn: valid_sha256@535 --> | 535 | 字符串 → bool | 仅允许 64 位小写十六进制，验证格式而非文件内容。 |
| `validate_component` <!-- source-fn: validate_component@542 --> | 542 | 值、字段标签 → `Result<()>` | 检查非空、最多 128 字节且仅安全 ASCII 字符；否则返回带字段名的 unsafe 错误，阻止路径拼接注入。 |
| `prepare_groups` <!-- source-fn: prepare_groups@555 --> | 555 | 组规格 → 打开后的组或错误 | 检查普通文件与 canonical 身份、跨组规范路径重复、打开后身份和 manifest 期望大小；为输入分配递增 file_id 并持有 File，溢出/IO/身份变化均失败。按路径去重，不宣称识别所有硬链接别名。 |
| `RateLimiter::new` <!-- source-fn: new@635 --> | 635 | bytes/s → 限速器 | 初始化单次分析共享的起始 Instant、累计字节和 1 MiB 检查门槛；0 表示无限速。 |
| `RateLimiter::account` <!-- source-fn: account@644 --> | 644 | 本次字节数 → 无 | 饱和累加，达到约 1 MiB 门槛时按累计字节/目标速率计算应耗时；领先则 sleep，影响扫描速度但不改变录制接收时间或统计时间轴。 |
| `scan_file` <!-- source-fn: scan_file@671 --> | 671 | PreparedFile、Analysis、limiter → FileResult 或错误 | 逐原始行累计 SHA/字节与限速，剥换行/CR 后解码 v1 记录，携带物理行位置喂分析器；空行（不同于 replayer）直接失败。读完比对 FD 身份、原长度及可选期望 SHA，返回首末 recv 时间与摘要；不回滚此前内存统计。 |
| `read_catalog` <!-- source-fn: read_catalog@796 --> | 796 | JSON 路径 → condition_id 映射或错误 | 反序列化 markets（每市场两个 outcomes），拒绝重复 condition_id；只用于展示标签，不读取 Redis 服务。 |

### 观测与 episode 状态机

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `PairObservation::sum_scaled` <!-- source-fn: sum_scaled@827 --> | 827 | `&self` → u64 | checked_add 两个 bounded Price 的定点值；若违反价格范围导致溢出会 expect panic，正常两个价格不会溢出。 |
| `PairObservation::edge_scaled` <!-- source-fn: edge_scaled@834 --> | 834 | `&self` → Option<u64> | 计算 SCALE-sum；大于 1 返回 None，等于 1 返回 Some(0)，是否机会仍由严格 `<1` 判断。 |
| `Analysis::new` <!-- source-fn: new@981 --> | 981 | host、catalog、gap → Analysis | 初始化 raw 默认证据级、空状态/输出/指纹表和零计数，不读取输入。 |
| `Analysis::begin_group` <!-- source-fn: begin_group@1001 --> | 1001 | 组标签、tier → 无 | 先以 input_group_start 硬切断旧状态，再换标签/tier、增加 managed 组计数并清空相邻行接收时间基准，禁止跨组衔接。 |
| `Analysis::end_group` <!-- source-fn: end_group@1011 --> | 1011 | 原因 → 无 | 硬切断所有市场并重置接收时间基准；开放 episode 右删失。 |
| `Analysis::finish` <!-- source-fn: finish@1016 --> | 1016 | `&mut self` → 无 | 以 analysis_end 结束所有余留状态；若组末已清空则无额外 episode。 |
| `Analysis::process_record` <!-- source-fn: process_record@1020 --> | 1020 | 记录、来源 → `Result<()>` | 计数并检查全局接收倒退/过长 gap，必要时硬切断；REST 只设市场 barrier，WS 单个或数组按序分发并标 event_ordinal。载荷错误和 ordinal 溢出传播。 |
| `Analysis::process_event` <!-- source-fn: process_event@1069 --> | 1069 | 事件、recv、来源 → `Result<()>` | price_change 解析原子 pair 后观测，不完整则计数并切断市场；book/BBA/生命周期同样设 barrier。tick/last_trade 明确忽略，不维护盘口状态。 |
| `Analysis::observe_pair` <!-- source-fn: observe_pair@1101 --> | 1101 | pair → 无 | 更新分层/市场统计，pair 变化先 barrier；严格低于 1 输出 opportunity 并创建/延长 episode，首个 pair 已低于 1 则左删失。非低价 pair 若关闭已有 episode 才输出 closure，后续状态记 seen_pair。 |
| `Analysis::assign_output_occurrence` <!-- source-fn: assign_output_occurrence@1199 --> | 1199 | 可变 pair → 无 | 以完整事件指纹查表，给本次输出赋当前零基 occurrence，再饱和递增；普通非输出观测不会占用表项。 |
| `Analysis::market_barrier` <!-- source-fn: market_barrier@1208 --> | 1208 | condition_id、原因 → 无 | 移除该市场的 pair/seen 状态，有开放 episode 则以无 closure 的右删失关闭；其他市场不受影响。 |
| `Analysis::hard_boundary` <!-- source-fn: hard_boundary@1216 --> | 1216 | 原因 → 无 | 市场表为空直接返回，否则计一次硬边界并取走全部状态，逐个将开放 episode 右删失；非开放状态也清除以重置左边界判断。 |
| `Analysis::close_episode` <!-- source-fn: close_episode@1229 --> | 1229 | 开放区间、可选 closure、删失标记/原因 → 无 | 用接收时间 checked_sub 计算可见区间，只有非左右删失才填 duration；无 closure 下界仅到 last_below。更新闭合/删失统计并生成输出，左删失且无其他原因时写 input_left_boundary，容量始终 None。 |
| `Analysis::output_observation` <!-- source-fn: output_observation@1296 --> | 1296 | pair、role → 输出观测 | 复制来源、市场标签、价格/hash和证据 tier，计算定点 sum/edge 与指纹字符串；direct_top_size 和 gross_edge_capacity 一律不填，避免把变动 size 当顶档深度。 |
| `Analysis::metadata` <!-- source-fn: metadata@1334 --> | 1334 | condition、a/b → MarketMetadata | 无 catalog 条目返回默认空字段；有则按 asset_id 对齐 outcome 标签并复制描述，不校验交易机会可执行性。 |
| `Analysis::print_summary` <!-- source-fn: print_summary@1353 --> | 1353 | `&self` → 无 | 向 stdout 打印 host、行数、pair、低价、episode 与删失计数；这是本次内存结果，不读取历史报告。 |
| `pair_observation` <!-- source-fn: pair_observation@1367 --> | 1367 | price_change、recv、来源 → `Result<Option<PairObservation>>` | 先对完整事件算指纹，再按 asset 字典序去重（后条覆盖前条）；恰好两种资产且最后条目均有 best_ask 才构造 pair，否则 Ok(None)。不要求 hash 存在，也不验证顶档数量。 |
| `event_fingerprint` <!-- source-fn: event_fingerprint@1402 --> | 1402 | pair → String | 将保存的 32 字节 fingerprint 转为十六进制，不重新计算事件或加入接收时间。 |
| `price_change_fingerprint` <!-- source-fn: price_change_fingerprint@1406 --> | 1406 | 完整事件 → `[u8;32]` | SHA-256 输入为长度前缀字段：market、timestamp、原顺序全部 change 的 asset/定点 price/size/side/可选 top/hash；缺 top 用 u64::MAX 哨兵。相同最佳 ask 但不同 size 等片段会产生不同指纹。 |
| `format_scaled` <!-- source-fn: format_scaled@1441 --> | 1441 | 定点 u64 → String | 以 SCALE 拆整数与六位小数并裁掉尾零，完全不经过浮点，允许表示两价格之和大于 1。 |

### 输出

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `duration_summary` <!-- source-fn: duration_summary@1480 --> | 1480 | episode 切片 → DurationSummary | 仅收集有 duration 的完整区间，排序后用 ceil(n*p/100)-1 取 p50/p90/p99，空集合返回 None；同时给 count/max/total，不把删失下界混入分位数。 |
| `write_outputs` <!-- source-fn: write_outputs@1519 --> | 1519 | 新目录、Analysis、组/文件结果 → `Result<()>` | create_dir 要求目录不存在，顺序排他创建五个输出，summary 根据 managed 组/原子/低价数给 strict_causal_status；写入输入摘要和 raw 证据警告。每步 IO/序列化/flush 失败均返回，目录可能已部分写入。 |
| `create_new_writer` <!-- source-fn: create_new_writer@1628 --> | 1628 | 路径 → BufWriter 或 IO 错误 | write + create_new 打开文件并包缓冲，已存在即失败，绝不截断旧文件。 |
| `write_json_lines` <!-- source-fn: write_json_lines@1636 --> | 1636 | writer、可序列化切片 → `Result<()>` | 逐项写紧凑 JSON 与换行，最后显式 flush；序列化、write_all、最终缓冲落盘错误都传播。 |
| `write_pretty_json` <!-- source-fn: write_pretty_json@1645 --> | 1645 | writer、可序列化值 → `Result<()>` | 写格式化 JSON、末尾换行并显式 flush，避免 Drop 吞掉最后写入失败。 |

### 内嵌测试与辅助函数

以下均为 `tests` 模块，不是生产入口；断言或 fixture IO 失败通常 unwrap/expect panic。

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `tests::buffered_output_propagates_final_write_failures` <!-- source-fn: buffered_output_propagates_final_write_failures@1661 --> | 1661 | 无 → 测试 | 把失败 writer 包在 BufWriter，分别调用两种 JSON 输出器，断言最终 flush 引发的 injected write 错误可见。 |
| `tests::FailedWrite::write` <!-- source-fn: write@1665 --> | 1665 | buffer → IO 错误 | 嵌套测试实现不写任何字节，总返回注入的 other 错误，模拟最终缓冲写失败。 |
| `tests::FailedWrite::flush` <!-- source-fn: flush@1669 --> | 1669 | 无 → Ok(()) | 底层 flush 自身成功，让测试定位到 BufWriter 排空时调用 write 的错误，而非直接 flush 错误。 |
| `tests::TestDirectory::new` <!-- source-fn: new@1684 --> | 1684 | 无 → 临时目录包装 | 用进程 ID 和原子序号在系统临时目录 create_dir，创建失败 panic；不使用业务数据目录。 |
| `tests::Drop for TestDirectory::drop` <!-- source-fn: drop@1693 --> | 1693 | `&mut self` → 无 | 递归删除该测试创建的目录，失败 unwrap panic。 |
| `tests::closed_epoch_fixture` <!-- source-fn: closed_epoch_fixture@1698 --> | 1698 | raw kind → 目录守卫、manifest 路径 | 创建受管目录、started 标记、raw/index/journal 文件及正确摘要/字节清单，允许替换 raw kind 以测试拒绝旧协议；写盘错误 panic。 |
| `tests::price` <!-- source-fn: price@1771 --> | 1771 | 字符串 → Price | 解析定点测试价格，非法值 unwrap panic。 |
| `tests::size` <!-- source-fn: size@1775 --> | 1775 | 字符串 → Size | 解析测试数量，非法值 panic，不涉及实际盘口容量。 |
| `tests::source` <!-- source-fn: source@1779 --> | 1779 | 行号 → SourceLocation | 构造 file_id=0、无 segment、event_ordinal=0 的固定测试来源。 |
| `tests::pair` <!-- source-fn: pair@1788 --> | 1788 | recv、两 ask → PairObservation | 构造固定 condition/a/b/hash 与来源，以 recv 的低字节填测试指纹；不调用真实指纹算法。 |
| `tests::recording` <!-- source-fn: recording@1805 --> | 1805 | recv、两 ask → RecordingLine | 构造双资产 sell change 的单事件 WS envelope，便于经 process_record 测接收时间边界。 |
| `tests::analysis` <!-- source-fn: analysis@1827 --> | 1827 | 无 → Analysis | 创建空 catalog、默认 gap 的 test 分析器并开始 continuity_unproven fixture 组。 |
| `tests::strict_less_than_one_and_equality_closes_episode` <!-- source-fn: strict_less_than_one_and_equality_closes_episode@1834 --> | 1834 | 无 → 测试 | 首个 0.99 左删失，随后恰等于 1 关闭；断言只有一次低价观测、duration 空但可见下界为 15。 |
| `tests::transition_from_normal_produces_exact_closed_duration` <!-- source-fn: transition_from_normal_produces_exact_closed_duration@1847 --> | 1847 | 无 → 测试 | 从正常 pair 到两次同接收时刻低价再回正常，断言完整 duration=7、低价计数=2 且 min_sum=0.99。 |
| `tests::boundary_right_censors_and_does_not_bridge` <!-- source-fn: boundary_right_censors_and_does_not_bridge@1860 --> | 1860 | 无 → 测试 | 组尾切断开放区间，下一组正常报价不能关闭旧区间；断言右删失、无 duration、下界到最后低价且原因保留。 |
| `tests::receive_time_regression_censors_and_does_not_bridge` <!-- source-fn: receive_time_regression_censors_and_does_not_bridge@1879 --> | 1879 | 无 → 测试 | 经记录入口制造 20→15 倒退，断言旧 episode 右删失、回归计数为 1，新时间段独立形成 duration=1。 |
| `tests::receive_gap_above_limit_censors_open_episode` <!-- source-fn: receive_gap_above_limit_censors_open_episode@1908 --> | 1908 | 无 → 测试 | 相邻录制行超过 5 秒阈值，断言 global_receive_gap 切断开放区间并增加 long_gap 计数。 |
| `tests::interleaved_markets_keep_independent_episodes` <!-- source-fn: interleaved_markets_keep_independent_episodes@1930 --> | 1930 | 无 → 测试 | 两市场观测交错、分别进入/离开低价，断言产生两个独立 episode，不把同一全局流混成一个市场区间。 |
| `tests::pair_parser_sorts_assets_without_claiming_unverified_top_size` <!-- source-fn: pair_parser_sorts_assets_without_claiming_unverified_top_size@1945 --> | 1945 | 无 → 测试 | 输入 b/a 逆序 change，断言 a/b 排序与 sum=990000；即使 change 有 size，输出直接顶档数量和容量仍为 None。 |
| `tests::missing_ask_or_third_asset_is_not_an_atomic_pair` <!-- source-fn: missing_ask_or_third_asset_is_not_an_atomic_pair@1981 --> | 1981 | 无 → 测试 | 分别构造一侧缺 ask 和三个资产的事件，断言 pair parser 都返回 None。 |
| `tests::incomplete_pair_event_censors_an_open_episode` <!-- source-fn: incomplete_pair_event_censors_an_open_episode@2010 --> | 2010 | 无 → 测试 | 开放低价区间后喂单资产事件，断言仅该市场 episode 以 incomplete_pair_event 右删失。 |
| `tests::duplicate_event_fingerprints_receive_stable_occurrences` <!-- source-fn: duplicate_event_fingerprints_receive_stable_occurrences@2039 --> | 2039 | 无 → 测试 | 连续输出两个同 fingerprint 的机会，断言 occurrence 为 0、1，不丢弃重复内容。 |
| `tests::non_candidate_history_does_not_accumulate_fingerprint_state` <!-- source-fn: non_candidate_history_does_not_accumulate_fingerprint_state@2053 --> | 2053 | 无 → 测试 | 处理 10000 条不同指纹但 sum=1 的正常观测，断言无输出且 occurrence 映射为空，避免普通历史累计指纹内存。 |
| `tests::fingerprint_distinguishes_same_top_different_change_fragments` <!-- source-fn: fingerprint_distinguishes_same_top_different_change_fragments@2065 --> | 2065 | 无 → 测试 | 保持 market/time/top 相同，只改一个 change 的 size，断言完整事件 SHA 不同。 |
| `tests::real_raw_segment_manifest_shape_is_accepted` <!-- source-fn: real_raw_segment_manifest_shape_is_accepted@2097 --> | 2097 | 无 → 测试 | 用 raw_segment fixture 验证受管清单被接受、tier 为 managed_closed 且段号为 0；不是 strict-causal 成功测试。 |
| `tests::obsolete_raw_manifest_kind_is_rejected` <!-- source-fn: obsolete_raw_manifest_kind_is_rejected@2106 --> | 2106 | 无 → 测试 | 将 kind 改为旧 raw，断言读取清单失败并报告 unknown epoch file kind。 |
| `tests::scaled_formatter_never_uses_floating_point` <!-- source-fn: scaled_formatter_never_uses_floating_point@2113 --> | 2113 | 无 → 测试 | 检查零、最小刻度、0.99、整数 1 及大于 1 值的精确字符串和裁尾零。 |

## 阅读与验证提示

- 仅列本地命令：`cargo test -p pm-orderbook --example analyze_binary_ask_efficiency`；运行工具可用 `cargo run -p pm-orderbook --example analyze_binary_ask_efficiency -- --host sample --output-dir /tmp/new-ask-report --recording <本地录制文件>`，需换成实际已有只读输入和不存在的输出目录。
- [hash 分析器](analyze_hash_failures.rs.md) 研究完整 summary 的反事实匹配，和本工具的 ask 原子观测不是同一证据。
- 不把输出 edge 当净利润；费用、数量、撮合时序和实际执行均未建模。受管封存不等于在线镜像同步证明；不要用 manifest tier 替代 index/journal 的因果资格审查。
