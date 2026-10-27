# `crates/pm-validator/src/main.rs`

源码：[main.rs](../../../../../crates/pm-validator/src/main.rs)，基线 `c676e9e`。

## 职责与关联

这是 `pm-validator` 可执行程序入口，不是校验规则本身：解析配置，创建 Redis/CLOB 读者、`MirrorValidator`、原始历史与 JSONL writer，按轮验证资产，并调度可选的 reference-fork 回溯证明。依赖同 crate 的 `report`、`evidence_io`、`retirement` 与 `reconciliation` 实现；本文件末尾是二进制内嵌回归测试。

原始 validation 总是先追加到主 JSONL；证明候选、PENDING 诊断、终态和派生 summary 追加到另一文件。证明不会覆盖历史 DRIFT、改写原始 verdict 或降低 strict/soak 标准。stdout 只输出并 flush summary，错误和诊断走 stderr。

### 配置优先级与运行周期

- 普通单值参数先读 `PM_VALIDATOR_*`，再应用 CLI，最后使用内置默认；但环境值在 CLI 前即被解析，非法环境值不会因为后续 CLI 覆盖而获救。资产列表是环境列表与重复 CLI 资产的累加，最终排序去重，不是替换。
- 每个 freshness 维度独立选择：专用 CLI > 旧 `--freshness-ms` > 专用环境变量 > 旧 `PM_VALIDATOR_FRESHNESS_MS` > 默认。与选项出现顺序无关；使用旧值会警告。exchange 默认 10000ms，publication 默认 150000ms。
- catalog 与静态资产互斥。catalog source 只允许 ASCII 字母数字及 `._-`，成员以成功读取的 catalog 为准；初始化失败保留空列表，每轮失败保留最后有效集合，但把本轮刷新失败记入 history，不伪装为健康。
- 每轮先读 source identity（失败只失去 retire 授权上下文），再读 catalog；冻结本轮 expected assets，逐个 inspect，附加 catalog retirement 检查，再完整结束 round。退休证据失败只记诊断，不改变 catalog 成员、不掩盖校验失败。
- validation tick 立即开始，默认间隔 30000ms；summary tick 延后默认 60000ms 开始；均跳过错过的 tick。证明 retry tick 独立为 250ms，无须等新 validation。
- `--max-run-secs` 默认 0（禁用）。达到软限制后不接纳新候选，但继续写原始观测、保留旧候选的 convergence、重试与过期处理；仅在完整轮边界且至少完成一轮、open/queued 都空时结束。候选 deadline 到点即过期。`--once` 完成一轮即退出，不承诺等待后续轮收敛；普通信号退出也走 worker 关闭和最终汇总。

## 主要类型与约束

| 类型/常量 | 含义与约束 |
|---|---|
| `Cli` / `CliCommand` | 保存静态资产或 catalog、端点、文件、周期、两维 freshness、race tolerance、超时、可选证明配置及 once；命令区分 Help 与 Run。race window 可为 0，周期/freshness/超时要求正数。 |
| `ReferenceForkCli` | 仅显式指定 proof output 才启用；要求 catalog、绝对 evidence root、不同于原始 output 的路径、正 pending/scan/age/attempt 上限，retry max 不小于 base。路径不同检查是 `PathBuf` 相等性检查，不是文件系统同一性证明。 |
| `ReferenceProofRetryPolicy` / `ReferenceProofAttemptState` | 每 candidate 独立的失败次数、实际文件扫描次数、下次重试时间及最后原因；指数退避使用饱和算术。默认 base=1000ms、max=60000ms、实际扫描最多 1 次。负预检不扣扫描次数。 |
| `ReferenceForkRuntime` | tracker 与 append-only writer，加 bounded job channel、单异步 worker、unbounded completion channel；集合分别跟踪 open、queued/in-flight，以及冻结的 candidate/convergence/producer-root locator、deadline、重试、诊断。默认 pending=16、单证明 scan budget=64GiB、pending age=12h、gate freshness=90000ms。扫描预算含 acquisition 和稳定前缀独立重读，由下游 adapter 执行。 |
| `ReferenceProofJob` / `ReferenceProofCompletion` | job 冻结候选、第一次 exact convergence 及候选 producer/root；completion 关联 candidate id 与 proof attempt/构造错误。晚到或已过期结果不能复活候选。 |
| `ReferenceDiagnosticState` | 各 stage 最后 fingerprint、worker completion 计数、已写进度数；每候选最多 32 条 PENDING 进度，终态仍写最终诊断。 |
| `CatalogAssetReader` | 带重连能力的 Redis client、source 与 publication freshness；不缓存自己的额外成员集。 |

## 函数逐项说明

### 生产入口、调度与证明状态

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `ReferenceProofAttemptState::ready` <!-- source-fn: ready@123 --> | 123 | 当前毫秒 → bool | 到达 `next_retry_at_ms` 即可重试，等号允许；不改变状态。 |
| `ReferenceProofAttemptState::record_pending` <!-- source-fn: record_pending@127 --> | 127 | 时间、原因、是否扫描、policy → decision | 更新最后原因；仅实际启动扫描才累加 scan attempts，到上限立即 exhausted。其余失败累加并计算 `base × 2^(failures-1)`、限制在 max，饱和计算 retry 时间。 |
| `retain_first_convergence` <!-- source-fn: retain_first_convergence@196 --> | 196 | map、candidate id、惰性构造器 → Option convergence | 已有收敛则直接克隆，连构造器都不再运行；首次成功才保存，确保所有重试绑定同一原始收敛观测。 |
| `proof_job_ready` <!-- source-fn: proof_job_ready@212 --> | 212 | open/queued/attempt/deadline、id、时间 → bool | 必须仍 open、未到 deadline、不在队列且退避已结束；没有 attempt 状态视为初次可调度。 |
| `candidate_completion_allowed` <!-- source-fn: candidate_completion_allowed@227 --> | 227 | open、deadline、id、时间 → bool | 仅有明确 deadline 且 `now < deadline` 的 open 候选可接收结果；缺失 deadline 也拒绝。 |
| `expired_candidate_ids` <!-- source-fn: expired_candidate_ids@239 --> | 239 | deadline map、时间 → id 列表 | 收集 `now >= deadline` 的候选，按 BTreeMap 顺序返回，供后续终态写入。 |
| `CatalogAssetReader::connect` <!-- source-fn: connect@280 --> | 280 | Redis URL、source、timeout、freshness → Result reader | 创建 Redis 读者并保存 freshness 毫秒，转换溢出取最大值；配置/客户端构造错误向上传播。 |
| `CatalogAssetReader::read_assets` <!-- source-fn: read_assets@294 --> | 294 | self → Result 资产列表 | 调用带 schema/source/freshness 校验的 catalog observation API，只返回资产；读取/解码错误不吞掉。 |
| `CatalogAssetReader::read_round` <!-- source-fn: read_round@302 --> | 302 | self → Result(资产, 可选 retire 上下文) | identity 读取错误转 None，但 catalog 必须成功；成功时以同次 catalog 与可用 identity 构建退休上下文，不能让 identity 错误影响成员权威。 |
| `ReferenceForkRuntime::new` <!-- source-fn: new@320 --> | 320 | config、Redis/source/run 信息 → Result runtime | append/create 证明文件，建立 bounded 工作队列并启动单 worker，逐 job 构建 observation、调用 `prove_reference_fork`，回传 completion；I/O/客户端初始化错误失败。worker 在结果接收端关闭后退出。 |
| `ReferenceForkRuntime::observe_validation` <!-- source-fn: observe_validation@390 --> | 390 | 原始 event 与 inspection → Result<()> | tracker 筛选候选，不合资格仅 stderr 诊断；候选先写审计，再检查容量，超限记 unresolved，否则保存 open、创建 deadline 并冻结可用 producer/root locator。 |
| `ReferenceForkRuntime::queue_convergences` <!-- source-fn: queue_convergences@439 --> | 439 | event、inspection → Result<()> | 遍历该资产仍 open 的候选，保留第一次通过严格准入的收敛并记录接受/拒绝进度。冻结 candidate 与 locator，缺 locator 的首次收敛直接 unresolved，最后尝试投递 ready jobs。 |
| `ReferenceForkRuntime::queue_ready_retries` <!-- source-fn: queue_ready_retries@520 --> | 520 | now → Result<()> | 先过期候选，再选 ready 且材料齐全的 immutable jobs 用 `try_send` 投递；队列满仅记进度并等待 tick，worker 关闭则 unresolved，成功标记 queued。 |
| `ReferenceForkRuntime::expire_pending_candidates` <!-- source-fn: expire_pending_candidates@595 --> | 595 | now → Result<()> | 对所有到期候选追加 `proof_pending_deadline_exceeded` unresolved 并清理状态，写入失败传播。 |
| `ReferenceForkRuntime::drain_results` <!-- source-fn: drain_results@607 --> | 607 | completion channel → Result<()> | 非阻塞读取结果，先过期并拒绝迟到结果；成功证明按两种分类记 reconciled。重放/伪证原因记 invalid，不可恢复缺证记 unresolved，其余退避；scan limit 直接 unresolved，非法 job invalid，并保留限长失败诊断。 |
| `ReferenceForkRuntime::defer_or_exhaust` <!-- source-fn: defer_or_exhaust@741 --> | 741 | id、reasons、scan 标志 → Result<()> | 更新该候选 attempt 状态，未耗尽则 stderr 输出 retry 时间；扫描次数耗尽追加包含最后原因的 unresolved。 |
| `ReferenceForkRuntime::record_terminal` <!-- source-fn: record_terminal@776 --> | 776 | id、status、reasons、可选 proof → Result<()> | tracker 验证并生成终态，附加扫描/重试/收敛/deadline/进度诊断，先追加记录，再删除全部候选本地状态；错误传播，不静默丢审计。 |
| `ReferenceForkRuntime::write_progress` <!-- source-fn: write_progress@818 --> | 818 | id、stage、reasons、detail → Result<()> | fingerprint 按 stage 去重（忽略普通 detail 差异），保留最后原因；达到 32 条后不再写 PENDING，但终态仍能看到最后 fingerprint。其余经 tracker 生成追加进度。 |
| `ReferenceForkRuntime::write_summary` <!-- source-fn: write_summary@850 --> | 850 | 原始 summary → Result<()> | 用 tracker 生成派生 reconciliation summary 并追加，不替换 raw summary。 |
| `ReferenceForkRuntime::stop_worker` <!-- source-fn: stop_worker@856 --> | 856 | self → async Result<()> | 丢 sender 后等待 worker 把已排任务跑完，join 错误记 stderr；drain completion，余下 open 以 stopped-before-proof unresolved 收尾。不是强制中断文件扫描。 |
| `reference_fork_observation` <!-- source-fn: reference_fork_observation@876 --> | 876 | candidate → Result observation | 从候选不可变 inspection 提取 snapshot、REST、view version、publication 与链；任一必要材料缺失返回字符串错误，不读新 Redis 替代历史。 |
| `reference_fork_convergence` <!-- source-fn: reference_fork_convergence@906 --> | 906 | candidate、event、inspection → Result convergence | 要求同 run 后续 sequence/round、event/outcome 一致、fresh Exact 且内容 Exact、双源可信、三 hash 一致、top/snapshot/REST 身份时间绑定及严格更高 timestamp；失败给稳定准入原因，成功冻结 REST 与 view version。 |
| `compare_decimal_timestamps` <!-- source-fn: compare_decimal_timestamps@980 --> | 980 | 两字符串 → Option Ordering | 用 u128 数值比较，非法或溢出返回 None，不按字典序放行。 |
| `proof_reason_is_invalid` <!-- source-fn: proof_reason_is_invalid@984 --> | 984 | reason → bool | 枚举重放各阶段损坏、候选/REST 自验失败、前缀非法/仍授权和 retired archive 损坏等 invalid 原因；不把所有动态 gate 问题都永久判坏。 |
| `proof_reason_is_irrecoverable` <!-- source-fn: proof_reason_is_irrecoverable@1006 --> | 1006 | reason → bool | 识别 schema、raw/journal 缺口/损坏/barrier、候选歧义与前缀缺失/截断/分类不一致，表示继续重试也不能弥补现有证明区间。 |
| `proof_failure_terminal_status` <!-- source-fn: proof_failure_terminal_status@1024 --> | 1024 | reason 引用迭代器 → Option status | 任意 invalid 优先返回 Invalid，否则存在不可恢复原因则 Unresolved，其余 None 允许受限重试。 |
| `Cli::parse` <!-- source-fn: parse@1053 --> | 1053 | 进程 argv/env → Result command | 跳过 argv[0] 并调用可注入环境的解析器，返回 Help 或 Run。 |
| `Cli::parse_from` <!-- source-fn: parse_from@1057 --> | 1057 | 字符串参数、env reader → Result command | 先解析环境默认，再处理分离/等号形式 CLI，拒绝未知选项与互斥/不安全配置，最终排序去重资产并分别解析 freshness；错误以字符串返回。Help 在参数循环中提前返回，但之前的环境解析仍可能报错。 |
| `main` <!-- source-fn: main@1386 --> | 1386 | Tokio runtime → ExitCode | await run；成功返回 0，错误打印前缀诊断并返回失败码，校验 verdict 本身不是此处直接转换成退出码。 |
| `run` <!-- source-fn: run@1396 --> | 1396 | 无显式输入 → Result<()> | 解析 CLI 并把参数错误映射为 InvalidInput；Help 打印帮助即成功，其余转交运行循环。 |
| `run_limit_reached` <!-- source-fn: run_limit_reached@1407 --> | 1407 | limit、elapsed → bool | 0 禁用，否则 elapsed 等于或超过限制即到点；采用单调运行时长。 |
| `proofs_drained` <!-- source-fn: proofs_drained@1411 --> | 1411 | 可选 runtime → bool | 无 reconciliation 时立即视为 drained；启用时 open 和 queued/in-flight 必须同时为空。 |
| `record_validation` <!-- source-fn: record_validation@1417 --> | 1417 | history、writer、可选 runtime、round、inspection、准入闭包 → Result<()> | 始终先 record 并写 raw event；允许时才观察新候选，但无论是否允许都处理已有候选的 convergence 和 completion，保证软限制不擦除 DRIFT。 |
| `run_with_cli` <!-- source-fn: run_with_cli@1437 --> | 1437 | Cli → async Result<()> | 建立 reader/validator/append writer/history 和可选 worker，select 调度完整 round、summary、retry 与 shutdown。退出先停 worker，再给两份 JSONL 和 stdout 写一份 final；任何必需 I/O/初始化失败向上传播。 |

### 参数、输出与平台辅助

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `option_value` <!-- source-fn: option_value@1626 --> | 1626 | inline 值、参数迭代器、flag → Result String | 优先取 `--flag=value`，否则消耗下一个参数；没有值报告该 flag requires a value。 |
| `add_asset` <!-- source-fn: add_asset@1640 --> | 1640 | 可变列表、值 → Result<()> | trim 后拒绝空 ID，合法则追加；排序去重留给完整解析阶段。 |
| `split_assets` <!-- source-fn: split_assets@1649 --> | 1649 | 逗号字符串 → Vec String | trim 各项并丢弃空项，供环境与 `--assets` 共用。 |
| `resolve_freshness_dimension` <!-- source-fn: resolve_freshness_dimension@1658 --> | 1658 | 专用/旧 CLI、专用/旧 env、默认 → (u64,bool) | 按上述五级优先顺序选择单维值；bool 仅表示实际使用旧配置，非只要提供过旧参数就告警。 |
| `env_optional` <!-- source-fn: env_optional@1678 --> | 1678 | env reader、名称 → Result Option String | NotPresent 为 None，其他环境读取错误（如非 Unicode）保留错误，不当成未设置。 |
| `env_optional_millis` <!-- source-fn: env_optional_millis@1689 --> | 1689 | reader、名称 → Result Option u64 | 存在时按正毫秒解析，未设置为 None；用 transpose 传播错误。 |
| `env_millis` <!-- source-fn: env_millis@1698 --> | 1698 | reader、名称、默认 → Result u64 | 通过 env_u64 选择数值，再拒绝 0，包括默认值也受检查。 |
| `env_u64` <!-- source-fn: env_u64@1709 --> | 1709 | reader、名称、默认 → Result u64 | 缺失才使用默认；存在则严格 u64 解析，允许 0。 |
| `parse_millis` <!-- source-fn: parse_millis@1716 --> | 1716 | 名称、字符串 → Result u64 | 要求能解析 u64 且大于 0，错误包含配置名称。 |
| `parse_u64` <!-- source-fn: parse_u64@1724 --> | 1724 | 名称、字符串 → Result u64 | 拒绝负数、小数、溢出等非法整数，保留底层解析诊断。 |
| `invalid_input` <!-- source-fn: invalid_input@1730 --> | 1730 | message → io::Error | 包装为 InvalidInput，统一 CLI 失败进入运行错误链。 |
| `unix_timestamp_ms` <!-- source-fn: unix_timestamp_ms@1734 --> | 1734 | 系统时钟 → u64 | 取 Unix epoch 毫秒，时钟早于 epoch 或转换失败回退 0，不 panic。 |
| `write_summary_stdout` <!-- source-fn: write_summary_stdout@1742 --> | 1742 | summary → Result<()> | 序列化单行 JSON，锁 stdout 写换行并 flush；序列化或输出错误传播。 |
| `shutdown_signal`（Unix） <!-- source-fn: shutdown_signal@1751 --> | 1751 | OS 信号 → async io::Result<()> | 注册 SIGTERM 并与 Ctrl-C 竞争；注册/ctrl-c 错误返回给主循环。 |
| `shutdown_signal`（非 Unix） <!-- source-fn: shutdown_signal@1760 --> | 1760 | OS 信号 → async io::Result<()> | 仅 await Ctrl-C，与 Unix 版本互斥编译，不重复注册。 |

### 测试 helper 与回归

以下测试无业务返回值，断言/unwrap 失败即测试失败；使用临时文件或 loopback mock 的副作用只属于本地测试。`decode_catalog_assets` 虽在 tests 模块外，也仅在 cfg(test) 编译。

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `decode_catalog_assets`（cfg test） <!-- source-fn: decode_catalog_assets@1040 --> | 1040 | source、freshness、now、JSON → Result assets | 委托退休模块的 catalog decoder 并提取资产，保证测试复用生产校验而非另一套宽松解析。 |
| `tests::parse_cli` <!-- source-fn: parse_cli@1772 --> | 1772 | 参数切片、假环境 → Result Cli | BTreeMap 注入环境以隔离真实进程环境；意外 Help 当错误，便于直接检查配置字段。 |
| `tests::test_convergence` <!-- source-fn: test_convergence@1785 --> | 1785 | event id、时间 → convergence | 构造简单 REST 与由时间派生的序号/轮次/version，供冻结收敛与重试纯状态测试。 |
| `tests::run_limit_inspection` <!-- source-fn: run_limit_inspection@1808 --> | 1808 | timestamp、是否 mismatch → inspection | 生成自验 REST、可选改动买盘的 view 及对应可信 top/snapshot/hash/outcome/locator，构造真实可入候选的 DRIFT 或 Exact。 |
| `tests::convergence_diagnostics_preserve_existing_admission_guards` <!-- source-fn: convergence_diagnostics_preserve_existing_admission_guards@1853 --> | 1853 | 无 → () | 后续观测缺 locator 仍可用候选冻结 locator；同时验证 stale、错 condition、源不可信仍被各自 guard 拒绝，诊断不放宽准入。 |
| `tests::soft_run_limit_defaults_overrides_and_boundaries` <!-- source-fn: soft_run_limit_defaults_overrides_and_boundaries@1889 --> | 1889 | 无 → () | 验证默认禁用、env 与 CLI 覆盖/等号形式、非法值/缺值，以及 999ms 未到、1s 到点和 0 永不触发。 |
| `tests::soft_limit_keeps_raw_drift_and_drains_existing_convergence_retry_and_expiry` <!-- source-fn: soft_limit_keeps_raw_drift_and_drains_existing_convergence_retry_and_expiry@1933 --> | 1933 | 暂停 Tokio 时间 → async () | 用内存 raw writer、临时 proof JSONL 与假 channel 验证限制后仍记录两次 DRIFT但不新建候选，旧候选能收敛/重试/到期。还检查 stage fingerprint 去重、32 条上限、worker 次数、终态诊断和清理，queued 非空不能误判 drained。 |
| `tests::soft_limit_run_finishes_complete_rounds_with_one_flushed_final` <!-- source-fn: soft_limit_run_finishes_complete_rounds_with_one_flushed_final@2164 --> | 2164 | 暂停时间、loopback listener → async () | 故意不可用上游配短超时跑完整 run，验证两静态资产完整轮与恰好一条末尾 FINAL；再启用 catalog/proof，验证两个文件都恰有一个 FINAL，读取后删除临时文件。 |
| `tests::validator_deployment_rolls_soft_runs_without_duplicate_stdout_logs` <!-- source-fn: validator_deployment_rolls_soft_runs_without_duplicate_stdout_logs@2263 --> | 2263 | 编译时嵌入配置 → () | 断言 systemd restart always、stdout null、stderr journal 及 env 软周期 108000 秒；只检验仓库配置，不代表任何机器当前部署状态。 |
| `tests::replay_stage_failures_remain_terminal_invalid` <!-- source-fn: replay_stage_failures_remain_terminal_invalid@2284 --> | 2284 | 无 → () | 遍历 replay failed、root、before/after、tail、chain、response metadata/hash 原因，确认调度层不会将这些伪证错误降为重试。 |
| `tests::retired_archive_corruption_is_terminal_invalid_but_dynamic_gate_change_retries` <!-- source-fn: retired_archive_corruption_is_terminal_invalid_but_dynamic_gate_change_retries@2300 --> | 2300 | 无 → () | archive corruption 必须 Invalid，动态 GateChanged 则无立即终态，允许等 gate 收敛后有限重试。 |
| `tests::incomplete_or_ambiguous_prefix_evidence_is_terminal_unresolved` <!-- source-fn: incomplete_or_ambiguous_prefix_evidence_is_terminal_unresolved@2313 --> | 2313 | 无 → () | 歧义、分类不一致、前缀缺失/截断为终态 Unresolved；非法 metadata 与仍有效授权为 Invalid，区分缺证与反证。 |
| `tests::take_resp_command` <!-- source-fn: take_resp_command@2340 --> | 2340 | 可变字节缓存 → Option 命令参数 | 解析一条 RESP array of bulk strings，完整时 drain 已消费前缀；格式/数据不足返回 None，服务端可继续收包。 |
| `tests::take_resp_command::line_end` <!-- source-fn: line_end@2341 --> | 2341 | bytes、start → Option 索引 | 在后缀搜索 CRLF 并转换为原始偏移，用于 RESP 长度头边界。 |
| `tests::serve_redis_connection` <!-- source-fn: serve_redis_connection@2379 --> | 2379 | TcpStream、可选 catalog → async io::Result<()> | 累积/解析 RESP，对 CLIENT 回 OK，对 GET 可写 bulk catalog 后退出；None 模拟 GET 后断连，提前 EOF 或网络错误返回错误，其他命令回 ERR。 |
| `tests::serve_catalog_after_disconnect` <!-- source-fn: serve_catalog_after_disconnect@2417 --> | 2417 | listener、catalog → async Result usize | 连续接受两连接，首次不回复 catalog 断开，第二次成功返回，最终返回连接数 2。 |
| `tests::proof_retries_retain_the_first_exact_convergence` <!-- source-fn: proof_retries_retain_the_first_exact_convergence@2430 --> | 2430 | 无 → () | 两次构造不同收敛，确认 map 只保留第一份且再次调用不会替换 event id。 |
| `tests::proof_retry_state_uses_bounded_exponential_backoff` <!-- source-fn: proof_retry_state_uses_bounded_exponential_backoff@2445 --> | 2445 | 无 → () | 检查初次 delay、ready 等号边界、多次负预检达到 max delay、scan 不增加及 last reason 更新。 |
| `tests::proof_retry_state_bounds_expensive_scans_without_charging_preflight` <!-- source-fn: proof_retry_state_bounds_expensive_scans_without_charging_preflight@2471 --> | 2471 | 无 → () | 未扫描的 missing evidence 可退避且 scan=0，首个真正扫描在 max=1 时立即 exhausted。 |
| `tests::proof_retry_backoff_is_isolated_per_candidate` <!-- source-fn: proof_retry_backoff_is_isolated_per_candidate@2492 --> | 2492 | 无 → () | candidate-a 失败不能阻塞没有 attempt 的 candidate-b，防止全局 backoff 饥饿。 |
| `tests::autonomous_retry_selects_ready_jobs_without_a_new_validation` <!-- source-fn: autonomous_retry_selects_ready_jobs_without_a_new_validation@2511 --> | 2511 | 无 → () | 检查退避前后、queued 去重、非 open 拒绝及 deadline 前后；调度谓词不依赖新 validation。 |
| `tests::pending_candidate_deadline_is_inclusive_and_candidate_scoped` <!-- source-fn: pending_candidate_deadline_is_inclusive_and_candidate_scoped@2582 --> | 2582 | 无 → () | 分别验证两个候选独立过期，deadline 相等就列为 expired 且禁止接收 completion。 |
| `tests::split_freshness_defaults_match_validator_contract` <!-- source-fn: split_freshness_defaults_match_validator_contract@2613 --> | 2613 | 无 → () | 默认 CLI 与库的 exchange/publication 常量一致，且不产生 legacy 使用标志。 |
| `tests::specific_environment_values_override_legacy_per_dimension` <!-- source-fn: specific_environment_values_override_legacy_per_dimension@2628 --> | 2628 | 无 → () | 旧环境值同时填两维，专用环境值分别覆盖后 legacy 标志清除。 |
| `tests::specific_cli_overrides_legacy_cli_regardless_of_argument_order` <!-- source-fn: specific_cli_overrides_legacy_cli_regardless_of_argument_order@2653 --> | 2653 | 无 → () | 正反两种选项顺序得到相同 exchange 专用值，publication 仍由旧 CLI 覆盖专用 env。 |
| `tests::every_freshness_cli_rejects_zero` <!-- source-fn: every_freshness_cli_rejects_zero@2691 --> | 2691 | 无 → () | 三个 freshness CLI 都必须拒绝 0，并给大于零错误。 |
| `tests::catalog_source_is_authoritative_and_static_assets_are_mutually_exclusive` <!-- source-fn: catalog_source_is_authoritative_and_static_assets_are_mutually_exclusive@2703 --> | 2703 | 无 → () | catalog-only 配置允许启动时资产空；与静态资产混用必须报互斥错误。 |
| `tests::reference_fork_mode_is_explicit_bounded_and_catalog_scoped` <!-- source-fn: reference_fork_mode_is_explicit_bounded_and_catalog_scoped@2717 --> | 2717 | 无 → () | 用环境显式启用 reconciliation，并逐字段验证输出、root、freshness、pending、scan、age 与 retry policy 的传递。 |
| `tests::reference_fork_retry_defaults_are_resource_safe` <!-- source-fn: reference_fork_retry_defaults_are_resource_safe@2761 --> | 2761 | 无 → () | 固定检查 1s/60s/1 scan、64GiB、12h 默认值，避免资源限制无意膨胀。 |
| `tests::reference_fork_mode_rejects_unsafe_or_ambiguous_configuration` <!-- source-fn: reference_fork_mode_rejects_unsafe_or_ambiguous_configuration@2804 --> | 2804 | 无 → () | 拒绝缺 root、相对 root、无 catalog、同一 output、零容量/budget/age/attempt、max delay 小于 base 等配置。 |
| `tests::catalog_decode_is_sorted_deduplicated_and_fail_closed` <!-- source-fn: catalog_decode_is_sorted_deduplicated_and_fail_closed@2894 --> | 2894 | 无 → () | 检查成员排序去重，旧 schema、错误 source、stale 和未来 publication 统统拒绝。 |
| `tests::catalog_reader_reconnects_after_redis_disconnect` <!-- source-fn: catalog_reader_reconnects_after_redis_disconnect@2920 --> | 2920 | loopback mock → async () | 首次读失败后同一 reader 第二次自动重连成功，返回排序资产并确认服务端接了两连接。 |

## 阅读与验证提示

- 先联读 [纯证明器](reconciliation.rs.md) 与 [集成回归](../tests/reconciliation.rs.md)，再查源码 `evidence_io.rs` 的负预检、扫描预算与双读，以及 `retirement.rs` 的 catalog 退休授权。
- 本地验证命令（这里只列命令）：`cargo test -p pm-validator --bin pm-validator`、`cargo test -p pm-validator --test reconciliation`、`git diff --check`。二进制测试可能创建临时文件并监听本地随机端口，无须真实 Redis/CLOB 服务。
- 限制：软周期不是硬 deadline，现有候选可等待到 12h age，worker 正在运行时 shutdown 会等待它完成。JSONL append 不等同于系统级事务；任何写入错误都会使运行失败。此页只描述当前 checkout，不保证在线部署状态，也不把 reconciliation 当 strict 放行豁免。
