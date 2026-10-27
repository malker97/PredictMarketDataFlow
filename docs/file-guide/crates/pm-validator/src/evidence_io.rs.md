# `crates/pm-validator/src/evidence_io.rs`

源码：[evidence_io.rs](../../../../../crates/pm-validator/src/evidence_io.rs)；基线：`c676e9e`。

## 职责与关联

本文件是 reference fork 回溯验证的只读 I/O 边界：从 Redis 主节点取得退休归档和 source gate，在操作员允许的本地目录读取 raw/index/journal，再把稳定范围见证和精简的 replay 输入交给 `reconciliation.rs` 的纯验证器。`main.rs` 调用 `prove_reference_fork`，`lib.rs` 导出入口与 key helper；最终是否能证明由 `preflight_reference_fork` / `verify_reference_fork` 决定，不由“文件存在”或“扫描成功”决定。

读取协议为 `ROLE → G1 → A1 → preflight → scan → A2 → G2 → ROLE → lifecycle recheck → verify`。A1/A2 指 producer 与 root 因果序列定位的不可变退休归档，不是随时变化的 live view。扫描失败后仍尝试第二轮 Redis 读取，避免局部文件错误遮蔽主从切换；但任何一次后半段读取失败都会立即返回，不能理解为总能执行完全部读序列。所有结果不改写原始 validator observation。

文件内测试会创建、篡改、轮转并清理测试目录文件；生产代码只读文件、获取/释放用于检查的共享锁并查询 Redis，不发布 view、不修复历史。测试 fixture 与生产数据严格分开。

## 主要类型与约束

- `EVIDENCE_SCHEMA_VERSION = 1`；`RedisServerRole` 区分主、从和未知角色。`ReferenceRedisReadFuture` 是可注入、`Send` 的异步只读结果，trait 允许离线测试替代 Redis。
- `RetiredReferenceEvidenceDocument` 拒绝未知字段，包含 schema/source/producer、归档时间、view/root 序号及三个嵌套 JSON 字符串。外层精确字节以 SHA-256 绑定；身份不匹配保留给纯验证器判断，不擅自归类传输失败。格式损坏转成 schema=0 的有身份无内容记录，与 key 缺失不同。
- `ReferenceForkProofRequest` 固定 source、预期 producer/root、操作员 evidence root、总扫描字节上限、gate 新鲜度、原 observation 和 convergence。`ReferenceForkRuntimeStage` 给出失败阶段，`ReferenceForkRuntimeErrorCode` 给稳定机器码，detail 仅为诊断。`Unresolved` 不具备权威结论。
- `ReferenceForkProofAttempt.file_scan_started` 指是否进入阻塞扫描任务阶段；false 不等于完全没有文件 I/O，因为 `ScanSpec::from_request` 的路径/manifest 校验也会读文件。
- `EvidencePaths` 由本地允许根目录派生三种路径；Redis path 只是须精确相等的 hint，不能提供任意路径。legacy 使用根目录下 source 文件，managed 使用 `.pm-recording-v1/<source>/epochs/epoch-<20位epoch>-<run>/`。
- `EpochStartedManifest` / `EpochClosedManifest` 及逐文件 manifest 拒绝未知字段。start 绑定 source/epoch/run/时间/目录；close 绑定 start，要求 raw 分段从 0 连续且不超过 999999，index/journal 各一个，文件名只含一个普通路径组件，字节加总用 checked arithmetic，SHA-256 仅接受 64 位小写十六进制。
- `EpochBinding` 保留 start/close 的 device/inode/digest。未 close 的 managed epoch 必须持有活跃 producer 的排他 lease；检查共享锁应被阻塞，若能取得则无活跃 lease。关闭后校验全文件长度、换行、digest，并用 `ClosedFileFingerprint` 的 device/inode/len/mtime/ctime 抵御范围外同长改写。
- `ScanSpec` 固定 run、gap epoch、raw/journal persisted checkpoint、lineage root/max/tail 以及目标 asset/condition。root 必须正数且边界有序，checkpoint 不可落后 lineage。
- `ScanBudget` 对逻辑消费的采集、seek probe、闭文件剩余内容和稳定性复读字节统一扣费；它不是操作系统物理 I/O/预读字节计量器。路径阶段 manifest 的 `read_to_end` 不使用此预算，不能称为所有 I/O 的硬总限。
- `RangeCapture` 保存第一次区间身份、长度、行数、digest、字节边界及 raw 起始行；`StableRangeWitness` 保存第二次同范围校验结果。活动范围可接受范围外等长改动及末尾追加，已封闭文件不允许这些变化，中间 raw 分段还要求扫描终点就是 EOF。
- journal/index 检查 run 内全局连续序列（legacy 从 1，active managed 可精确 seek root；closed managed 从头检查序列并全文件 hash）。仅保留目标 lineage journal，以及 root/max、journal 引用或含目标事件的 raw，避免把其他资产全部常驻内存。raw 一直读取到 persisted checkpoint，不能在 lineage max 就停止，以免漏掉尚未 journal 的目标 WS 事件。
- replay 输入绑定三层：index 的 raw ID → segment/line → 精确 JSON 的 SHA-1；raw RecordingLine schema 与 WS frame/event ordinal；journal context 的 raw ID。最终状态机 replay 和缺失事件/链完整性判断在纯验证器中，本文件不替代它。

## 函数逐项说明

下列行号均为原始源码声明行；同名实现、平台条件编译分支和测试 helper 分开列出。

### Redis、协议入口与错误

| 函数 | 行号 | 输入 → 输出；行为、失败与副作用 |
|---|---:|---|
| `asset_reference_evidence_key` | 36 | asset 字符串 → live evidence key；保留 `{asset:…}` hash tag，不自行校验 ID。<!-- source-fn: asset_reference_evidence_key@36 --> |
| `retired_reference_evidence_key` | 42 | asset、producer、root 序号 → producer/root 作用域归档 key；用于两次读取同一退休材料，不查询 live key。<!-- source-fn: retired_reference_evidence_key@42 --> |
| `source_reference_evidence_health_key` | 54 | source → source 级 gate key；字符串拼接，无 Redis I/O。<!-- source-fn: source_reference_evidence_health_key@54 --> |
| `ReferenceEvidenceRedisReader::read_role` | 72 | `&self` → 角色 future；trait 声明要求可注入的只读角色检查，传输错误通过 `RedisReadError` 返回。<!-- source-fn: read_role@72 --> |
| `ReferenceEvidenceRedisReader::read_reference_gate` | 74 | source → 可缺失 gate future；借用同 lifetime，缺失与读取失败分别用 `None`、`Err` 表达。<!-- source-fn: read_reference_gate@74 --> |
| `ReferenceEvidenceRedisReader::read_retired_reference_asset` | 79 | source、producer、root、asset → 归档 asset future；协议用冻结 locator 重复读取，声明本身不做 I/O。<!-- source-fn: read_retired_reference_asset@79 --> |
| `RedisViewReaderClient::read_role` | 89 | client → 角色 future；执行只读 `ROLE` 后解码，命令或响应结构失败向上传播。<!-- source-fn: read_role@89 --> |
| `RedisViewReaderClient::read_reference_gate` | 96 | source → `Option<Gate>` future；GET 后反序列化，缺 key 为 None，坏 JSON 为带 gate decode 标签的读取错误。<!-- source-fn: read_reference_gate@96 --> |
| `RedisViewReaderClient::read_retired_reference_asset` | 114 | 冻结 locator → asset future；GET 归档，不存在返回默认空记录，存在但坏格式保留为 typed invalid，而非重试性缺失。<!-- source-fn: read_retired_reference_asset@114 --> |
| `invalid_retired_reference_asset` | 137 | 原 JSON 与预期身份 → 无 top/snapshot/evidence 的 asset；schema/root/time/version 置零、保留预期 source/producer，并以 SHA-256 区分坏字节。<!-- source-fn: invalid_retired_reference_asset@137 --> |
| `decode_retired_reference_asset_or_invalid` | 158 | JSON 与预期身份 → asset；成功走严格解码，任意解码错误折叠成 invalid 记录，不丢失“材料存在但损坏”的信息。<!-- source-fn: decode_retired_reference_asset_or_invalid@158 --> |
| `decode_retired_reference_asset` | 183 | JSON → `Result<ReferenceAssetRead>`；解析 deny-unknown 外层、hash 精确原文，再解析三个内嵌 JSON；预期身份参数未在此比较，实际归档身份留给 verifier。<!-- source-fn: decode_retired_reference_asset@183 --> |
| `decode_optional_json` | 214 | `Option<String>` 与诊断标签 → 泛型 `Option<T>`；None 原样保留，Some 解析失败带标签返回，不产生写入。<!-- source-fn: decode_optional_json@214 --> |
| `decode_redis_role` | 226 | Redis Value → 角色或读取错误；要求非空 array 的首项可转文本，大小写无关支持 master/primary 与 slave/replica，其余保存为 Other。<!-- source-fn: decode_redis_role@226 --> |
| `redis_value_text` | 242 | Redis Value → 可选字符串；仅接收 UTF-8 bulk/simple string，非法 UTF-8 或其他 RESP 类型为 None。<!-- source-fn: redis_value_text@242 --> |
| `ReferenceForkRuntimeErrorCode::code` | 301 | 错误枚举 → 静态 snake_case 码；穷举稳定诊断，不依赖系统错误字符串。<!-- source-fn: code@301 --> |
| `ReferenceForkRuntimeError::fmt` | 330 | error 与 formatter → 格式化结果；输出 code、stage、detail，错误仅来自 formatter。<!-- source-fn: fmt@330 --> |
| `ReferenceForkProofAttempt::before_scan` | 358 | proof result → attempt；标记未进入扫描任务，不修改结果。<!-- source-fn: before_scan@358 --> |
| `ReferenceForkProofAttempt::after_scan` | 365 | proof result → attempt；即使任务或复核失败仍标记已开始昂贵扫描阶段。<!-- source-fn: after_scan@365 --> |
| `prove_reference_fork` | 374 | reader 与完整请求 → attempt；按主节点双读协议执行 preflight、spawn_blocking 扫描、后半读和 epoch 复核，最后调用纯 verifier。读错/非主/时钟/路径/扫描/任务失败均 fail closed；preflight 不通过不启动扫描任务，扫描失败仍先做后半读，不改原 observation。<!-- source-fn: prove_reference_fork@374 --> |
| `unix_timestamp_ms` | 527 | 无输入 → Unix 毫秒或结构化错误；超大毫秒饱和到 u64::MAX，系统时间早于 epoch 返回 Verification/ClockInvalid。<!-- source-fn: unix_timestamp_ms@527 --> |
| `require_primary` | 540 | reader、当前 stage → `Result<()>`；只允许 Primary，其余角色为 RedisNotPrimary，查询失败转 RedisRead。<!-- source-fn: require_primary@540 --> |
| `redis_runtime_error` | 555 | stage 与 RedisReadError → runtime error；统一 RedisRead code，保留错误文本。<!-- source-fn: redis_runtime_error@555 --> |
| `runtime_error` | 566 | stage/code/detail → 结构化错误；只构造数据，无 I/O、无隐式重试。<!-- source-fn: runtime_error@566 --> |

### 路径、epoch 身份与 lease

| 函数 | 行号 | 输入 → 输出；行为、失败与副作用 |
|---|---:|---|
| `ClosedFileFingerprint::capture` | 615 | metadata → fingerprint 或错误；Unix 读取设备、inode、长度及 mtime/ctime 纳秒，非 Unix 明确拒绝闭文件证据。<!-- source-fn: capture@615 --> |
| `ClosedFileFingerprint::check` | 642 | 原指纹、新 metadata、路径 → `Result<()>`；任一字段不等即 FilePrefixChanged，可捕获 replay 范围外同长变动。<!-- source-fn: check@642 --> |
| `ScanSpec::from_request` | 674 | 请求与 A1 → scan spec；验证 source、正预算、evidence、派生路径与 Redis hint，要求完整正数且有序的 lineage/checkpoint。复制目标 ID、run/gap 与 persisted 边界，缺字段/不合法返回明确错误，路径处理可能读 manifest。<!-- source-fn: from_request@674 --> |
| `missing_lineage` | 730 | 无输入 → PathValidation/MissingEvidence；供四个必需 lineage 边界缺失时统一使用。<!-- source-fn: missing_lineage@730 --> |
| `validate_source` | 738 | source → `Result<()>`；仅允许 1–64 个 ASCII 字母数字、减号或下划线，拒绝空串、斜杠、点及 Unicode。<!-- source-fn: validate_source@738 --> |
| `tests-only evidence_paths` | 755 | root/source → legacy paths；先校验 root，再派生名称，测试 helper 不单独调用 source 校验。<!-- source-fn: evidence_paths@755 --> |
| `validate_evidence_root` | 760 | root → `Result<()>`；要求绝对规范路径、无 CurDir/ParentDir、无 symlink 组件、canonicalize 不改变路径且为目录，否则返回路径阶段错误。<!-- source-fn: validate_evidence_root@760 --> |
| `legacy_evidence_paths` | 804 | root/source → 三个固定文件路径；closed/epoch 均 None，仅构造、不检查存在性。<!-- source-fn: legacy_evidence_paths@804 --> |
| `evidence_paths_for_document` | 859 | root/source/evidence → paths；提取 producer 与 raw base hint，委托完整 epoch 路径校验。<!-- source-fn: evidence_paths_for_document@859 --> |
| `evidence_paths_for_hint` | 872 | root/source/run/raw hint → paths；允许精确 legacy 路径，否则校验 run 字符、20 位正 epoch 目录和本地推导 raw 路径。读取并绑定严格 start/可选 close manifest，close 缺失要求 active lease，拒绝错误身份、路径、JSON 和 I/O。<!-- source-fn: evidence_paths_for_hint@872 --> |
| `recheck_epoch` | 1027 | 已绑定 paths → `Result<()>`；先复查全部 closed 文件指纹，再重读 start/close 校验 device/inode/digest，活动 epoch 重新检验 lease。关闭状态出现/消失、manifest 替换、父路径 symlink 或文件变化均拒绝。<!-- source-fn: recheck_epoch@1027 --> |
| `read_path_validated_file` | 1084 | path/root → 全字节与仍打开的 File；校验普通规范文件后比对打开前后路径与句柄身份、读后长度，防 manifest 读取换绑。整文件读入内存且不受 ScanBudget 约束，不应称无上限输入已被预算限制。<!-- source-fn: read_path_validated_file@1084 --> |
| `validate_closed_epoch_manifest` | 1128 | close/start/paths/epoch_dir → 文件期望映射；校验同身份、时间、总大小及角色唯一性、连续 raw 段、路径名和 digest 格式，打开各文件捕获指纹。这里只绑定 manifest 声明，实际全文件长度/hash 由扫描阶段验证。<!-- source-fn: validate_closed_epoch_manifest@1128 --> |
| `invalid_closed_manifest` | 1240 | detail → PathValidation/InvalidRecording；统一 close 内容错误，不执行文件读取。<!-- source-fn: invalid_closed_manifest@1240 --> |
| `valid_sha256` | 1248 | 文本 → bool；长度严格为 64 且只允许 0–9/a–f，不接受大写或非十六进制。<!-- source-fn: valid_sha256@1248 --> |
| `safe_relative_file_name` | 1255 | 相对文本 → bool；Path 组件必须恰为一个 Normal，拒绝父路径/绝对路径/多组件，不负责业务角色文件名匹配。<!-- source-fn: safe_relative_file_name@1255 --> |
| `require_active_epoch_lease` | 1260 | 已打开 start file/path → `Result<()>`；验证路径与句柄一致后试共享锁，WouldBlock 才表示 producer lease 活跃并复核身份。成功取得锁会立即解锁且返回 InvalidRecording；锁或 metadata 错误向上传播。<!-- source-fn: require_active_epoch_lease@1260 --> |
| `try_lock_manifest_shared`（Unix） | 1323 | file → `io::Result<bool>`；共享锁成功 true、WouldBlock false，其他锁错误保留。<!-- source-fn: try_lock_manifest_shared@1323 --> |
| `try_lock_manifest_shared`（非 Unix） | 1332 | file → Unsupported；该平台不声称支持 epoch lease。<!-- source-fn: try_lock_manifest_shared@1332 --> |
| `unlock_manifest`（Unix） | 1340 | file → `io::Result<()>`；释放检查时取得的锁，系统错误保留。<!-- source-fn: unlock_manifest@1340 --> |
| `unlock_manifest`（非 Unix） | 1345 | file → Unsupported；不提供伪成功的 unlock。<!-- source-fn: unlock_manifest@1345 --> |
| `reject_symlink_components` | 1352 | path → `Result<()>`；逐组件 symlink_metadata，跳过根/平台前缀，任一 symlink 为 UnsafeEvidencePath，缺失/权限错误也 fail closed。<!-- source-fn: reject_symlink_components@1352 --> |
| `validate_redis_paths` | 1377 | evidence 与派生 paths → `Result<()>`；raw base/index/journal 三个 hint 都须绝对且精确相等，否则 EvidencePathMismatch，不跟随 Redis 指向其他文件。<!-- source-fn: validate_redis_paths@1377 --> |
| `path_runtime_error` | 1402 | code/path/io error → PathValidation 错误；追加路径上下文，保留指定机器码。<!-- source-fn: path_runtime_error@1402 --> |

### 有界采集、raw/journal 与稳定性见证

| 函数 | 行号 | 输入 → 输出；行为、失败与副作用 |
|---|---:|---|
| `ScanBudget::new` | 1423 | limit → budget；剩余额度等于 limit，两阶段计数归零，初始为 acquisition。<!-- source-fn: new@1423 --> |
| `ScanBudget::charge` | 1432 | 字节数与可变 budget → `Result<()>`；先检查 remaining，超限不扣款即返回 ScanLimitExceeded，成功更新余额和当前阶段计数。<!-- source-fn: charge@1432 --> |
| `ClosedFileScan::new` | 1475 | 文件期望 → scanner；初始化 SHA-256、累计长度和末字节，不读取文件。<!-- source-fn: new@1475 --> |
| `ClosedFileScan::update` | 1484 | path/字节 → `Result<()>`；checked 累计字节、更新 hash 与最后字节，溢出为 InvalidRecording，调用方负责预算。<!-- source-fn: update@1484 --> |
| `ClosedFileScan::finish` | 1494 | reader/budget/path/初 metadata → `Result<()>`；把未消费尾部读到 EOF 并计费，复核完整文件指纹与路径身份，再比较 manifest 长度、JSONL 换行与 SHA-256。尾部虽不参加 replay，也不能逃过完整性或预算校验。<!-- source-fn: finish@1494 --> |
| `closed_file_scan` | 1554 | spec/path/metadata → 可选 closed scanner；活动/legacy 无 closed map 时 None，有 map 则必须包含本次需要的文件且指纹相等，否则拒绝。<!-- source-fn: closed_file_scan@1554 --> |
| `scan_reference_evidence` | 1579 | spec → evidence scan；调用带计量版本并丢弃 budget，仅传播扫描结果/错误。<!-- source-fn: scan_reference_evidence@1579 --> |
| `scan_reference_evidence_measured` | 1585 | spec → `(scan,budget)`；先复核 epoch 和路径，再 journal→index/raw 采集，共享预算复读各范围，最后复核 epoch。成功输出区间见证、声明边界内连续 coverage 和精简 replay 记录，并不直接给出 fork 已证明结论。<!-- source-fn: scan_reference_evidence_measured@1585 --> |
| `ScanSpec::evidence_root` | 1648 | spec → raw base 的父目录；依赖派生路径有 parent 的内部不变式，违反时 expect panic。<!-- source-fn: evidence_root@1648 --> |
| `validate_evidence_file` | 1657 | path/root → `Result<()>`；要求普通非 symlink、canonicalize 等于自身且在 root 内，拒绝逃逸与异常元数据。<!-- source-fn: validate_evidence_file@1657 --> |
| `scan_index_and_raw` | 1693 | spec/journal 引用 ID 集合/budget → index+raw scan；active managed 精确 seek root，其余从头读，校验 schema/run、连续 ID、递增物理位置及 managed 段/行连续性。逐映射读到 raw persisted checkpoint、检查 gap epoch，保留边界/引用/目标事件，跨段前要求旧段 EOF；缺行、乱序、空范围、digest 等错误 fail closed。<!-- source-fn: scan_index_and_raw@1693 --> |
| `scan_journal` | 1866 | spec/budget → JournalScan；同样按模式定位 root 并检查直到 journal checkpoint 的全局因果连续性。只保留目标 asset 在 root..tail 的 journal 与 context raw IDs，同时捕获稳定范围，闭文件仍全 EOF hash。<!-- source-fn: scan_journal@1866 --> |
| `context_raw_id` | 1981 | WS/REST causal context → raw_record_id；穷举两种 context，关联 journal 与物理 raw 输入。<!-- source-fn: context_raw_id@1981 --> |
| `RawSegmentScanner::open` | 2011 | spec/segment → scanner；派生分段路径，验证路径并打开获取 metadata，按需启用 closed hash，初始化行/字节位置。<!-- source-fn: open@2011 --> |
| `RawSegmentScanner::read_mapping` | 2031 | spec/index mapping/budget → 精确 JSON 与目标事件位置列表；只允许同段向前行号，逐行消费至映射并 hash 对应范围。验证去换行 payload 的 SHA-1、RecordingLine schema，WS 帧按原 ordinal 选目标事件，缺行/坏 JSON/digest/重复位置均错误。<!-- source-fn: read_mapping@2031 --> |
| `RawSegmentScanner::finish` | 2105 | scanner/budget/是否须 EOF → `(segment, RangeCapture)`；中间段若有未映射字节立刻报 InvalidSequence，闭文件消费并验证尾部。空范围拒绝，成功保存 EOF 约束和 closed 指纹。<!-- source-fn: finish@2105 --> |
| `raw_segment_path` | 2145 | base/segment → path；0 为 base，其余追加至少六位数字后缀，base 无文件名为 UnsafeEvidencePath；此 helper 本身不限制最大 segment。<!-- source-fn: raw_segment_path@2145 --> |
| `frame_events` | 2161 | 单/批 WS frame → event 引用向量；保持原顺序用于零起始 event ordinal，不复制事件内容。<!-- source-fn: frame_events@2161 --> |
| `event_requires_target_journal` | 2168 | event/asset/condition → bool；Book/Tick 按 asset+market、PriceChange 按 market+任一目标 change、LastTrade 按 market，Resolved 有 assets 时按包含目标否则按 market。BestBidAsk/NewMarket 不要求目标 journal，避免把所有事件误当订单簿因果输入。<!-- source-fn: event_requires_target_journal@2168 --> |
| `read_line` | 2193 | reader/budget/path → 带 LF 的字节行或空 EOF；按 buffer 消费前扣费，不先把超额整行装入内存。非空未终止 JSONL 返回 InvalidRecording，I/O 错误带路径。<!-- source-fn: read_line@2193 --> |
| `seek_exact_root` | 2223 | reader/budget/path/root/ID decoder → 根行起始 offset；二分字节探针跳过半行，每次消费均计费，最后必须完整解码出精确 root 再回 seek。缺 root、坏 probe/schema/run（由 decoder 检查）、未终止行或 I/O 都失败，不把近似位置当授权边界。<!-- source-fn: seek_exact_root@2223 --> |
| `decode_json_line` | 2287 | 原始行/path → 泛型记录；先剥离合法 JSONL 结束符再 serde 解码，错误归为 InvalidRecording。<!-- source-fn: decode_json_line@2287 --> |
| `json_line_payload` | 2295 | 原始行/path → 借用 payload；强制 LF，允许其前一个 CR，其他字节原样保留供 digest/解析。<!-- source-fn: json_line_payload@2295 --> |
| `range_capture` | 2305 | path/metadata/边界/记录数/raw 起始行/hasher → capture；冻结首次身份、长度及最终 SHA-256，初始不要求 EOF、无 closed 指纹。<!-- source-fn: range_capture@2305 --> |
| `stabilize_range` | 2329 | capture/budget → StableRangeWitness；重开无 symlink 的同设备/inode 文件，拒绝截短、空反向区间及不满足 EOF 的中间段。验证起始 LF 边界后计费复读精确范围，检查字节数/换行数/末 LF/双 digest，并在读后再次核身份、长度和 closed 指纹；仅活动非封段允许范围外变化。<!-- source-fn: stabilize_range@2329 --> |
| `open_evidence_file` | 2453 | path → `(File,Metadata)`；拒绝任何 symlink 组件与非普通文件，比较路径 lstat 和已打开句柄 device/inode 防止打开时换绑，返回读取句柄。<!-- source-fn: open_evidence_file@2453 --> |
| `same_file_identity` | 2480 | 两份 metadata → bool；只比较 device/inode，长度和时间须由调用方另外校验。<!-- source-fn: same_file_identity@2480 --> |
| `metadata_device`（Unix） | 2485 | metadata → dev；使用 Unix MetadataExt 取得文件系统设备标识。<!-- source-fn: metadata_device@2485 --> |
| `metadata_inode`（Unix） | 2491 | metadata → ino；使用 Unix MetadataExt 取得 inode 身份。<!-- source-fn: metadata_inode@2491 --> |
| `metadata_device`（非 Unix） | 2497 | metadata → 0；占位而非可靠身份，不能据此宣称跨平台同等路径安全。<!-- source-fn: metadata_device@2497 --> |
| `metadata_inode`（非 Unix） | 2502 | metadata → 0；非 Unix 占位，managed lease/closed fence 另有明确不支持分支。<!-- source-fn: metadata_inode@2502 --> |
| `file_error` | 2506 | path/io error → FileScan/FileRead；为扫描读取错误加路径信息。<!-- source-fn: file_error@2506 --> |
| `sequence_error` | 2514 | path/detail → FileScan/InvalidSequence；统一序列、映射、精确根或边界错误。<!-- source-fn: sequence_error@2514 --> |
| `recording_error` | 2522 | path/detail → FileScan/InvalidRecording；统一 schema、JSONL、digest 等格式/内容错误。<!-- source-fn: recording_error@2522 --> |

### 内嵌测试与 helper

以下测试没有业务返回值；断言或测试 I/O 的 unwrap 失败会 panic。fixture helper 的写入只作用于其测试目录。

| 函数 | 行号 | 输入 → 输出；覆盖内容、失败与副作用 |
|---|---:|---|
| `tests::StaticRedis::read_role` | 2552 | self → 主节点 future；固定成功，隔离真实 Redis。<!-- source-fn: read_role@2552 --> |
| `tests::StaticRedis::read_reference_gate` | 2556 | source（忽略）→ 克隆 gate future；稳定地提供同一门控材料，无网络。<!-- source-fn: read_reference_gate@2556 --> |
| `tests::StaticRedis::read_retired_reference_asset` | 2564 | locator（忽略）→ 克隆 asset future；用于 preflight/预算路径，不模拟 Redis key 查找。<!-- source-fn: read_retired_reference_asset@2564 --> |
| `tests::empty_book` | 2576 | timestamp → 空 REST book；构造目标市场/资产 fixture 并用订单簿库计算合法 hash，解析或 hash 失败 panic。<!-- source-fn: empty_book@2576 --> |
| `tests::synced_state` | 2594 | timestamp/hash → Synced reference state；三个 hash 字段一致且 recovery incarnation/revision 均 1。<!-- source-fn: synced_state@2594 --> |
| `tests::decodes_primary_and_replica_role_spellings` | 2608 | 无 → 单元；测试 bulk master/primary、simple slave/replica 映射以及 Nil 被拒绝。<!-- source-fn: decodes_primary_and_replica_role_spellings@2608 --> |
| `tests::malformed_retired_archive_is_a_typed_invalid_read_not_an_absent_retry` | 2631 | 无 → 单元；对比缺失与坏 JSON，断言 invalid 的零 schema/root、预期身份、空内容和小写 64 位 digest，且不同坏字节 digest 不同。<!-- source-fn: malformed_retired_archive_is_a_typed_invalid_read_not_an_absent_retry@2631 --> |
| `tests::preflight_failure_does_not_start_a_filesystem_scan` | 2665 | 无 → 异步测试；gate 正常但归档缺失，提供不可读目录，断言 AwaitingRetiredEvidence 且 file_scan_started=false。<!-- source-fn: preflight_failure_does_not_start_a_filesystem_scan@2665 --> |
| `tests::scan_limit_result_reports_that_filesystem_scan_started` | 2740 | 无 → 异步测试；完整 A1/gate 下空候选 hash chain 先被 preflight 拒绝；恢复链后极小预算触发 ScanLimitExceeded 且 started=true。<!-- source-fn: scan_limit_result_reports_that_filesystem_scan_started@2740 --> |
| `tests::rejects_unsafe_source_names` | 2912 | 无 → 单元；空、遍历、斜杠、点、Unicode 均 InvalidSource，合法减号/下划线 source 通过。<!-- source-fn: rejects_unsafe_source_names@2912 --> |
| `tests::scanner_builds_bounded_happy_path_fixture` | 2923 | 无 → 单元；扫描一个 raw/journal fixture，核对 checkpoint、保留数量、目标 ordinal 和分段见证。<!-- source-fn: scanner_builds_bounded_happy_path_fixture@2923 --> |
| `tests::managed_ranges_match_full_scan_at_exact_roots_and_budget_boundaries` | 2942 | 无 → 单元；覆盖多种前缀长度，核对 managed 根/行边界与 byte0 保留输入一致；实测逻辑字节预算恰好通过、少 1 失败。<!-- source-fn: managed_ranges_match_full_scan_at_exact_roots_and_budget_boundaries@2942 --> |
| `tests::exact_seek_handles_variable_lines_crlf_and_rejects_missing_roots` | 2973 | 无 → 单元；写 25 行变长 LF/CRLF 文件，逐个 root seek 成功，root=26 缺失拒绝。<!-- source-fn: exact_seek_handles_variable_lines_crlf_and_rejects_missing_roots@2973 --> |
| `tests::managed_sequences_and_raw_mapping_fail_closed` | 3018 | 无 → 单元；分别制造缺 root、错 run、重复、跳号、坏 JSON、无 LF、错误行映射，要求 managed scanner 全部失败。<!-- source-fn: managed_sequences_and_raw_mapping_fail_closed@3018 --> |
| `tests::managed_closed_and_lifecycle_changes_retain_full_file_protection` | 3065 | 无 → 单元；关闭 epoch 扫描仍消费大量全文件字节，改 unrelated 前缀被拒；活动 lease 消失和扫描期间新增 close 也不通过。<!-- source-fn: managed_closed_and_lifecycle_changes_retain_full_file_protection@3065 --> |
| `tests::managed_raw_scan_crosses_segments_and_retains_unjournaled_checkpoint_tail` | 3092 | 无 → 单元；追加 checkpoint raw 到相邻段 2 时保留未 journal 目标事件；跳至段 3 缺段必须报错。<!-- source-fn: managed_raw_scan_crosses_segments_and_retains_unjournaled_checkpoint_tail@3092 --> |
| `tests::intermediate_raw_segments_cannot_hide_unindexed_tail_even_with_valid_close_hashes` | 3130 | 无 → 单元；active/closed 都给中间段加无 index 尾部，再提供有效后段及重算 close hash，仍必须报 unmapped bytes。另验证已要求 EOF 的 capture 后追加导致 FilePrefixChanged。<!-- source-fn: intermediate_raw_segments_cannot_hide_unindexed_tail_even_with_valid_close_hashes@3130 --> |
| `tests::epoch_parent_symlink_swap_cannot_keep_a_same_inode_range_trusted` | 3208 | 无 → Unix 测试；把 epoch 目录移走并以 symlink 替代，虽文件 inode 未变，stabilize 与 lifecycle recheck 都必须 UnsafeEvidencePath。<!-- source-fn: epoch_parent_symlink_swap_cannot_keep_a_same_inode_range_trusted@3208 --> |
| `tests::nonzero_ranges_allow_outside_changes_and_reject_inside_mutation` | 3229 | 无 → 单元；捕获非零起始 proof 行，允许追加与同长 pre-root 改写，拒绝区间内替换、截断和新 inode 替换。<!-- source-fn: nonzero_ranges_allow_outside_changes_and_reject_inside_mutation@3229 --> |
| `tests::range_scan_benchmark` | 3268 | 环境变量 → ignored 基准测试；子进程扫描同一 fixture 的 byte0/range 模式并输出采集/复读字节及耗时，父进程通过 `/usr/bin/time` 统计峰值 RSS，断言 range 逻辑 I/O 更少。默认不运行；会创建大量测试文件并启动进程，不是生产定时任务。<!-- source-fn: range_scan_benchmark@3268 --> |
| `tests::scanner_retains_target_frame_persisted_after_lineage_max_raw_id` | 3391 | 无 → 单元；fixture 的 raw checkpoint=2 而 lineage max=1，断言第二目标 frame 与物理映射仍保留，journal 仍一个。<!-- source-fn: scanner_retains_target_frame_persisted_after_lineage_max_raw_id@3391 --> |
| `tests::scanner_retains_unjournaled_market_resolution_after_lineage_tail` | 3414 | 无 → 单元；tail 后未入 journal 的 MarketResolved 仍成为目标 raw event，防静默忽略终结事件。<!-- source-fn: scanner_retains_unjournaled_market_resolution_after_lineage_tail@3414 --> |
| `tests::scanner_enforces_hard_byte_limit_before_retaining_a_line` | 3425 | 无 → 单元；8 字节逻辑预算拒绝 fixture 读取，断言 ScanLimitExceeded。<!-- source-fn: scanner_enforces_hard_byte_limit_before_retaining_a_line@3425 --> |
| `tests::closed_scanner_rejects_same_size_mutation_after_its_checkpoint` | 3432 | 无 → 单元；闭文件 checkpoint 后尾部等长篡改，并把指纹更新为坏文件当作初始状态，仍由原 manifest 全文件 SHA-256 拒绝。<!-- source-fn: closed_scanner_rejects_same_size_mutation_after_its_checkpoint@3432 --> |
| `tests::closed_range_fence_rejects_outside_mutations_between_acquisition_phases` | 3468 | 无 → 单元；在复读前/后改 pre-root 或 checkpoint 后字节，closed 指纹及最终 recheck 均拒绝；同类 active pre-root 改写仍允许，说明契约差别。<!-- source-fn: closed_range_fence_rejects_outside_mutations_between_acquisition_phases@3468 --> |
| `tests::closed_full_hash_fence_cannot_capture_a_mutation_after_consuming_old_bytes` | 3532 | 无 → 单元；hash 已消费旧行后修改文件，finish 不可用旧 hash 蒙混；独立改 ctime 纳秒指纹也必须失败。<!-- source-fn: closed_full_hash_fence_cannot_capture_a_mutation_after_consuming_old_bytes@3532 --> |
| `tests::overwrite_same_length` | 3559 | path/marker → 单元；定位首次 marker，原位写同长 x 并强制固定历史 mtime，断言长度不变以稳定触发 fingerprint 测试。<!-- source-fn: overwrite_same_length@3559 --> |
| `tests::closed_scanner_charges_the_full_file_tail_to_scan_budget` | 3577 | 无 → 单元；追加 4096 字符尾部，计算全文件采集加范围复读的精确额度，等于额度通过、少 1 字节失败。<!-- source-fn: closed_scanner_charges_the_full_file_tail_to_scan_budget@3577 --> |
| `tests::stable_prefix_allows_append_and_rejects_truncate_or_replace` | 3607 | 无 → 单元；捕获前缀后追加成功并保留旧 range_end；随后分别截断和以相同内容新 inode 替换，要求 FilePrefixChanged。<!-- source-fn: stable_prefix_allows_append_and_rejects_truncate_or_replace@3607 --> |
| `tests::rejects_symlink_root_and_symlink_evidence_file` | 3652 | 无 → Unix 测试；创建目录与文件软链接，分别验证 root 派生与 evidence file 校验拒绝。<!-- source-fn: rejects_symlink_root_and_symlink_evidence_file@3652 --> |
| `tests::epoch_paths_require_matching_immutable_start_manifest` | 3679 | 无 → Unix 测试；持有排他 lease 的正确 start manifest 可派生路径，错 producer 拒绝；解锁删除 start 后以 FileRead 拒绝。<!-- source-fn: epoch_paths_require_matching_immutable_start_manifest@3679 --> |
| `tests::epoch_paths_reject_unlocked_incomplete_epoch` | 3725 | 无 → 单元；只有 start 而没有 close/活跃 lease 的 epoch 被 InvalidRecording 拒绝，不当作仍在写入。<!-- source-fn: epoch_paths_reject_unlocked_incomplete_epoch@3725 --> |
| `tests::epoch_paths_accept_strict_closed_manifest_and_reject_unknown_fields` | 3754 | 无 → 单元；三文件 close manifest 绑定成功，加入未知字段后严格 serde 解码拒绝。<!-- source-fn: epoch_paths_accept_strict_closed_manifest_and_reject_unknown_fields@3754 --> |
| `tests::epoch_paths_reject_symlinked_epoch_directory` | 3832 | 无 → Unix 测试；将派生 epoch 目录指向别处，未读取其内容就必须 UnsafeEvidencePath。<!-- source-fn: epoch_paths_reject_symlinked_epoch_directory@3832 --> |
| `tests::capture_entire_file` | 3854 | path → RangeCapture；读全部字节、metadata、hash 与 LF 数，构造从 0 开始的测试见证，不走预算。<!-- source-fn: capture_entire_file@3854 --> |
| `tests::Fixture::new` | 3879 | 无 → Fixture；写一个 WS book raw、SHA-1 index 和 VerifiedRoot journal，checkpoint/root 均 1，路径为 legacy，错误 unwrap panic。<!-- source-fn: new@3879 --> |
| `tests::Fixture::managed` | 3952 | 前缀记录数/是否 closed → Fixture；生成 unrelated 前缀和末尾目标根、必要 raw 轮转、连续 index/journal 与 start lease。closed 模式写含全文件 digest 的 close 并释放 lease，再调用生产路径绑定逻辑。<!-- source-fn: managed@3952 --> |
| `tests::Fixture::with_unjournaled_target` | 4062 | 无 → Fixture；委托追加目标 PriceChange payload，用于 max 之后仍须扫描的回归测试。<!-- source-fn: with_unjournaled_target@4062 --> |
| `tests::Fixture::with_unjournaled_market_resolved` | 4077 | 无 → Fixture；委托追加含目标 asset 的 MarketResolved raw，故意不增加 journal。<!-- source-fn: with_unjournaled_market_resolved@4077 --> |
| `tests::Fixture::with_unjournaled_payload` | 4089 | JSON payload → Fixture；创建基础文件后追加第 2 条 WS raw 和对应 index，只提高 raw checkpoint，保留旧 lineage/journal root。<!-- source-fn: with_unjournaled_payload@4089 --> |
| `tests::Fixture::spec` | 4108 | self/max_scan_bytes → ScanSpec；按 fixture root/checkpoint 与固定 asset/condition 填入扫描边界，不读写文件。<!-- source-fn: spec@4108 --> |
| `tests::Fixture::bind_closed_files` | 4125 | 可变 fixture → 单元；读取 raw/index/journal 全内容，保存长度、SHA-256 和当前指纹到 closed map，模拟关闭约束而不创建 epoch manifest。<!-- source-fn: bind_closed_files@4125 --> |
| `tests::file_manifest` | 4147 | path/kind/可选 segment → JSON；以 64 KiB buffer hash 整文件，记录文件名、长度及角色，测试 I/O 失败 panic。<!-- source-fn: file_manifest@4147 --> |
| `tests::sha256_hex` | 4162 | bytes → 小写 SHA-256 字符串；纯 fixture digest helper。<!-- source-fn: sha256_hex@4162 --> |
| `tests::write_serialized_line` | 4166 | path/Serialize 值 → 单元；序列化后委托覆盖写一条 JSONL，失败 panic。<!-- source-fn: write_serialized_line@4166 --> |
| `tests::append_serialized_line` | 4170 | path/Serialize 值 → 单元；序列化后委托追加 JSONL，不调整 checkpoint。<!-- source-fn: append_serialized_line@4170 --> |
| `tests::write_json_line` | 4174 | path/json bytes → 单元；File::create 创建/截断，再写 payload 与 LF，不校验 JSON 本身。<!-- source-fn: write_json_line@4174 --> |
| `tests::append_json_line` | 4180 | path/json bytes → 单元；以 append 打开现有文件，写 payload 与 LF；缺文件或写错 panic。<!-- source-fn: append_json_line@4180 --> |
| `tests::TestDirectory::new` | 4191 | label → TestDirectory；在当前项目 target/evidence-io-tests 下用 pid、纳秒时间和原子序号创建唯一目录，避免并行碰撞。<!-- source-fn: new@4191 --> |
| `tests::TestDirectory::drop` | 4209 | 可变 self → 单元；递归删除该 fixture 目录，清理失败被忽略，不影响业务证据。<!-- source-fn: drop@4209 --> |

## 阅读与验证提示

- 对照 [reconciliation.rs](../../../../../crates/pm-validator/src/reconciliation.rs) 阅读 preflight、StableRangeWitness 与 replay 验证；对照 [main.rs](../../../../../crates/pm-validator/src/main.rs) 阅读 locator 冻结、调度与预算使用；[clients.rs](../../../../../crates/pm-validator/src/clients.rs) 提供只读 Redis 命令边界。
- 本地验证命令（本次文档任务不运行）：`cargo test -p pm-validator evidence_io::tests`。基准需显式运行 `cargo test --release -p pm-validator range_scan_benchmark -- --ignored --nocapture`，会产生文件和子进程，不是只读运维验证。
- 有界扫描只是给定 run、checkpoint、允许路径和稳定区间内的采集见证，不是无限历史的完整 proof；`sequence_complete=true` 只能按 coverage 的 scanned_from/scanned_through 理解。active seek 不证明 root 之前的所有内容；closed 的全文件 hash 也不等于所有文件语义都参加 replay。
- 路径检查采用组件检查、canonicalize、打开前后身份比较与复读，不是基于目录句柄的原子 openat 防护，也不是敌对内核/文件系统下的绝对证明。非 Unix 的设备/inode 为占位，闭文件/epoch lease 明确依赖 Unix，不夸大可移植安全性。
- manifest 读取在 max_scan_bytes 计量之外，file_scan_started 也不覆盖路径阶段 I/O；这两点是现实现边界，而非文档补充的新保证。
