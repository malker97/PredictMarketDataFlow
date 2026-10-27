# `crates/pm-marketdata/src/recording_retention.rs`

源码：[recording_retention.rs](../../../../../crates/pm-marketdata/src/recording_retention.rs)，基线 `c676e9e`。

## 职责与关联

为每次 daemon 运行分配独立录制 epoch，并提供可审计、可恢复的离线保留 worker。`main.rs` 先 `RecordingEpoch::begin`，把 raw/index 和 reference journal 写入本次目录，等待两个 writer 完成后调用 `close_with_writer_reports`；独立二进制 `src/bin/pm-recording-retention.rs` 才执行保留策略。在线 recorder 本身不删文件。`reference_evidence.rs` 的 journal 与 raw writer 共用本文件的异步文件封装和完成报告。

布局是根 marker 加 `.pm-recording-v1/<source>/{manifests,epochs,trash}`。epoch 编号按 source 单调增长，目录名 `epoch-<20位编号>-<run_id>`；started、closed、delete-intent、deleted 是保留下来的生命周期证据，不随数据删除。immutable 在此意味着独占发布、不覆盖、Unix 权限 `0440`，不是内核不可变属性，也不代表特权进程无法改写。

## 主要类型与约束

- schema 常量为 1。`EpochFileManifest` 记录 kind、单层相对文件名、raw segment 编号、字节数和小写 SHA-256。文件角色为 RawSegment、RawIndex、ReferenceJournal；raw 从 0 连续，基础 raw、index、journal 都必须存在。
- `EpochStartedManifest` 绑定 source、epoch、run_id、启动时间与目录；`EpochClosedManifest` 增加关闭时间、文件清单、总字节数。生命周期 struct 拒绝未知 JSON 字段。`RootMarker` 绑定规范化绝对 root，不能拿另一个目录的 marker 充数。
- `RecordingEpoch` 保存目录身份和 started 文件的独占租约；未 close 但租约仍在的是 active，租约消失/目录缺失的是 incomplete。两者都不删除；同一 source 不允许观察到多个 active 租约。
- `RecordingWriterReport`/`FinishedRecordingFile` 是不可由外部直接伪造字段的不透明完成凭据。仅 create-new 文件可滚动计算摘要；追加旧文件的报告没有完整前缀摘要，强制回退整文件读取。完成前必须 flush + sync，之后还要核对身份、长度、mtime/ctime 与目录库存。
- `RetentionConfig` 同时约束 max_age、max_bytes、min_closed_age、watermarks、mode。max_age/max_bytes 必须正；水位满足 `0 < low < high < hard <= 100`，默认 70/75/90。min_closed_age 保护所有**新** age/bytes/pressure 决策，但已持久化 intent 必须恢复完成，不能通过修改策略撤销。
- 选择以编号升序遍历 closed epoch，跳过 active/incomplete/recent；不是要求删除所有生命周期的连续前缀。age 判定 `closed_at <= now-max_age`，bytes 比较剩余受管 closed 总量，pressure 在达到 high 后持续追向 low；原因优先级是已有 intent、max_age、max_bytes、disk_pressure。
- 新决策先验证 digest，apply 的 pressure-only 决策还在写 intent 前重采样；再持久化 intent、rename 入 trash、逐文件再次验证 SHA/身份并 unlink、sync、持久化 tombstone，最后移除空 trash。没有 `remove_dir_all` 的生产删除捷径。遇未知内容、symlink、清单缺口、身份变动、无 tombstone 的双路径丢失均失败关闭。
- `FilesystemCapacity` 使用 df 的 used 和 available，百分比为 `ceil(used*100/(used+available))`，用 u128 避免溢出；reserved free 不进入分母。`total` 仍用于校验 used+available 不超过总量。
- `RetentionReport` 区分 planned/deleted、逻辑 closed bytes/真实文件系统空间、active/incomplete/recent/legacy。dry-run 只用逻辑回收量估算选哪些 epoch，最终容量仍是真实采样；apply 每次删除后重采样，高压且可用空间不增则 no_progress 并停止，避免把全库当作无效回收试验。hard 是失败信号，不是放宽安全边界的许可。
- `recording_storage_complete = !hard && !(pressure_triggered && !target_reached) && incomplete==0`；active 不使其自动 false，legacy 只计数不采用。成功返回的 retention_failures 为 0；CLI 另写失败报告。它不是逐条 JSON 语义有效性或全历史录制无缺口的证明。

## 函数逐项说明

### 生产：writer 与 epoch 生命周期

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `RecordingFileWriter::open` <!-- source-fn: open@53 --> | 53 | path、create_new → io Result writer | 以 append 打开；新建模式要求路径不存在并启用增量 SHA，旧文件模式允许创建但禁用前缀不完整的摘要。读取当前长度作为 bytes，打开/metadata 错误向上传递。 |
| `RecordingFileWriter::bytes` <!-- source-fn: bytes@71 --> | 71 | self → u64 | 返回 writer 已知字节数，供轮转等逻辑使用；不是重新 stat 磁盘。 |
| `RecordingFileWriter::write_jsonl` <!-- source-fn: write_jsonl@75 --> | 75 | encoded → io Result<()> | 先写正文再写换行，成功后 checked-add 字节数并更新可选 SHA。I/O 或计数溢出返回错，已发生的部分写入不回滚，也不发布完成凭据。 |
| `RecordingFileWriter::flush` <!-- source-fn: flush@90 --> | 90 | mutable self → io Result<()> | 仅将异步缓冲 flush 到底层，传递错误；不等价于 sync 或 epoch 关闭。 |
| `RecordingFileWriter::finish` <!-- source-fn: finish@94 --> | 94 | 消费 writer、可变 report → io Result<()> | flush、sync_all 后，若有增量 SHA，再比较打开对象与路径的普通文件身份和长度，向报告加入摘要/metadata。追加 writer 仍完成同步但不加入摘要；任何失败不生成该文件的完成记录。 |
| `same_recording_file` <!-- source-fn: same_recording_file@122 --> | 122 | 两个 metadata → bool | 要求双方是普通文件，并通过更严格的 recording metadata 比较；目录不能当作文件凭据。 |
| `same_recording_metadata` <!-- source-fn: same_recording_metadata@126 --> | 126 | 两个 metadata → bool | Unix 比较 dev/inode、长度、mtime/ctime 含纳秒，识别同长度改写和替换；非 Unix 固定 false，不声称有可信增量身份见证。 |
| `RecordingEpoch::begin` <!-- source-fn: begin@244 --> | 244 | root/source/run_id → Result epoch | 验证路径和身份、创建 marker/布局、拒绝已有 active producer，分配下一个编号，先发布带租约 started，再建 epoch 目录并 sync。建目录失败也故意保留 started，防止重用编号或猜测收养孤儿数据。 |
| `RecordingEpoch::recording_path` <!-- source-fn: recording_path@301 --> | 301 | self → PathBuf | 拼出本 epoch 的 `<source>.jsonl`，只生成路径，不打开文件。 |
| `RecordingEpoch::reference_journal_path` <!-- source-fn: reference_journal_path@308 --> | 308 | self → PathBuf | 拼出同目录 `<source>.reference-journal-v1.jsonl`，使因果 journal 与 raw 隔离于其他运行。 |
| `RecordingEpoch::root` <!-- source-fn: root@317 --> | 317 | self → &Path | 借用 begin 时验证的规范 root，不做新 I/O。 |
| `RecordingEpoch::close` <!-- source-fn: close@322 --> | 322 | self → Result closed | 调用无 writer 报告的关闭路径，整读文件验证 JSONL 尾部和摘要；调用者应先确保 raw 与 journal 均成功停写。 |
| `RecordingEpoch::close_with_writer_reports` <!-- source-fn: close_with_writer_reports@329 --> | 329 | 消费 raw/journal 报告 → Result closed | 任一报告缺摘要就回退 close；否则拒绝重复/外来路径，验证 epoch 目录身份后传入一次性完成凭据。不是可重用磁盘 digest 缓存。 |
| `RecordingEpoch::close_impl` <!-- source-fn: close_impl@358 --> | 358 | 可选文件凭据映射 → Result closed | 已有 closed 时整读比对清单和总量，验证一致才幂等返回；首次封存文件并发布 closed。成功发布/确认后释放 started 租约，错误时不假称 epoch 已干净关闭。 |
| `RecordingEpoch::release_start_lease` <!-- source-fn: release_start_lease@399 --> | 399 | self → Result<()> | 通过 Mutex 取走可选 File 并解锁；重复调用无动作，poison 或 unlock 错误返回明确错误。 |
| `DiskWatermarks::default` <!-- source-fn: default@429 --> | 429 | 无 → watermarks | 返回 low=70、high=75、hard=90 的整数配置，不探测磁盘。 |

### 生产：策略、报告与容量

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `run_retention` <!-- source-fn: run_retention@537 --> | 537 | config → Result report | 验证 root，向核心 worker 提供真实 df 容量读取闭包；可能根据 mode 修改证据目录，仅 dry-run 不删除。 |
| `run_retention_with_capacity` <!-- source-fn: run_retention_with_capacity@546 --> | 546 | config、固定 capacity → Result report | 用恒定容量样本运行同一算法，适合确定性测试；删除不会凭空制造空间收益，固定高压样本会触发 no_progress。 |
| `run_retention_with_capacity_reader` <!-- source-fn: run_retention_with_capacity_reader@553 --> | 553 | config、可变容量读取器 → Result report | 校验全布局并持 source 锁采样、装载和验证生命周期，分类受保护 epoch，再按闭合编号顺序选择并逐个验证/删除。age/bytes/pressure 均受最小关闭年龄保护，持久 intent 例外；真实容量不足、无进展和 incomplete 反映到报告，任何安全/I/O 错误立即退出，已完成删除不会回滚。 |
| `validate_retention_status_path` <!-- source-fn: validate_retention_status_path@812 --> | 812 | root/source/status path → Result resolved path | 要求绝对规范文件路径且规范父目录在 evidence root 外。已有目标必须普通非链接、至多 1 MiB，能解析为 schema/source/root 匹配且 failures<=1 的 status 身份；不允许覆盖任意外部文件。 |
| `write_status_file` <!-- source-fn: write_status_file@886 --> | 886 | path、report → Result<()> | 重验 status 目标，create-new 临时文件写 JSON+换行并 sync，再 rename 替换和 sync 父目录。失败返回，不清理所有失败阶段的临时文件。 |
| `validate_policy` <!-- source-fn: validate_policy@915 --> | 915 | config、capacity → Result<()> | 拒绝零 age/bytes、非严格递增或越界水位，并调用 used_percent 校验容量；不要求 min_closed_age 为正。 |
| `filesystem_capacity` <!-- source-fn: filesystem_capacity@938 --> | 938 | root → Result capacity | 执行 `df -Pk -- <root>` 并解析 stdout；启动/非零状态附 stderr 报 I/O 错。此页仅解释，不运行它。 |
| `parse_df_capacity` <!-- source-fn: parse_df_capacity@955 --> | 955 | df 文本 → Result capacity | 取最后一个非空行，解析第 2/3/4 字段 total/used/available，并 checked-mul 1024 转字节；格式、数值及溢出都报错，不信任文本百分比列。 |
| `used_percent` <!-- source-fn: used_percent@987 --> | 987 | capacity → Result u8 | 用 u128 对 used/(used+available) 向上取整到整数百分比；拒绝 total=0、分母=0、可用口径之和超过 total。 |
| `classify_watermark` <!-- source-fn: classify_watermark@1000 --> | 1000 | used、水位 → state | 依 hard/high/low 从高到低做 `>=` 比较，否则 Normal；边界值恰好进入相应等级。 |

### 生产：生命周期与删除边界

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `load_lifecycles` <!-- source-fn: load_lifecycles@1021 --> | 1021 | manifests/source → Result BTreeMap | 拒绝非普通、非法 UTF-8 和未知文件，跳过格式严格的 manifest 临时文件，将四类 JSON 按编号装配。要求编号从 1 连续、每项均有 started 且通用身份匹配；排序结果决定保留遍历顺序。 |
| `insert_once` <!-- source-fn: insert_once@1089 --> | 1089 | Option 槽、值、名称 → Result<()> | 替换槽内容，若原已有值则返回重复清单安全错误；用于阻止同一生命周期角色或证据角色被重复接受。 |
| `validate_lifecycle_common` <!-- source-fn: validate_lifecycle_common@1098 --> | 1098 | 实际/预期 schema、kind、source、epoch → Result<()> | 四项必须一致，否则 Manifest 错误；不读取文件或隐式纠正字段。 |
| `validate_closed_manifest` <!-- source-fn: validate_closed_manifest@1119 --> | 1119 | started/closed/source_root → Result<()> | 验证 started 和共同身份，要求 run/path/start time 对应、close 不早于 start、清单非空、总量 checked-sum 一致、SHA 格式正确。文件实际库存/内容另由目录校验函数确认。 |
| `valid_sha256` <!-- source-fn: valid_sha256@1151 --> | 1151 | str → bool | 只接受长度 64 的小写十六进制摘要；不是在这里计算或认证摘要。 |
| `sum_file_bytes` <!-- source-fn: sum_file_bytes@1158 --> | 1158 | 文件清单 → Result u64 | checked-add 每个 bytes，溢出报 Safety 而非环绕或截断总量。 |
| `validate_started_manifest` <!-- source-fn: validate_started_manifest@1166 --> | 1166 | started/source_root → Result<()> | 验证 run_id、epoch 非零以及严格的 `epochs/epoch-...` 路径，调用 resolve_relative 排除逃逸；不凭目录存在推断生命周期。 |
| `validate_deleted_lifecycle` <!-- source-fn: validate_deleted_lifecycle@1185 --> | 1185 | lifecycle/source_root → Result<()> | deleted 必须有 started/closed/intent，且身份、原因、字节与删除时间都对应；live 目录不得存在，残留 trash 只能是验证过的空目录。拒绝伪 tombstone 和复活的数据。 |
| `validate_epoch_directories` <!-- source-fn: validate_epoch_directories@1251 --> | 1251 | epochs、生命周期映射 → Result<()> | 构造所有 started 对应的目录名集合，拒绝磁盘上未入清单目录及 symlink/非目录；允许已删除或启动失败导致的目录缺失交由后续状态校验。 |
| `validate_trash_directories` <!-- source-fn: validate_trash_directories@1286 --> | 1286 | trash、生命周期映射 → Result<()> | 只有带 intent 的 started 可以拥有 trash 目录；遇未知、链接、非目录立即报错，避免递归清理任意内容。 |
| `validate_delete_intent` <!-- source-fn: validate_delete_intent@1316 --> | 1316 | started/closed/intent → Result<()> | 验证共同身份、run/path/expected_bytes/完整 files 等于 closed；原因仅允许 max_age/max_bytes/disk_pressure。 |
| `validate_interrupted_delete` <!-- source-fn: validate_interrupted_delete@1347 --> | 1347 | started/intent/source_root/trash → Result<()> | live 和 trash 不能同时存在，也不能在没有 tombstone 时都消失。live 尚在时完整重验清单；已入 trash 时允许部分文件已删除，但剩余必须在 intent 中且 kind/bytes/SHA 一致，并重复验证目录边界。 |
| `validate_closed_directory_metadata` <!-- source-fn: validate_closed_directory_metadata@1422 --> | 1422 | closed/source_root → Result<()> | 不全读大文件，先检查规范直属目录、磁盘库存完整、名称角色/segment/长度对应，无额外/缺失/链接；前后验证目录。候选删除仍需独立 digest 核对，不能把 metadata 相符等同内容未改。 |
| `validate_closed_directory_digest` <!-- source-fn: validate_closed_directory_digest@1465 --> | 1465 | closed/source_root → Result<()> | 整体检查并计算文件摘要，清单顺序和全部字段须等于 closed；同长度修改也失败。 |
| `validate_active_directory` <!-- source-fn: validate_active_directory@1480 --> | 1480 | epoch_dir/source → Result<()> | 只允许已知命名的普通文件，拒绝未知/链接/子目录；不要求 active 的文件已写齐或可封存，也不删除它。 |
| `delete_closed_epoch` <!-- source-fn: delete_closed_epoch@1502 --> | 1502 | 可变 lifecycle、目录、reason/time → Result deleted bytes | 复用或持久化 intent 后将 live rename 到 trash，验证目录句柄及库存，按清单核 SHA 并删除文件，sync 后先发布 deleted 再删除空 trash。允许恢复部分删除，但路径矛盾、摘要变化、未知目标或 I/O 错误均停止；返回 manifest 的逻辑总字节而非实际释放块数。 |
| `validate_epoch_child_directory` <!-- source-fn: validate_epoch_child_directory@1654 --> | 1654 | path/parent → Result<()> | 要求普通非链接目录、全路径无链接、canonical 与输入相同且是规范 parent 的直属子目录；保护 epochs 和 trash 边界，错误文案虽提 trash 但并非仅供 trash 使用。 |
| `open_directory_nofollow`（Unix） <!-- source-fn: open_directory_nofollow@1679 --> | 1679 | path → Result File | 先检查目录，再用 O_DIRECTORY/O_NOFOLLOW/O_CLOEXEC 打开并核 dev/inode，拒绝打开期间替换。返回句柄供锚定操作。 |
| `open_directory_nofollow`（非 Unix） <!-- source-fn: open_directory_nofollow@1707 --> | 1707 | path → Result File | 明确返回 Safety：安全删除需要 Unix dirfd 操作；不会降级成不受保护的删除。 |
| `validate_directory_handle` <!-- source-fn: validate_directory_handle@1714 --> | 1714 | path/已打开 File → Result<()> | 将当前路径 metadata 与句柄 metadata 比较，双方须为同一普通目录，识别打开后路径替换/链接。 |
| `verify_and_unlink_epoch_file_at`（Unix） <!-- source-fn: verify_and_unlink_epoch_file_at@1733 --> | 1733 | dir handle/expected/display path → Result<()> | 从安全单层文件名获得锚定路径，缺失视为已处理；否则 O_NOFOLLOW 打开，核身份、JSONL 尾部、bytes/SHA，再核路径和打开对象身份后 unlink。任何校验失败都不执行该 unlink。 |
| `verify_and_unlink_epoch_file_at`（非 Unix） <!-- source-fn: verify_and_unlink_epoch_file_at@1791 --> | 1791 | 同上 → Result<()> | 无条件返回平台 Safety 错，保留数据而非猜测删除。 |
| `remove_directory_at`（Unix） <!-- source-fn: remove_directory_at@1803 --> | 1803 | parent handle/name/display path → Result<()> | 通过 directory_entry_path 形成目标，仅 remove_dir 空目录；失败附显示路径，不递归清理。 |
| `directory_entry_path`（Linux） <!-- source-fn: directory_entry_path@1813 --> | 1813 | directory/name/fallback → PathBuf | 构造 `/proc/self/fd/<fd>/<name>`，使后续文件/目录操作锚定已打开目录；不使用 fallback。 |
| `directory_entry_path`（其他 Unix） <!-- source-fn: directory_entry_path@1820 --> | 1820 | directory/name/fallback → PathBuf | 返回普通 fallback 路径，保留周围身份检查；不具备 Linux procfd 的目录锚定强度，注释明确生产目标为 Linux。 |
| `remove_directory_at`（非 Unix） <!-- source-fn: remove_directory_at@1828 --> | 1828 | parent/name/path → Result<()> | 返回需要 Unix dirfd 的 Safety 错，不移除目录。 |

### 生产：封存、路径、锁及序列化工具

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `inspect_closed_epoch_files` <!-- source-fn: inspect_closed_epoch_files@1839 --> | 1839 | epoch_dir/source → Result files | 调用非 seal、无完成凭据的目录检查，整读验证而不修改权限。 |
| `seal_closed_epoch_files` <!-- source-fn: seal_closed_epoch_files@1846 --> | 1846 | epoch_dir/source/可选凭据 → Result files | 以 seal 模式验证并封存所有文件，再 sync epoch 及父目录；失败不发布 closed。 |
| `inspect_epoch_files` <!-- source-fn: inspect_epoch_files@1861 --> | 1861 | 目录/source/seal/completed → Result 有序清单 | 拒绝非普通及未知文件，逐项消费完成凭据或整读，按 raw segment 排序后接 index/journal，要求角色齐全、raw 从 0 无缺口、无剩余凭据。前后核目录身份，增量模式还核目录 metadata 和封存后的每个文件见证，防库存或内容在封存中改变。 |
| `seal_finished_epoch_file` <!-- source-fn: seal_finished_epoch_file@1962 --> | 1962 | 完成凭据、角色/路径/segment → Result(manifest, metadata) | 对比完成时 metadata、nofollow 打开对象与长度，chmod 0440 并 sync。chmod 会改变 ctime，故另核身份/长度/mtime，再将新 metadata 与路径严格比较；信任的是匹配见证的 writer SHA，不重新整读正文。 |
| `inspect_epoch_file` <!-- source-fn: inspect_epoch_file@2021 --> | 2021 | path/角色字段/seal → Result manifest | 检查普通文件身份，seal 时 sync 和设只读共享权限，再全读 hash 并检查长度、前后身份一致。错误返回，不假造摘要；此函数不同于增量路径，并没有同等完整的 mtime/ctime 前后比较。 |
| `hash_open_jsonl_file` <!-- source-fn: hash_open_jsonl_file@2079 --> | 2079 | mutable File/path → Result(bytes,sha) | 非空文件最后一字节必须换行，再 seek 0 用 64 KiB 缓冲计算 SHA 和 checked 字节数，与初始长度比较。仅检查 JSONL 尾边界，不逐行解析 JSON 语义。 |
| `same_file_identity`（Unix） <!-- source-fn: same_file_identity@2124 --> | 2124 | 两个 metadata → bool | 只比较 dev 和 inode，区别于包含时间/长度的 same_recording_metadata。 |
| `same_file_identity`（非 Unix） <!-- source-fn: same_file_identity@2131 --> | 2131 | 两个 metadata → bool | 退化为长度比较，不是强身份保证；删除路径另有非 Unix 拒绝，增量见证另有 false 防线。 |
| `classify_epoch_file_name` <!-- source-fn: classify_epoch_file_name@2135 --> | 2135 | name/source → Option(kind,segment) | 识别基础 raw=0、index、journal，以及严格六位十进制正 segment 后缀；拒绝 .000000 和其他名称。 |
| `protected_legacy_files` <!-- source-fn: protected_legacy_files@2156 --> | 2156 | root/source → Result(count,bytes) | 只统计 root 顶层匹配旧 raw/index/journal/六位后缀文件，饱和累计；命中项若链接或非普通文件则报错。不会移入 epoch 或删除 legacy。 |
| `next_epoch_number` <!-- source-fn: next_epoch_number@2185 --> | 2185 | manifests/epochs → Result u64 | 从合法 manifest 名和 epoch 目录名收集编号，忽略严格合法临时名，最大值 checked+1。未知条目或溢出报错，不把缺失目录当编号可重用。 |
| `reject_active_producer` <!-- source-fn: reject_active_producer@2226 --> | 2226 | manifests → Result<()> | 扫描 started 名称并探测租约；任何独占租约在用就拒绝新 producer，不通过时间猜活跃状态。 |
| `validate_root` <!-- source-fn: validate_root@2245 --> | 2245 | path → Result canonical PathBuf | 相对路径接 cwd，拒绝空、非规范组件、任何链接及 canonical 不一致；根、层级过浅、HOME、非目录均拒绝。要求 root 已存在，不自动创建宽泛根目录。 |
| `reject_symlink_components` <!-- source-fn: reject_symlink_components@2304 --> | 2304 | path → Result<()> | 逐路径组件 symlink_metadata，遇链接或读取错误即失败；避免仅检查最后一层。 |
| `ensure_directory` <!-- source-fn: ensure_directory@2323 --> | 2323 | path → Result<()> | 已存在项必须普通目录；不存在就 create_dir 并 sync 父目录，其余 I/O 失败返回。不是递归创建任意路径。 |
| `ensure_root_marker` <!-- source-fn: ensure_root_marker@2344 --> | 2344 | canonical root → Result<()> | 现有 marker 必须完全等于 schema/kind/root 的预期值；无 marker 时不可覆盖地创建并持久化。 |
| `validate_root_marker` <!-- source-fn: validate_root_marker@2364 --> | 2364 | canonical root → Result<()> | 读取并严格比对 marker，不补写缺失 marker；worker 不能自动认领未标记目录。 |
| `validate_source` <!-- source-fn: validate_source@2381 --> | 2381 | str → Result<()> | 只允许 1–64 字节 ASCII 字母数字、横线、下划线，阻止 source 路径注入。 |
| `validate_run_id` <!-- source-fn: validate_run_id@2395 --> | 2395 | str → Result<()> | 同样限制 1–64 字节安全 ASCII 字符集，run_id 可安全嵌入目录名；不要求一定是随机十六进制。 |
| `resolve_relative` <!-- source-fn: resolve_relative@2409 --> | 2409 | root/relative → Result PathBuf | 拒绝绝对路径、点/父级/根/prefix 组件，join 后再确认 starts_with root；不直接检查文件存在或 symlink。 |
| `safe_relative_file_name` <!-- source-fn: safe_relative_file_name@2436 --> | 2436 | relative → Result &OsStr | 必须恰好一个 Normal 组件，拒绝空名、嵌套和路径逃逸，供 trash 内操作。 |
| `write_immutable_json` <!-- source-fn: write_immutable_json@2452 --> | 2452 | path/可序列化值 → Result<()> | 调用无租约的不可覆盖发布并丢弃返回 File；不允许更新已有生命周期清单。 |
| `write_immutable_json_with_lease` <!-- source-fn: write_immutable_json_with_lease@2457 --> | 2457 | path/value → Result File | 请求发布前取得独占租约，返回仍持锁的文件给 RecordingEpoch。 |
| `write_immutable_json_file` <!-- source-fn: write_immutable_json_file@2464 --> | 2464 | path/value/lease → Result File | create-new 临时文件写 JSON+换行、chmod/sync，可选加锁，再 hard_link 到最终名以保证不覆盖，移除临时名并 sync 父目录。写/加锁/链接失败尽力清临时文件；持久化失败仍上报。 |
| `lock_file_exclusive`（Unix） <!-- source-fn: lock_file_exclusive@2511 --> | 2511 | File → io Result<()> | 调用阻塞独占 file.lock，为发布 started 的进程持有租约。 |
| `try_lock_file_exclusive`（Unix） <!-- source-fn: try_lock_file_exclusive@2516 --> | 2516 | File → io Result bool | 非阻塞尝试独占锁，WouldBlock 转 false，其他底层错误保留；source worker 用它拒绝并发。 |
| `try_lock_file_exclusive`（非 Unix） <!-- source-fn: try_lock_file_exclusive@2525 --> | 2525 | File → io Result bool | 返回 Unsupported，不能在不支持锁的主机假装成功。 |
| `lock_file_exclusive`（非 Unix） <!-- source-fn: lock_file_exclusive@2533 --> | 2533 | File → io Result<()> | 返回 epoch lease 需要 Unix 的 Unsupported 错。 |
| `try_lock_file_shared`（Unix） <!-- source-fn: try_lock_file_shared@2541 --> | 2541 | File → io Result bool | 尝试共享锁，成功 true、独占持有造成 WouldBlock false、其余返回错误，用于探测 started 租约。 |
| `try_lock_file_shared`（非 Unix） <!-- source-fn: try_lock_file_shared@2550 --> | 2550 | File → io Result bool | 返回 Unsupported，不用猜测活跃 producer。 |
| `unlock_file`（Unix） <!-- source-fn: unlock_file@2558 --> | 2558 | File → io Result<()> | 调用 file.unlock，保留系统解锁错误。 |
| `unlock_file`（非 Unix） <!-- source-fn: unlock_file@2563 --> | 2563 | File → io Result<()> | 返回 Unsupported，和平台租约限制保持一致。 |
| `lock_retention_source` <!-- source-fn: lock_retention_source@2570 --> | 2570 | source_root → Result File | 打开 source 目录并尝试独占锁，锁被占时报 Safety；返回 File 的生命周期维持 worker 互斥，容量采样在锁内。 |
| `start_manifest_lease_is_active` <!-- source-fn: start_manifest_lease_is_active@2581 --> | 2581 | started path → Result bool | 要求普通文件并比较打开前后身份；能取得共享锁则立刻解锁并判 inactive，否则判 active。探测错误不降级成可删除。 |
| `set_immutable_shared_permissions`（Unix） <!-- source-fn: set_immutable_shared_permissions@2607 --> | 2607 | File → io Result<()> | 将权限设为 0440，让后续运行所属组可读且一般不可写；不设置 immutable flag。 |
| `set_immutable_shared_permissions`（非 Unix） <!-- source-fn: set_immutable_shared_permissions@2614 --> | 2614 | File → io Result<()> | 无操作成功返回，不声称设置了 Unix 权限。 |
| `is_manifest_temporary` <!-- source-fn: is_manifest_temporary@2618 --> | 2618 | name → bool | 仅识别 `.manifest.tmp-<非空数字PID>-<非空数字时间>`；宽泛相似名不能被当临时文件忽略。 |
| `read_json` <!-- source-fn: read_json@2631 --> | 2631 | path → Result T | 先拒绝链接/非普通文件，再读字节并反序列化；I/O 附路径，JSON 错转 Manifest。 |
| `sync_directory` <!-- source-fn: sync_directory@2644 --> | 2644 | path → Result<()> | 打开目录并 sync_all，确保目录项变更持久化；失败附路径。 |
| `unix_time_ms` <!-- source-fn: unix_time_ms@2650 --> | 2650 | 无 → Result u64 | 取 UNIX 毫秒，大值饱和到 u64::MAX；系统时钟早于 epoch 则报 I/O 错，不默认为 0。 |
| `duration_ms` <!-- source-fn: duration_ms@2657 --> | 2657 | Duration → u64 | 毫秒转换超界饱和，亚毫秒部分截去，供截止时间计算。 |
| `path_error` <!-- source-fn: path_error@2661 --> | 2661 | path/io error → RetentionError | 将显示路径与底层错误组成 Io 字符串，方便定位失败目标，不改文件。 |
| `epoch_directory_name` <!-- source-fn: epoch_directory_name@2665 --> | 2665 | epoch/run_id → String | 输出 `epoch-`、20 位零填充编号和 run_id；调用前的 run_id 校验在上层执行。 |
| `parse_epoch_directory_number` <!-- source-fn: parse_epoch_directory_number@2669 --> | 2669 | name → Option u64 | 要求 epoch 前缀、20 位数字和非空 run_id，再解析编号；此解析器不单独完成 run_id 字符集校验。 |
| `parse_manifest_name` <!-- source-fn: parse_manifest_name@2687 --> | 2687 | name → Option(epoch,kind) | 只接受 20 位数字 epoch 和四个固定 JSON 后缀；未知或数值解析失败返回 None。 |
| `start_manifest_name` <!-- source-fn: start_manifest_name@2703 --> | 2703 | epoch → String | 生成 20 位编号的 `.started.json` 名称，不触碰磁盘。 |
| `close_manifest_name` <!-- source-fn: close_manifest_name@2707 --> | 2707 | epoch → String | 生成 `.closed.json` 名称，与生命周期装载规则对应。 |
| `intent_manifest_name` <!-- source-fn: intent_manifest_name@2711 --> | 2711 | epoch → String | 生成 `.delete-intent.json` 名称，用来持久记录已授权删除。 |
| `deleted_manifest_name` <!-- source-fn: deleted_manifest_name@2715 --> | 2715 | epoch → String | 生成 `.deleted.json` tombstone 文件名，数据删除后仍保留。 |

### 内嵌测试与 helpers

下列测试均操作各自临时目录；这些删除副作用属于测试，不是对生产目录的运维指令。测试断言失败通常 panic，fixture 初始化中的 unwrap 也会使测试失败。

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `tests::TestRoot::new` <!-- source-fn: new@2726 --> | 2726 | label → TestRoot | 规范化系统临时目录，加入 PID/纳秒创建隔离根；创建失败 unwrap panic。 |
| `tests::TestRoot::path` <!-- source-fn: path@2739 --> | 2739 | self → &Path | 返回测试根的借用路径，不额外 stat。 |
| `tests::TestRoot::drop` <!-- source-fn: drop@2745 --> | 2745 | mutable self → () | 尽力递归删除自己创建的临时根，忽略清理错误。 |
| `tests::write_epoch_files` <!-- source-fn: write_epoch_files@2750 --> | 2750 | epoch/segments → () | 写连续 raw 分段、raw index 与 journal 的换行 JSON fixture，供封存与删除测试；不是完整真实索引生成器。 |
| `tests::config` <!-- source-fn: config@2773 --> | 2773 | root/mode → config | 设置 crypto-hourly、1ms max_age、1 byte budget、零最小年龄，便于强制选择旧 closed epoch。 |
| `tests::capacity` <!-- source-fn: capacity@2785 --> | 2785 | used_percent → capacity | 总量固定 1000，用整数构造 used 与 available，避免依赖真实机器磁盘水位。 |
| `tests::pressure_config` <!-- source-fn: pressure_config@2793 --> | 2793 | root/mode → config | 覆盖 age/bytes 为最大值，只让 pressure 触发新决策，其余字段复用 config。 |
| `tests::closed_epoch` <!-- source-fn: closed_epoch@2801 --> | 2801 | root/run → epoch | begin、写单段 fixture、close 后返回 epoch，后续测试可直接观察目录是否被删除。 |
| `tests::write_completed_epoch` <!-- source-fn: write_completed_epoch@2808 --> | 2808 | epoch → async(raw report,journal report) | 使用真实独占 recorder/journal 写 8 条事件及 barrier，关闭并等待任务取得完成报告；小轮转阈值产生多 segment，验证增量封存链。 |
| `tests::writer_digests_match_independent_multisegment_index_and_journal_hashes` <!-- source-fn: writer_digests_match_independent_multisegment_index_and_journal_hashes@2864 --> | 2864 | 无 → async () | 对增量关闭产生的 10 个文件独立重算 SHA/bytes/总量，并要求随后全读 close 与其完全相同。 |
| `tests::writer_completion_rejects_mutation_replacement_and_inventory_changes` <!-- source-fn: writer_completion_rejects_mutation_replacement_and_inventory_changes@2888 --> | 2888 | 无 → async () | Unix 下依次构造同长改写并恢复 mtime、替换、额外文件/segment、缺失、gap、symlink、目录替换；每种完成凭据关闭都须报错且不产生 closed。 |
| `tests::legacy_reopen_hashes_complete_prefix_and_new_files_require_exclusive_creation` <!-- source-fn: legacy_reopen_hashes_complete_prefix_and_new_files_require_exclusive_creation@2950 --> | 2950 | 无 → async () | 预写旧前缀，要求 create_epoch 拒绝已有 raw/journal，再追加并确认两个报告无增量摘要；关闭后独立 hash 包含完整旧前缀，未截断旧 segment。 |
| `tests::writer_write_flush_and_sync_failures_never_produce_completion_or_close` <!-- source-fn: writer_write_flush_and_sync_failures_never_produce_completion_or_close@3008 --> | 3008 | 无 → async () | Unix 用只读描述符和 socket 分别注入 write/flush/sync 的真实 OS 错误，断言未生成 report 文件记录或 closed。 |
| `tests::pressure_cleanup_uses_real_samples_and_stops_at_low_watermark` <!-- source-fn: pressure_cleanup_uses_real_samples_and_stops_at_low_watermark@3044 --> | 3044 | 无 → () | 对初始 75/95 的递减样本，断言逐次重采样、恰删两个后到 70，第三个保留，intent 原因为 disk_pressure，报告完整且非 hard。 |
| `tests::pressure_recheck_skips_deletion_when_other_cleanup_already_reached_target` <!-- source-fn: pressure_recheck_skips_deletion_when_other_cleanup_already_reached_target@3087 --> | 3087 | 无 → () | 首次高压、摘要后复测已到 65，要求不计划/不删除且无 intent，防止过时 pressure 决策。 |
| `tests::pressure_recheck_failure_leaves_the_epoch_without_a_delete_intent` <!-- source-fn: pressure_recheck_failure_leaves_the_epoch_without_a_delete_intent@3109 --> | 3109 | 无 → () | 首采样高压、复测注入 df 错，要求错误上抛、数据保留且无持久删除义务。 |
| `tests::pressure_below_high_does_not_delete_and_dry_run_never_fakes_free_space` <!-- source-fn: pressure_below_high_does_not_delete_and_dry_run_never_fakes_free_space@3135 --> | 3135 | 无 → () | 74 不启动 pressure；75 的 dry-run 可估算计划一个 epoch，但最终 available/percent 保持真实值且两目录仍在。 |
| `tests::unchanged_space_stops_pressure_cleanup_without_deleting_the_next_epoch` <!-- source-fn: unchanged_space_stops_pressure_cleanup_without_deleting_the_next_epoch@3164 --> | 3164 | 无 → () | 恒定 80 样本下只删首个，no_progress=true、目标未达/完整性 false，第二个必须保留。 |
| `tests::minimum_closed_age_protects_every_new_deletion_reason` <!-- source-fn: minimum_closed_age_protects_every_new_deletion_reason@3183 --> | 3183 | 无 → () | 分别使 age、bytes、pressure 超限，但设置 1 天最小关闭年龄，断言最近 epoch 无计划/无删除；pressure 未解决时仍报告不完整。 |
| `tests::pressure_with_only_protected_files_reports_unmet_target` <!-- source-fn: pressure_with_only_protected_files_reports_unmet_target@3215 --> | 3215 | 无 → () | 在 incomplete、active、legacy 均存在且 95% 高压时，验证不删受保护数据、hard=true、无 eligible 且目标未达。 |
| `tests::capacity_failure_after_deletion_does_not_continue_with_estimated_free_space` <!-- source-fn: capacity_failure_after_deletion_does_not_continue_with_estimated_free_space@3240 --> | 3240 | 无 → () | 首 epoch 删除后容量读取报错，要求立即停止，不能用预计收益继续删除第二个；展示失败非事务回滚。 |
| `tests::one_epoch_is_reclaimed_before_the_next_full_digest_pass` <!-- source-fn: one_epoch_is_reclaimed_before_the_next_full_digest_pass@3263 --> | 3263 | 无 → () | Unix 下同长篡改第二个 closed；worker 先成功删首个，再在第二个 digest 失败，证明不会先全库 hash 才回收首字节。 |
| `tests::epoch_rotation_manifest_and_restart_are_monotonic` <!-- source-fn: epoch_rotation_manifest_and_restart_are_monotonic@3282 --> | 3282 | 无 → () | 封存三段并验证 segment 0/1/2 和 JSON fixture 可解析，第二次 begin 必须编号 2 且目录不同。 |
| `tests::crash_after_start_manifest_never_reuses_epoch_or_adopts_temp_file` <!-- source-fn: crash_after_start_manifest_never_reuses_epoch_or_adopts_temp_file@3309 --> | 3309 | 无 → () | 移除首 epoch 目录并留合法临时 manifest 名模拟崩溃；重启编号递增，缺目录仍计 incomplete，临时内容不被收养。 |
| `tests::dry_run_protects_active_legacy_and_closed_files` <!-- source-fn: dry_run_protects_active_legacy_and_closed_files@3333 --> | 3333 | 无 → () | 同时准备 closed/active/legacy，断言只报告一个计划且 deleted=0，所有实际路径保留。 |
| `tests::apply_deletes_only_closed_prefix_and_restart_skips_deleted_epoch` <!-- source-fn: apply_deletes_only_closed_prefix_and_restart_skips_deleted_epoch@3355 --> | 3355 | 无 → () | apply 删除首 closed、保留后 active并核字节；丢弃第二次运行后新 begin 编号仍为 3，不重用已删除编号。 |
| `tests::lifecycle_manifests_are_group_readable_across_dynamic_user_runs` <!-- source-fn: lifecycle_manifests_are_group_readable_across_dynamic_user_runs@3378 --> | 3378 | 无 → () | Unix 完成 begin/close/delete 后逐个核 root marker 和四类清单权限为 0440，保证组读兼容动态用户运行。 |
| `tests::same_size_closed_epoch_mutation_fails_closed` <!-- source-fn: same_size_closed_epoch_mutation_fails_closed@3403 --> | 3403 | 无 → () | Unix 提权至可写权限并同长修改 raw；dry-run 候选摘要核验仍须发现 changed after close。 |
| `tests::status_target_inside_evidence_root_is_rejected_without_overwrite` <!-- source-fn: status_target_inside_evidence_root_is_rejected_without_overwrite@3424 --> | 3424 | 无 → () | 把 root marker 作为 status 目标，要求 write_status_file 拒绝并保持 marker 字节不变。 |
| `tests::interrupted_delete_intent_is_resumed_idempotently` <!-- source-fn: interrupted_delete_intent_is_resumed_idempotently@3439 --> | 3439 | 无 → () | 对 max_bytes/disk_pressure 手建 intent、移入 trash并删一文件；即使改成最小年龄 1 天仍恢复已授权删除，再次运行 deleted=0。 |
| `tests::missing_live_and_trash_after_delete_intent_fails_closed` <!-- source-fn: missing_live_and_trash_after_delete_intent_fails_closed@3483 --> | 3483 | 无 → () | 有 intent 却手动丢掉整个 live 且无 trash/tombstone，dry-run 也必须拒绝，不把失踪当成功删除。 |
| `tests::source_lock_rejects_parallel_retention_worker` <!-- source-fn: source_lock_rejects_parallel_retention_worker@3515 --> | 3515 | 无 → () | 预持 source 目录锁后启动 worker，断言 another worker 错且连容量闭包都未调用，保证采样发生在互斥区。 |
| `tests::incomplete_epoch_is_protected_without_leaking_later_closed_epochs` <!-- source-fn: incomplete_epoch_is_protected_without_leaking_later_closed_epochs@3538 --> | 3538 | 无 → () | 先崩溃 incomplete 再建 closed；保留前者但删除后者，完整性 false，证明保护缺口不阻塞独立后续 closed 的预算管理。 |
| `tests::crashed_newest_epoch_is_incomplete_and_blocks_complete_status` <!-- source-fn: crashed_newest_epoch_is_incomplete_and_blocks_complete_status@3560 --> | 3560 | 无 → () | 丢弃未关闭的最新 epoch，断言 active=0、incomplete=1 且 storage_complete=false，不能凭“最新编号”猜活跃。 |
| `tests::active_epoch_lease_allows_complete_status_and_rejects_second_producer` <!-- source-fn: active_epoch_lease_allows_complete_status_and_rejects_second_producer@3575 --> | 3575 | 无 → () | 持有首租约时第二 begin 被拒；低压 dry-run 判 active=1、incomplete=0，可报告完整。 |
| `tests::source_isolation_never_touches_other_catalog` <!-- source-fn: source_isolation_never_touches_other_catalog@3591 --> | 3591 | 无 → () | 两个 source 各有 closed，执行 crypto 配置只能删除 crypto，temperature 目录仍在。 |
| `tests::symlink_root_and_epoch_entries_fail_closed` <!-- source-fn: symlink_root_and_epoch_entries_fail_closed@3608 --> | 3608 | 无 → () | Unix 的 root symlink 被 begin 拒绝，epoch 内额外 symlink 被 close 拒绝；两条路径覆盖分层防线。 |
| `tests::manifest_gap_and_unknown_epoch_files_fail_closed` <!-- source-fn: manifest_gap_and_unknown_epoch_files_fail_closed@3630 --> | 3630 | 无 → () | 实际用重命名 started 1→2 制造清单序列/归属错误并要求 worker 失败；函数名虽含 unknown files，本体未单独构造未知 epoch 文件。 |
| `tests::watermarks_and_policy_are_integer_and_fail_closed` <!-- source-fn: watermarks_and_policy_are_integer_and_fail_closed@3651 --> | 3651 | 无 → () | 检查 69/70/75/90 精确分类 Normal/Low/High/Hard；只有前两者的该 fixture 可报告完整，避免浮点边界含糊。 |
| `tests::df_parser_uses_posix_1024_byte_blocks` <!-- source-fn: df_parser_uses_posix_1024_byte_blocks@3678 --> | 3678 | 无 → () | 对固定 df 行核 total/used/available 都按 1024 字节换算，不用十进制 KB。 |
| `tests::df_usage_excludes_reserved_blocks_and_never_overflows` <!-- source-fn: df_usage_excludes_reserved_blocks_and_never_overflows@3689 --> | 3689 | 无 → () | 700 used/250 available/1000 total 应向上取整为 74%；还验证近 u64::MAX、非法零/超总量容量及 block→bytes 溢出拒绝。 |

## 阅读与验证提示

- 阅读关联：[CLI 源码](../../../../../crates/pm-marketdata/src/bin/pm-recording-retention.rs)、[journal 源码](../../../../../crates/pm-marketdata/src/reference_evidence.rs)、[CLI 集成测试](../../../../../crates/pm-marketdata/tests/recording_retention_cli.rs)、[关闭基准](../../../../../crates/pm-marketdata/examples/benchmark_recording_epoch_close.rs)。主程序的关闭顺序见 [main.rs](../../../../../crates/pm-marketdata/src/main.rs)。
- 可在隔离开发环境运行 `cargo test -p pm-marketdata --lib recording_retention::tests`；本文档任务不运行它，也不运行 retention 二进制、服务脚本或 benchmark。后者包含实际创建和清理磁盘数据。
- 安全依赖 Unix 文件锁，Linux 生产路径额外依赖 `/proc/self/fd`。其他 Unix 路径回退的竞争保护较弱，不应将本实现描述为跨平台原子 dirfd unlink；一般文件权限也不防特权修改。
- 报告是单次调用结果，不保证整轮原子性；后续 epoch/df 失败时之前删除可能已生效。digest 验证有两道，但并不等于对所有任意并发恶意写入提供事务隔离。unknown 数据会阻断而非“保护后继续猜删”。
