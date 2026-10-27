# `crates/pm-marketdata/src/bin/pm-recording-retention.rs`

源码：[pm-recording-retention.rs](../../../../../../crates/pm-marketdata/src/bin/pm-recording-retention.rs)，基线 `c676e9e`。

## 职责与关联

独立保留 worker 的命令行入口：解析策略、预验 status 目标、调用库的 retention、安全输出机器可读报告并选择进程退出码。实际 epoch/manifest/摘要/删除边界由 `recording_retention.rs` 实现，此入口不自行遍历猜删文件。默认 dry-run，只显式 `--apply` 才允许删除；本讲解不执行该二进制。

## 主要类型与约束

- `Cli` 包含 `RetentionConfig` 与可选外部 status_file。root/source 必填；默认 max_age=604800 秒（7 天）、max_managed_bytes=53687091200（50 GiB）、min_closed_age=0、水位 70/75/90。
- 参数支持 `--max-age-secs`、`--min-closed-age-secs`、`--max-managed-bytes`/别名 `--max-bytes`、三个 percent、status-file、dry-run/apply、help。模式旗标即使重复同一种也报错；其他参数重复由后值覆盖。无 `--flag=value` 特殊解析。
- 路径值直接保留 OsString，source/数字/旗标要求 UTF-8。数字解析 u64，percent 仅先检查可装 u8（0–255），真正 `0<low<high<hard<=100`、正 age/bytes 在库调用中验证。
- `FailureReport` 为 schema/source/root/time/mode 加 retention_failures=1、recording_storage_complete=false 与 error；不是完整 `RetentionReport`。失败 JSON 在 stderr，成功 JSON 在 stdout；成功可写 status，worker 失败时也尽力写外部失败 status。
- status 目标先于 retention 扫描/删除验证，必须位于 evidence root 外并满足库的文件身份规则。成功/失败路径都使用临时文件、sync、rename、sync 父目录替换；因此 dry-run 不删除 evidence，但可写配置的外部 status。
- 成功 worker 报告若 hard breached，任何模式都退出失败；apply 下 pressure 触发但未达 low 也失败。dry-run 只有未达 low、非 hard 时仍可成功退出，即使 storage_complete=false；incomplete 本身也不直接控制退出码。解析、unsafe status、status 写失败、worker Err 都失败。

## 函数逐项说明

### 生产入口与工具

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `main` <!-- source-fn: main@36 --> | 36 | 进程 args → ExitCode | 解析或 help 后返回，先校验 status 路径，再运行 retention；成功打印报告并可写 status，按 hard/未解决 apply pressure 判退出码。worker 错误构造失败 JSON 到 stderr，尽力原子写 status，最终失败；JSON expect 依赖报告类型可序列化。 |
| `parse_cli` <!-- source-fn: parse_cli@107 --> | 107 | OsString 迭代器 → Result<Option<Cli>,String> | 跳过 argv[0]，装默认值并逐个消费旗标和值；help 直接打印且返回 None，未知项/模式重复/缺必填返回错误。Some Cli 只表示语法解析通过，不代表 root、manifest、水位已经安全验证。 |
| `string_value` <!-- source-fn: string_value@178 --> | 178 | args/flag → Result String | 取下一项并要求合法 UTF-8；缺值或非法编码产生带 flag 的文本错误，不读取环境代替。 |
| `path_value` <!-- source-fn: path_value@185 --> | 185 | args/flag → Result PathBuf | 下一项直接变 PathBuf，保留非 UTF-8 路径能力；只检查存在一个参数，不在此创建或 canonicalize。 |
| `number_value` <!-- source-fn: number_value@191 --> | 191 | args/flag → Result u64 | 经 string_value 后十进制 parse，无符号整数失败附解析错误；不接受负数，不在此验证业务正值限制。 |
| `percent_value` <!-- source-fn: percent_value@197 --> | 197 | args/flag → Result u8 | 从 u64 尝试转换 u8，超过 255 报错；100 以上但在 u8 内的值留待库的 policy 校验拒绝。 |
| `write_atomic_status` <!-- source-fn: write_atomic_status@202 --> | 202 | path/bytes/root/source → Result<(),String> | 为失败报告复用库的 status 身份验证，create-new 临时文件写 bytes+换行并 sync，rename 后 sync 父目录。错误转字符串上抛；不会对 evidence root 内任意文件直接覆盖，部分失败可能留临时文件。 |
| `unix_time_ms` <!-- source-fn: unix_time_ms@231 --> | 231 | 无 → u64 | 当前 UNIX 毫秒，大值饱和、早于 epoch 归零，用于失败报告/临时名；与库的“时钟错误返回 Err”版本不同。 |
| `print_help` <!-- source-fn: print_help@238 --> | 238 | 无 → () | 将用法、默认策略、legacy 永不采用/删除及 pressure 追 low 的说明打印到 stdout；不触发扫描或删除。 |

### 内嵌测试

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `tests::defaults_to_dry_run_and_configurable_limits` <!-- source-fn: defaults_to_dry_run_and_configurable_limits@262 --> | 262 | 无 → () | 只传 root/source 的参数数组，断言 dry-run、7天、50GiB、最小年龄零；路径只是解析 fixture，不实际打开目录。解析/断言失败会 panic。 |
| `tests::apply_and_alias_are_explicit` <!-- source-fn: apply_and_alias_are_explicit@279 --> | 279 | 无 → () | 使用 --max-bytes 100、--min-closed-age-secs 86400、--apply，检查别名、最小年龄和模式都进入 config；不执行 retention。 |

## 阅读与验证提示

- 关联：[保留库](../../../../../../crates/pm-marketdata/src/recording_retention.rs)、[CLI 集成测试](../../../../../../crates/pm-marketdata/tests/recording_retention_cli.rs)。closed/protected/budget/disk pressure 的逐文件安全边界以库实现为准，hard 绝不允许越过 active、incomplete、recent、legacy 保护。
- 可列出 `cargo test -p pm-marketdata --bin pm-recording-retention` 验证纯参数测试；`cargo test -p pm-marketdata --test recording_retention_cli` 会启动二进制并对隔离 fixture 执行真实保留流程。本文档任务均未运行，不给出对生产路径的 apply 命令。
- 失败报告的 root 采用 config 原值，库的成功报告采用 canonical root；不要假设两种报告字段集合与所有身份呈现细节完全相同。运维消费端应识别 retention_failures/error，并注意 stdout 有 JSON 不等于退出成功。
