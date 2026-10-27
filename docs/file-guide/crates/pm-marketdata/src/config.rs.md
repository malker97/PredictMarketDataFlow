# `crates/pm-marketdata/src/config.rs`

源码：[config.rs](../../../../../crates/pm-marketdata/src/config.rs)，基线 `c676e9e`。

## 职责与关联

集中加载守护进程配置，将文本字段转换成 Gamma、主 WS、REST 重同步、审计、Redis、指标和健康组件的类型化配置。`main.rs` 在启动及 `--check-config` 时调用；加载文件是本模块主要 IO，构造组件配置本身不联网。

## 主要类型与约束

- `DaemonConfigError` 保存可显示的错误字符串；`DaemonConfig` 是一个进程、一个 `MarketSource` 的完整配置。`FIELD_ENV` 精确列出 60 个环境变量映射，通常为字段名的大写加 `PM_MD_`，但如 `redis_coalesce_window` 对外名是 `redis_coalesce_ms`。
- 值优先级：组件默认值 < 选中的平面 TOML < `PM_MD_*`。文件路径优先级：CLI `--config` > 非空 `PM_MD_CONFIG`；只读一个文件，不叠加两个文件。文件层即使将被环境覆盖，也会先解析并应用，错误不会被后续合法值掩盖；非 UTF-8 环境值报错。
- 默认来源 `crypto-hourly`、四种币全选、录制目录 `recordings`、队列 8192、成功发现间隔 60 秒、发现及 WS 退避 1–60 秒。其他默认值从对应组件的 `Default` 获取，不在这里另造一套。发现结束窗口按来源默认为 6 小时/72 小时，显式覆盖对两个来源共用。
- TOML 是手写的**平面标量子集**：不支持 section、数组或完整 TOML 语法；币种用逗号分隔字符串。双引号字符串采用 JSON 字符串转义规则，单引号按字面值处理；裸数字可带下划线。重复字段、未知字段、空值与不闭合引号失败。
- 分页数量、队列/并发、尝试次数、速率请求数、指标窗口和健康失败阈值须大于零；多数超时/周期也须大于零。四类退避要求初始值非零、上限不小于初值；WS level 仅 1–3。REST 回滚重试下限至少 500ms，速率周期除以请求数至少 1ns。
- Redis snapshot、retired-evidence、health TTL 至少一秒；top TTL 为零表示持久键，否则至少一秒且严格大于 republish 间隔。republish 为零关闭周期重发；coalesce 与 retired settle delay 允许零。SLO 空字符串或 `none` 禁用，微秒数零仍是 `Some(0)`。空 `redis_url` 禁用发布，其余非空 URL 由 Redis 客户端校验。
- Gamma/CLOB URL 限 http/https，WS 限 ws/wss，必须有 host；此处并不检查目标连通性。录制路径只检查非空，不提前创建或验证写权限。日志导出完全遮蔽 Redis URL，其他 endpoint 去用户信息、query、fragment，但保留 path。

## 函数逐项说明

### 配置对象与转换

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `DaemonConfigError::new` <!-- source-fn: new@136 --> | 136 | 可转字符串 → 错误 | 保存消息，不附加来源也不执行 IO。 |
| `DaemonConfig::default` <!-- source-fn: default@269 --> | 269 | 无 → 配置 | 汇总各组件默认值并补齐守护进程路径、来源、刷新和健康报告设置；默认不启用 Redis。 |
| `DaemonConfig::load` <!-- source-fn: load@348 --> | 348 | 可选 CLI 路径 → `Result<Self>` | 按上述路径和值优先级读取、应用配置，最后统一验证；读取、文本转换、解析或边界失败均返回错误。 |
| `gamma_client_config` <!-- source-fn: gamma_client_config@390 --> | 390 | 配置引用 → Gamma 配置 | 复制 endpoint、分页和超时，并将有效发现窗口显式设为 `Some`；User-Agent 沿用默认。 |
| `effective_discovery_end_window` <!-- source-fn: effective_discovery_end_window@403 --> | 403 | 配置引用 → `Duration` | 有覆盖就返回覆盖，否则按当前来源选择 6h/72h。 |
| `market_ws_config` <!-- source-fn: market_ws_config@410 --> | 410 | 配置引用 → WS 配置 | 组装连接退避、心跳、收发/关闭期限、批次静默期和订阅选项；不建立连接。 |
| `clob_rest_client_config` <!-- source-fn: clob_rest_client_config@430 --> | 430 | 配置引用 → CLOB 配置 | 覆盖 REST origin 和请求超时，其余字段继承组件默认值。 |
| `resync_worker_config` <!-- source-fn: resync_worker_config@440 --> | 440 | 配置引用 → worker 配置 | 传递并发、重试次数/退避、回滚重试下限及均匀请求速率。 |
| `rest_audit_config` <!-- source-fn: rest_audit_config@456 --> | 456 | 配置引用 → 审计配置 | 返回轮询间隔与持续分歧确认间隔，二者不是同一周期。 |
| `redis_publisher_config` <!-- source-fn: redis_publisher_config@465 --> | 465 | 配置引用 → 发布配置 | 带来源、队列、TTL、归档 settle、心跳和退避；producer id 暂为 `unbound`，由入口替换为实际 run id。 |
| `metrics_config` <!-- source-fn: metrics_config@486 --> | 486 | 配置引用 → 指标配置 | 为统一 registry 传入来源、窗口容量、四阶段 SLO 与汇总周期。 |
| `health_policy` <!-- source-fn: health_policy@502 --> | 502 | 配置引用 → 健康策略 | 返回发现失败、WS 失败和脏簿持续时间的判败阈值。 |
| `redacted_json` <!-- source-fn: redacted_json@512 --> | 512 | 配置引用 → JSON | 输出所有有效配置，时长以字段对应单位导出；使用脱敏 endpoint 和 Redis 占位符，供启动日志与配置检查使用。 |
| `apply` <!-- source-fn: apply@666 --> | 666 | 可变配置、字段、文本 → `Result<()>` | 逐字段调用专用解析器并赋值；未知字段失败，Redis 空值特判为 `None`。只修改当前字段，不在每次赋值后验证跨字段关系。 |
| `validate` <!-- source-fn: validate@822 --> | 822 | 配置引用 → `Result<()>` | 检查本页列出的非零、范围、退避、TTL、速率和 URL 约束；Redis 仅构造客户端验证 URL，不请求服务。 |
| `from_layers`（测试专用） <!-- source-fn: from_layers@927 --> | 927 | 可选文件文本、字段值列表 → `Result<Self>` | 在内存模拟默认/文件/环境三层后验证，不修改真实进程环境或读文件。 |

### 文本解析与边界 helper

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `parse_flat_toml` <!-- source-fn: parse_flat_toml@945 --> | 945 | 文本 → 有序字段表或错误 | 逐行剥注释、拆首个等号、检查裸 key 和标量；重复键及 section 被拒绝，错误携带行号。 |
| `strip_toml_comment` <!-- source-fn: strip_toml_comment@988 --> | 988 | 单行 → 注释前切片或错误 | 追踪单/双引号及双引号转义，仅把引号外 `#` 当注释；引号未闭合报错。 |
| `parse_toml_scalar` <!-- source-fn: parse_toml_scalar@1009 --> | 1009 | 值文本 → 字符串或错误 | 解码 JSON 风格双引号、截取单引号或保留裸值；拒绝空值及裸值中的引号。 |
| `parse_source` <!-- source-fn: parse_source@1031 --> | 1031 | 字段、值 → 来源或错误 | 去空白后仅接受精确的两个来源名称，不做大小写归一化。 |
| `parse_crypto_symbols` <!-- source-fn: parse_crypto_symbols@1043 --> | 1043 | 字段、逗号文本 → 币种列表或错误 | 解析别名、跳过空 token、保持首次顺序去重；未知币及最终空列表失败。 |
| `parse_log_format` <!-- source-fn: parse_log_format@1068 --> | 1068 | 字段、文本 → 格式或错误 | 忽略大小写与首尾空白，仅接受 compact/json。 |
| `parse_bool` <!-- source-fn: parse_bool@1076 --> | 1076 | 字段、文本 → bool 或错误 | 接受 true/1/yes/on 及 false/0/no/off，忽略大小写；其他值报字段错误。 |
| `parse_string` <!-- source-fn: parse_string@1084 --> | 1084 | 字段、文本 → 非空字符串或错误 | trim 后拒绝空白串，否则返回拥有所有权的值。 |
| `parse_number<T>` <!-- source-fn: parse_number@1093 --> | 1093 | 字段、文本 → `T` 或错误 | 去首尾空白和全部下划线后调用 `FromStr`；实际使用无符号目标类型，因此负数和溢出失败。 |
| `parse_millis` <!-- source-fn: parse_millis@1104 --> | 1104 | 字段、文本 → 毫秒时长或错误 | 经数值解析后构造 `Duration`，允许零，交由验证层限制。 |
| `parse_seconds` <!-- source-fn: parse_seconds@1108 --> | 1108 | 字段、文本 → 秒时长或错误 | 与毫秒 helper 同构，但单位为秒。 |
| `parse_optional_micros` <!-- source-fn: parse_optional_micros@1112 --> | 1112 | 字段、文本 → 可选微秒时长或错误 | 空或大小写无关的 none 返回 `None`，其他值解析为 `Some(Duration)`。 |
| `invalid_value` <!-- source-fn: invalid_value@1120 --> | 1120 | 字段、原值、原因 → 错误 | 拼接统一非法值消息；不是日志脱敏函数，错误可能包含输入值。 |
| `require_nonzero` <!-- source-fn: require_nonzero@1124 --> | 1124 | 字段、整数 → `Result<()>` | 零返回“必须大于零”，其余通过。 |
| `require_duration` <!-- source-fn: require_duration@1134 --> | 1134 | 字段、时长 → `Result<()>` | 拒绝零时长，不检查上下限关系。 |
| `require_backoff` <!-- source-fn: require_backoff@1144 --> | 1144 | 标签、初始/上限 → `Result<()>` | 先验证初始非零，再拒绝上限低于初始；允许相等。 |
| `require_nonempty_path` <!-- source-fn: require_nonempty_path@1158 --> | 1158 | 字段、路径 → `Result<()>` | 只检查 OS 字符串非空，不检查存在性、权限或可用容量。 |
| `validate_url` <!-- source-fn: validate_url@1166 --> | 1166 | 字段、URL、允许协议 → `Result<()>` | Reqwest URL 解析后检查 scheme 和 host；不发起网络访问。 |
| `redact_endpoint` <!-- source-fn: redact_endpoint@1187 --> | 1187 | URL → 安全展示字符串 | 清除用户名、密码、查询与 fragment；解析失败返回 `<invalid>`。 |
| `log_format_name` <!-- source-fn: log_format_name@1198 --> | 1198 | 格式枚举 → 静态字符串 | 映射 compact/json，用于 JSON 展示。 |
| `duration_ms` <!-- source-fn: duration_ms@1205 --> | 1205 | 时长 → `u64` | 取整数毫秒，超出 `u64` 时饱和到最大值。 |
| `optional_duration_us` <!-- source-fn: optional_duration_us@1209 --> | 1209 | 可选时长 → 可选整数 | 保留 `None`，微秒转换溢出时饱和。 |
| `usize_u64` <!-- source-fn: usize_u64@1213 --> | 1213 | 容量整数 → `u64` | 用于统一非零检查，转换溢出时取最大值而不是 panic。 |

### 内嵌测试

各测试无参数、返回 `()`，失败通过断言/`expect` panic；只用内存层配置，不访问服务。

| 函数 | 行号 | 具体验证 |
|---|---:|---|
| `environment_layer_overrides_flat_toml` <!-- source-fn: environment_layer_overrides_flat_toml@1222 --> | 1222 | 环境替换来源与间隔、空 Redis 值清除文件设置，未覆盖的 JSON 日志格式保留。 |
| `crypto_symbols_default_filter_and_reject_invalid_values` <!-- source-fn: crypto_symbols_default_filter_and_reject_invalid_values@1247 --> | 1247 | 默认四币、btc/eth 别名及去重生效；空选择和未知币失败。 |
| `discovery_end_window_defaults_by_source_and_accepts_common_override` <!-- source-fn: discovery_end_window_defaults_by_source_and_accepts_common_override@1269 --> | 1269 | 验证 6h/72h 默认和环境覆盖文件的统一窗口。 |
| `parser_preserves_hash_inside_quoted_string` <!-- source-fn: parser_preserves_hash_inside_quoted_string@1300 --> | 1300 | 引号内路径的 `#` 保留，后面的行尾注释移除。 |
| `unknown_toml_field_is_rejected` <!-- source-fn: unknown_toml_field_is_rejected@1310 --> | 1310 | 拼错配置字段必须报错，不能静默忽略。 |
| `invalid_backoff_relationship_is_rejected` <!-- source-fn: invalid_backoff_relationship_is_rejected@1317 --> | 1317 | WS 初始 2s、上限 1s 不能通过验证。 |
| `snapshot_rollback_retry_floor_is_configurable_and_bounded` <!-- source-fn: snapshot_rollback_retry_floor_is_configurable_and_bounded@1334 --> | 1334 | 750ms 可传到 worker，499ms 被拒绝。 |
| `ws_deadlines_default_override_and_reject_zero` <!-- source-fn: ws_deadlines_default_override_and_reject_zero@1352 --> | 1352 | 检查 30s/15s/1s 默认、文件与环境覆盖、映射与脱敏 JSON，以及三个期限的非零约束。 |
| `batch_finalize_quiet_period_defaults_configures_and_rejects_zero` <!-- source-fn: batch_finalize_quiet_period_defaults_configures_and_rejects_zero@1389 --> | 1389 | 50ms 默认及 75ms 覆盖传递到 WS/JSON，零静默期非法。 |
| `rest_audit_timing_defaults_configures_and_rejects_zero` <!-- source-fn: rest_audit_timing_defaults_configures_and_rejects_zero@1413 --> | 1413 | 检查 1s 审计/5s 确认默认、分层覆盖和 JSON，拒绝任一零周期。 |
| `effective_config_redacts_redis_credentials` <!-- source-fn: effective_config_redacts_redis_credentials@1460 --> | 1460 | 带密码 Redis URL 在有效配置输出中仅留下脱敏占位符。 |
| `redis_republish_interval_defaults_configures_and_disables` <!-- source-fn: redis_republish_interval_defaults_configures_and_disables@1472 --> | 1472 | 60s 默认，环境零覆盖文件 15s，并传给发布配置及 JSON。 |
| `redis_top_ttl_defaults_configures_disables_and_rejects_unsafe_values` <!-- source-fn: redis_top_ttl_defaults_configures_disables_and_rejects_unsafe_values@1494 --> | 1494 | 验证 180s 默认、零禁用以及 top TTL 小于或等于默认 60s 重发周期均失败。 |

## 阅读与验证提示

重点对照入口 `main.rs` 的组件构造与 `gamma.rs` 的来源窗口。可本地运行 `cargo test -p pm-marketdata config::tests` 或 `cargo run -p pm-marketdata --bin pm-marketdata -- --check-config --offline`（会读取实际配置/环境，使用前确认环境）。这里的脱敏只覆盖有效配置 JSON，不代表所有加载错误也已脱敏；没有真实 API 连通性保证。
