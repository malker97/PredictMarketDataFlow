# `crates/pm-marketdata/src/observability.rs`

源码：[observability.rs](../../../../../crates/pm-marketdata/src/observability.rs)，基线 `c676e9e`。

## 职责与关联

负责进程全局 tracing 初始化和稳定结构化字段约定。业务模块发 tracing event，本文件选择 compact 或逐行 JSON 编码；不生成业务指标，也不实现 Redis health 判定。`lib.rs` 重导出初始化 API、LogFormat 和常量，主程序可显式选择格式或走环境入口。

## 主要类型与约束

- `LOG_FORMAT_ENV` 为 `PM_MARKETDATA_LOG_FORMAT`，合法值 compact/json，大小写不敏感；未知/缺失/非 Unicode 均回 compact，不报配置错误。
- `TRACING_FIELD_CONVENTIONS` 列出 asset_id/source/component/event_type：asset_id 仅用于资产级事件；message 是给人看的描述，不是机器解析合同。这里只声明约定，不强制每个 event 拥有这些字段。
- `LogFormat` 默认 Compact。JSON 使用自定义 `JsonEventFormatter`，直接收集 event 字段，再补 timestamp_ms/level/target，输出单行 JSON+换行；若事件自行带同名保留键，会被格式器覆盖。
- `JsonFieldVisitor` 存 serde_json Map，保留数值和布尔的 JSON 类型，Debug 字段转字符串。不可表达的浮点数变 null。格式器不使用传入 span context，因此不能假设 span 字段自动展平进每条 JSON。
- subscriber 是进程全局，只能成功初始化一次；返回初始化错误而非替换已有 subscriber。本文件没有内嵌测试，也无网络/文件轮转/持久化日志管理。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `LogFormat::from_env` <!-- source-fn: from_env@38 --> | 38 | 无 → LogFormat | 读取格式环境变量，以忽略 ASCII 大小写识别 json/compact；其他值或读取错误回 Compact。不会 trim 值或安装 subscriber。 |
| `init_tracing` <!-- source-fn: init_tracing@50 --> | 50 | LogFormat → Result<(),boxed Error> | Compact 用 tracing_subscriber 紧凑 formatter，Json 用自定义 event formatter，调用 try_init 安装全局 subscriber。重复初始化等错误向上传递，不强制覆盖。 |
| `init_tracing_from_env` <!-- source-fn: init_tracing_from_env@60 --> | 60 | 无 → Result<()> | 串联 from_env 与 init_tracing，环境格式选择和初始化错误处理保持独立。 |
| `JsonEventFormatter::format_event` <!-- source-fn: format_event@72 --> | 72 | context/writer/event → fmt Result | 用 visitor 收集 event 字段，以 UNIX 整数毫秒、level、target 覆盖保留键，再序列化并 writeln。时钟早于 epoch 归零、超大值饱和；JSON 编码错误转 fmt::Error，写出错误也上抛，不消费 span context。 |
| `JsonFieldVisitor::record_f64` <!-- source-fn: record_f64@111 --> | 111 | field/f64 → () | 有限可序列化浮点数保持 JSON Number，NaN/Infinity 变 Null，再按字段名存入 Map。 |
| `JsonFieldVisitor::record_i64` <!-- source-fn: record_i64@120 --> | 120 | field/i64 → () | 保留有符号整数类型写入 Map，不转换成文本，便于日志消费端精确处理。 |
| `JsonFieldVisitor::record_u64` <!-- source-fn: record_u64@125 --> | 125 | field/u64 → () | 把无符号整数作为 JSON Number 存储，时间/计数不经浮点转换。 |
| `JsonFieldVisitor::record_bool` <!-- source-fn: record_bool@130 --> | 130 | field/bool → () | 存 JSON Bool 而非 true/false 字符串；只影响当前 event 的字段集合。 |
| `JsonFieldVisitor::record_str` <!-- source-fn: record_str@135 --> | 135 | field/&str → () | 复制字符串为 JSON String，转义交给 serde_json，不手工拼 JSON。 |
| `JsonFieldVisitor::record_debug` <!-- source-fn: record_debug@140 --> | 140 | field/&dyn Debug → () | 用 Debug 格式生成字符串后存入 Map；复杂值不会被递归变为结构化对象，其内部格式不应当稳定协议。 |

## 阅读与验证提示

- 关联：[重导出 lib.rs](../../../../../crates/pm-marketdata/src/lib.rs)、[metrics 结构化日志](../../../../../crates/pm-marketdata/src/metrics.rs)、[main.rs](../../../../../crates/pm-marketdata/src/main.rs)。可用 `rg -n 'init_tracing|TRACING_FIELD_CONVENTIONS|PM_MARKETDATA_LOG_FORMAT' crates/pm-marketdata` 只读检查接线。
- 可在隔离环境用 `cargo test -p pm-marketdata` 验证编译与相关测试；文档任务不启动 daemon 检查日志，不读真实环境凭证。全局 subscriber 测试应考虑重复初始化冲突，不把不同格式切换当运行期可重配能力。
