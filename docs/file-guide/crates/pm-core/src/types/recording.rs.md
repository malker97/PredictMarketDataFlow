# `crates/pm-core/src/types/recording.rs`

源码：[recording.rs](../../../../../../crates/pm-core/src/types/recording.rs)；基线 `c676e9e`。

## 职责与关联
定义录制器与重放器共用的JSONL版本信封，不执行文件读写。具体payload如何解析由消费者按kind决定，集成测试在`tests/recording_format.rs`。

## 主要类型与约束
`RECORDING_SCHEMA_VERSION=1`；每物理行应是一份包含recv_ts_us/kind/payload/v的JSON对象。RecordingKind序列化为`ws_event`或`rest_book`，payload保持serde_json::Value以保留新增字段。recv_ts_us是本地接收微秒，不是交易所时间，也不应覆盖重放行顺序。RecordingLine派生Deserialize不会自动拒绝未知v，必须显式validate_version。RecordingVersionError记录found。

## 函数逐项说明
| 函数 | 行号 | 输入 → 输出；行为、失败与副作用 |
|---|---:|---|
| `RecordingLine::new` <!-- source-fn: new@49 --> | 49 | recv_ts_us、kind、Value→Self；保存原数据并固定v为当前常量，不校验payload内容，无IO。 |
| `RecordingLine::validate_version` <!-- source-fn: validate_version@59 --> | 59 | &self→Result<(),RecordingVersionError>；仅v等于1通过，否则返回包含原v的错误，不猜测未来格式。 |
| `RecordingVersionError::fmt` <!-- source-fn: fmt@76 --> | 76 | formatter→fmt::Result；输出发现版本和预期版本，写出失败通过fmt错误返回。 |

## 阅读与验证提示
命令：`cargo test -p pm-core --test recording_format`。注意JSON数据模型无损并不表示保留原始空格/键顺序；本模块也不强制换行或flush策略。
