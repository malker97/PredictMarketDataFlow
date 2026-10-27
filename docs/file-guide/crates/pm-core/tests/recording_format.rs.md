# `crates/pm-core/tests/recording_format.rs`

源码：[recording_format.rs](../../../../../crates/pm-core/tests/recording_format.rs)；基线 `c676e9e`。

## 职责与关联
验证`types::recording`的共享录制信封结构与版本拒绝机制；只操作内存JSON，不创建录制文件或访问服务。

## 主要类型与约束
使用RecordingLine、RecordingKind、RecordingVersionError与版本常量。测试刻意区分“能反序列化未知v”和“允许消费未知v”；字段形状通过Value相等比较，不比较字符串字段顺序。

## 函数逐项说明
| 函数 | 行号 | 输入 → 输出；行为、失败与副作用 |
|---|---:|---|
| `version_one_line_has_the_stable_json_shape` <!-- source-fn: version_one_line_has_the_stable_json_shape@7 --> | 7 | 无→()；new创建微秒时间/ws_event/payload行，断言JSON恰有四字段且v=1，再断言常量与validate_version成功；序列化或断言失败panic。 |
| `unknown_recording_version_is_preserved_then_rejected` <!-- source-fn: unknown_recording_version_is_preserved_then_rejected@28 --> | 28 | 无→()；反序列化rest_book、v=2成功，随后validate_version必须返回found=2的明确错误；失败panic。 |

## 阅读与验证提示
命令：`cargo test -p pm-core --test recording_format`。此文件不验证JSONL行边界、真实磁盘IO或payload的协议内容，后两者属于录制/重放消费者。
