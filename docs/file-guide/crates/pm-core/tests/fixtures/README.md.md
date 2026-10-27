# `crates/pm-core/tests/fixtures/README.md`

源码：[README.md](../../../../../../crates/pm-core/tests/fixtures/README.md)；基线 `c676e9e`。

## 职责与关联
说明同目录JSON fixtures来源：手工转录官方CLOB market WS与GET /book文档样例，而非统一声称来自生产采集。event_model.rs通过include_str消费这些文件。

## 主要类型与约束
保留TODO(T0.2)：用真实录制流量替换或补充样本，并重新执行解析/往返断言。这是待办，不表示已完成。该README只提供目录级来源声明，不能代替每份后来样本的可核验采集证明。

## 函数逐项说明
本文件无具名函数，只有说明和TODO，没有可执行步骤或IO副作用。

## 阅读与验证提示
命令：`cargo test -p pm-core --test event_model`。文档样本通过不等于完整覆盖当前线上协议；检查具体fixture和测试断言，不从历史任务编号推断状态。
