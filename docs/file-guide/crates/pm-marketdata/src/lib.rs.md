# `crates/pm-marketdata/src/lib.rs`

源码：[lib.rs](../../../../../crates/pm-marketdata/src/lib.rs)，基线 `c676e9e`。

## 职责与关联

market-data 库的公开模块入口和扁平重导出层，使主程序、集成测试及其他 crate 可通过 `pm_marketdata::类型/函数` 使用组件。这里只组织 API，不运行采集任务。

## 主要类型与约束

- `#![forbid(unsafe_code)]` 禁止本 crate 自身使用 unsafe；不代表第三方依赖也完全没有 unsafe。
- 公开模块包括 config/discovery/gamma/runner/target_refresh，以及 metrics/observability、recording_retention/reference_evidence、redis、rest_audit/resync、ws。
- 重导出分组覆盖配置与来源/订阅集合；Gamma；统一指标及健康；tracing；录制 epoch/retention；Redis 物化视图/证据/发布通道；raw ingress/因果 journal；REST 审计与速率限制恢复；发现循环和隔离 target；WS 协议、连接、录制、命令与请求。
- `TargetRefreshRequest`、cause、floor、共享簿/连接状态实际定义在 ws 模块，worker/client 定义在 target_refresh；`RecordingEpoch` 与 writer report 来自 recording_retention，raw recorder 来自 ws。这些重导出不创建第二套类型。
- 公开模块路径与根重导出可并存；增加底层 public 项并不自动添加根导出，修改此页涉及的是 API 可见性而非运行时配置。

## 函数逐项说明

本文件无具名函数。出现的函数名都位于 `pub use` 声明，是引用既有定义，不应为它们在本文件虚构 `source-fn` 标记。

## 阅读与验证提示

按使用场景从这里跳到对应模块；主程序的大量 `use pm_marketdata::{...}` 和集成测试都依赖这一层。可列出 `cargo check -p pm-marketdata` 或 `cargo doc -p pm-marketdata --no-deps` 验证导出可用性。本页只描述基线导出，不保证未来 API 稳定性。
