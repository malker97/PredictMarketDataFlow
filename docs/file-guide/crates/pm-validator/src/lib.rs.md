# `crates/pm-validator/src/lib.rs`

源码：[lib.rs](../../../../../crates/pm-validator/src/lib.rs)，基线 `c676e9e`。

## 职责与关联

库入口仅组织模块和公共 API，目标是独立、只读地对比 Redis 物化订单簿与 CLOB REST。CLI `src/main.rs` 和集成测试经这些 re-export 调用引擎，不需要访问私有模块路径。

## 主要类型与约束

- `#![forbid(unsafe_code)]` 禁止此 crate 的 unsafe 代码。
- `clients`、`model`、`validator`、`report`、`evidence_io`、`reconciliation` 为私有模块，通过 `pub use` 选择性导出；`retirement` 则直接为公共模块。
- `clients` 导出 key 构造器、Redis/REST reader trait、boxed future、生产 client 及错误；注入接口使引擎测试无需连接 Redis 或 REST。
- `model` 导出视图文档、`Verdict`、独立的 `ContentComparison`、diff/hash、inspection、history/round/summary 与 reference-fork 候选和证明数据结构。`VIEW_SCHEMA_VERSION=2` 是 Redis 视图版本；`REFERENCE_FORK_SCHEMA_VERSION=5` 是旁路报告版本，不可互换。
- `validator` 导出 `MirrorValidator`、`ValidatorConfig`、配置错误与三类默认阈值。
- `report` 导出 `HistoryTracker`、`ReferenceForkTracker`、`JsonlWriter` 及其错误；严格历史与回顾性 v2 接受投影彼此分离。
- `evidence_io` 导出证据 key、Redis 读取和文件证据证明运行时入口；`reconciliation` 导出 preflight、verify、raw SHA-1、输入/见证/谱系/状态类型。它们负责独立证据授权，不能只凭 REST 与 WS hash 不同就宣称 reference fork。
- `retirement` 为目录轮换时的退役观察/验证提供 API，退役见证不授权订单簿内容。

## 函数逐项说明

本文件无具名函数。`pub use` 引用的函数实现在其原文件，既不是这里新增的声明，也没有这里的 source-fn 标记。

## 阅读与验证提示

按 `clients.rs → validator.rs → model.rs/report.rs` 理解普通检查；证明链再查 `reconciliation.rs` 与 `evidence_io.rs`。相关测试为 `tests/validator.rs`、`tests/reconciliation.rs` 和 `report.rs` 内嵌测试。可运行 `cargo check -p pm-validator --lib`、`cargo test -p pm-validator --test validator`（本任务不执行）。这里不包含 CLI 参数解析、文件打开或调度逻辑。
