# `crates/pm-core/src/lib.rs`

源码：[lib.rs](../../../../../crates/pm-core/src/lib.rs)；基线 `c676e9e`。

## 职责与关联
pm-core库根，公开shared_types与types供workspace其他crate使用；具体协议模型、固定点数和录制信封在types下实现。

## 主要类型与约束
crate级`deny(missing_docs)`要求公开API文档，`forbid(unsafe_code)`禁止unsafe；本文件没有直接声明领域类型或运行入口。

## 函数逐项说明
本文件无具名函数。两个pub mod是模块入口，不会自行连接服务或触发录制。

## 阅读与验证提示
从`src/types/mod.rs`继续查看BookLevel和价格重导出；`shared_types.rs`目前仅占位。可用`cargo test -p pm-core`验证库及集成测试。
