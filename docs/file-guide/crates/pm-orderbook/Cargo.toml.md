# `crates/pm-orderbook/Cargo.toml`

源码：[Cargo.toml](../../../../crates/pm-orderbook/Cargo.toml)；基线：`c676e9e`。

## 职责与关联

声明订单簿 workspace crate `pm-orderbook`，库入口为 [src/lib.rs](../../../../crates/pm-orderbook/src/lib.rs)。同包的 [回放模块](src/replay.rs.md)、[hash 失败分析 example](examples/analyze_hash_failures.rs.md)、[二元 ask 分析 example](examples/analyze_binary_ask_efficiency.rs.md) 与 [集成测试](tests/replay.rs.md) 共用这些依赖。此 manifest 不启动服务或部署任务。

## 主要类型与约束

- `[package]`：包名固定，`version.workspace=true`、`edition.workspace=true` 从 [workspace manifest](../../../../Cargo.toml) 继承，不能仅据本文件推断版本数字。
- `[lib] path="src/lib.rs"`：明确库入口；未声明自定义 bin，examples/tests 采用 Cargo 默认目录发现机制。
- `pm-core` 是 `../pm-core` 路径依赖，提供市场事件、录制行、REST 及定点价量类型。
- `serde` 的 derive feature 与 `serde_json` 支持协议/分析输入输出；`hex` 提供摘要十六进制；`sha1` 用于订单簿 summary hash，`sha2` 用于分析文件/事件的 SHA-256。两种摘要用途不同，不能把文件 SHA 当服务器盘口 hash。
- 未声明 feature、可选依赖或 dev-dependencies；examples 的依赖也直接来自 dependencies。具体锁定版本以 Cargo.lock 为准。

## 函数逐项说明

本文件无具名函数。TOML 描述 Cargo 包与依赖解析，不包含运行时更新、校验或回放逻辑。

## 阅读与验证提示

本地命令：`cargo check -p pm-orderbook --all-targets`、`cargo test -p pm-orderbook`。这些命令可能编译或更新 target 缓存，不属于运维操作；文档任务不需要为 manifest 单独调用线上系统。
