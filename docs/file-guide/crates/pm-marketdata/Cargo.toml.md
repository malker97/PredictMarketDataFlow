# `crates/pm-marketdata/Cargo.toml`

源码：[Cargo.toml](../../../../crates/pm-marketdata/Cargo.toml)，基线 `c676e9e`。

## 职责与关联

market-data crate 的 Cargo manifest，声明包、主二进制、运行/测试依赖与可选测试 feature；它不是 daemon 运行时平面 TOML 配置。版本与 edition 继承 workspace。

## 主要类型与约束

- 包名 `pm-marketdata`，显式二进制同名，入口 `src/main.rs`；未配置 `autobins=false`，不能把显式条目误读为只有这一个可发现的 bin。
- `pm-core`、`pm-orderbook` 是相邻本地 crate：提供事件模型、严格价格/数量和验证簿状态机。开发依赖 `pm-validator` 用于测试/验证关联。
- Tokio 启用 full/test-util，承载任务、信号、通道及暂停时钟测试；futures-util 关闭默认 feature，只开 sink/std；tokio-tungstenite 提供 WS 与 rustls webpki 根证书。
- Reqwest 关闭默认 feature，开启 rustls-tls/json；Redis 0.27.6 开 tokio-comp。Serde/serde_json 处理接口与证据格式，thiserror 生成错误，tracing/tracing-subscriber 处理观测。
- getrandom、hex、sha1/sha2 支撑 run id/摘要/证据；libc 支撑文件系统等底层接口。依赖声明的范围不是 Cargo.lock 的精确解析版本。
- `redis-integration = []` 是无额外依赖的 feature 开关，供测试侧条件编译使用，不会自动提供 Redis 服务或配置 URL。

## 函数逐项说明

本文件无具名函数。`[package]`、`[[bin]]`、`[dependencies]`、`[dev-dependencies]`、`[features]` 由 Cargo 解析，实际网络/文件 IO 在 Rust 实现而不是 manifest 执行。

## 阅读与验证提示

对照 workspace 根 `Cargo.toml`、本 crate `src/lib.rs`、`src/main.rs` 和 feature-gated 测试。可列出 `cargo metadata --no-deps --format-version 1`、`cargo test -p pm-marketdata`；Redis 集成测试需显式 feature 及合适本地环境，本次文档任务未运行。
