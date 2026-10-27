# `crates/pm-validator/Cargo.toml`

源码：[Cargo.toml](../../../../crates/pm-validator/Cargo.toml)，基线 `c676e9e`。

## 职责与关联

声明独立只读校验 crate `pm-validator`，既提供 `src/lib.rs` 的库，也显式提供 `src/main.rs` 的同名二进制。工作区根 manifest 提供版本与 Rust edition；CLI 负责调度、配置和打开报告文件，本 manifest 本身不运行网络请求。

## 主要类型与约束

| 字段/依赖 | 含义与边界 |
| --- | --- |
| `package.name` | crate 和默认库标识；版本、edition 继承 workspace，不在这里另行固定。 |
| `[[bin]]` | `pm-validator` 对应 `src/main.rs`，不是本任务中的引擎文件。 |
| `pm-core` | 路径依赖，提供 REST 订单簿、价格、数量等类型。 |
| `pm-orderbook` | 路径依赖，独立重算 summary hash，复用链容量和派生证明 TTL 常量。 |
| `redis` | 0.27.6，启用 `tokio-comp` 异步客户端；是否只读由调用实现保证，不是依赖声明提供权限隔离。 |
| `reqwest` | 0.12，关闭默认 features，启用 rustls TLS 与 JSON。REST client 禁止重定向并使用请求超时。 |
| `serde` / `serde_json` | derive 序列化、Redis 文档解码和 JSONL 报告；各对象的 schema 版本独立管理。 |
| `sha1` / `sha2` | 0.10，分别服务原始记录校验及稳定证据范围/归档摘要等用途，不表示所有 hash 都用同一算法。 |
| `thiserror` | 2.0，类型化错误及展示文本。 |
| `tokio` | 1.53，`full` 和 `test-util`；并行源读取、锁、超时及测试运行时均依赖它。 |

## 函数逐项说明

本文件无具名函数。也没有独立 `[dev-dependencies]`；集成测试使用当前 dependencies。

## 阅读与验证提示

先读 `src/lib.rs` 的导出，再读 `src/clients.rs`、`src/validator.rs` 和 `src/report.rs`；`tests/validator.rs` 展示无服务注入测试。可在仓库根运行 `cargo metadata --no-deps --format-version 1` 或 `cargo test -p pm-validator --test validator`（此处仅列命令，文档交付不执行测试）。依赖版本要求不等于 lockfile 中的最终解析版本，也不代表任何服务当前在线。
