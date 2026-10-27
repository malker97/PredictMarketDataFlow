# `Cargo.toml`

源码：[Cargo.toml](../../Cargo.toml) · 阅读基线：`c676e9e`。

## 职责与关联

仓库根是 Cargo **虚拟 workspace**，不是单独的 Rust package。它把 `crates/` 的成员统一构建、测试并共享根目录的依赖锁文件。

## 主要字段与约束

| 字段 | 当前值与含义 |
| --- | --- |
| `[workspace].members` | `["crates/*"]`：以 glob 收纳五个成员，具体包名和依赖在各自的 manifest 中声明。新增匹配目录时应确认其确实是合法 crate。 |
| `[workspace].resolver` | `"2"`：使用 Cargo feature resolver v2，减少开发/构建依赖等不同上下文间不必要的 feature 合并。不是 Rust edition 或锁文件版本。 |
| `[workspace.package].version` | `"0.1.0"`：成员通过 `version.workspace = true` 继承；根文件不生成单独的软件包。 |
| `[workspace.package].edition` | `"2021"`：成员通过 `edition.workspace = true` 继承。不是最低 Rust 编译器版本声明。 |

成员分别是 [pm-core](crates/pm-core/Cargo.toml.md)、[pm-orderbook](crates/pm-orderbook/Cargo.toml.md)、[pm-marketdata](crates/pm-marketdata/Cargo.toml.md)、[pm-validator](crates/pm-validator/Cargo.toml.md)、[pm-dashboard](crates/pm-dashboard/Cargo.toml.md)。根 manifest 没有 `[workspace.dependencies]`、显式 `rust-version` 或 release profile 覆盖。

## 函数逐项说明

本文件无具名函数。

## 阅读与验证提示

- [Cargo.lock](Cargo.lock.md) 锁定解析出的精确版本；各成员 manifest 声明兼容范围及 features。
- `cargo metadata --offline --no-deps --format-version 1` 可检查实际成员和 target；`--offline` 仍依赖本地已有缓存。
- 全部生产、集成及 example target 的本地验证入口为 `cargo test --workspace --all-targets --offline`。这不等于运行受 feature 控制的真实 Redis 集成测试，更不代表实盘 soak 验收。
