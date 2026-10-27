# `crates/pm-core/Cargo.toml`

源码：[Cargo.toml](../../../../crates/pm-core/Cargo.toml)；基线 `c676e9e`。

## 职责与关联
声明workspace中的pm-core库包，lib入口固定src/lib.rs。供其他crate共享协议/领域类型，不声明二进制。

## 主要类型与约束
version与edition继承workspace；依赖serde 1.0并启用derive、serde_json 1.0。JSON Value与派生协议模型均由这两项支持，本manifest不含网络或数据库客户端依赖。

## 函数逐项说明
本文件无具名函数；TOML字段描述构建元数据，不执行运行逻辑。

## 阅读与验证提示
结合根Cargo.toml了解workspace版本与edition；可用`cargo check -p pm-core`或`cargo test -p pm-core`，依赖实际解析版本以workspace锁文件为准。
