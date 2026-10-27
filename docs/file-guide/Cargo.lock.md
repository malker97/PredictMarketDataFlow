# `Cargo.lock`

源码：[Cargo.lock](../../Cargo.lock) · 阅读基线：`c676e9e`。

## 职责与关联

Cargo 自动生成的 workspace 依赖锁文件，使不同机器在 manifest 约束下使用相同的依赖解析结果。它是构建输入，不是应用配置；通常应由 Cargo 更新，而不是手工修改校验和或依赖列表。

## 主要结构与约束

基线使用锁文件格式 **v4**，共有 **189 个 package 记录**：五个本地 workspace 包与 184 个 registry package 记录。同一包名的不同版本是不同记录，189 不是去重后的 crate 名数。

| 字段/内容 | 含义 |
| --- | --- |
| `version = 4` | 锁文件格式版本，和应用版本 `0.1.0` 无关。 |
| `[[package]]` 的 `name`、`version` | 一条解析后的包身份及精确版本。 |
| `source` | registry 包的来源；五个本地 workspace 包没有 registry source。 |
| `checksum` | registry 发布包的校验值；不是本仓库源码、生产 binary 或录制数据的 SHA。 |
| `dependencies` | 锁定的依赖边；同名多版本时用版本等身份信息消歧。它不代替 manifest 中的直接依赖/features 声明。 |
| 五个 `pm-*` 包 | 当前均为 `0.1.0`；继承根 manifest 的版本，路径依赖在各 crate 的 `Cargo.toml` 中定义。 |

主要依赖族包括 Tokio 异步运行时、Serde/JSON、Reqwest/rustls HTTP、tokio-tungstenite WebSocket、Redis 客户端、tracing，以及用于 book hash 和证据摘要的 SHA 实现。具体功能由调用代码和启用的 features 决定，不能仅凭锁文件推断程序运行行为。

## 函数逐项说明

本文件无具名函数。

## 阅读与验证提示

- [根 manifest](Cargo.toml.md) 负责成员选择；成员 manifest 负责版本范围；本文件记录完整解析结果。
- `cargo metadata --locked --offline --format-version 1` 可检查依赖图；未缓存的依赖会导致离线失败。
- `--offline` 不检查生产服务，`--locked` 不代表依赖无漏洞；本次文档工作没有升级依赖或进行供应链安全审计。
