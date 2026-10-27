# `README.md`

源码：[README.md](../../README.md) · 原文阅读基线：`c676e9e`。本次文档工作仅另加中文阅读入口，不改变原有业务说明。

## 职责与关联

项目的根阅读入口，说明 Polymarket 数据基础设施重写的定位、目录约定、安全约束和 validator freshness 配置。它不是可执行程序或在线环境的状态证据。

## 主要内容与约束

| 段落 | 解释与关联 |
| --- | --- |
| 项目定位 | Rust 内存 mirror orderbook 是热路径权威状态；Redis 负责分发物化视图，不能把 Redis 回读当作簿记热路径。项目名包含套利，但当前 checkout 的核心交付是数据层，不代表已经实现或开启交易。 |
| Directory conventions | 介绍 core、orderbook、marketdata、validator、infra、docs、reference。原表没有列出已存在的 dashboard；完整结构见[新总览](README.md)。 |
| Security constraints | 禁止提交秘密、state、变量文件、私钥与交易凭证。模板示例不是保存生产凭证的许可；忽略规则本身不保证安全。 |
| Mirror validator freshness | 区分 exchange 数据年龄和 Redis publication 年龄。默认分别为 10 秒与 150 秒，跨源 race window 为 5 秒；quiet source 需要业务评审后显式调整。 |
| 命令示例 | `cargo run --offline -p pm-validator -- --asset TOKEN_ID --once ...` 是运行 validator 的示例，`TOKEN_ID` 必须替换。Cargo 离线只禁止构建解析联网，并不禁止启动后的 validator 请求 Redis/REST。本次没有运行该联网示例。 |
| 旧配置兼容 | 已弃用的 `--freshness-ms` / `PM_VALIDATOR_FRESHNESS_MS` 同时填两维；新配置应使用拆分参数。优先级和合法性以 [validator main](crates/pm-validator/src/main.rs.md) 为准。 |
| 部署说明 | 链接 systemd unit 与 env example；README 明确不会自动启用这些 unit。存在模板不能证明当前有服务在运行。 |

## 函数逐项说明

本文件无具名函数。代码块是使用示例，不是函数定义。

## 阅读与验证提示

- 先看[文件级总览](README.md)和[全文件索引](file-index.md)，再沿源码页面读入口、类型、状态机与测试。
- 部署与验收的历史事实以有日期的任务卡和交接记录溯源；新文档只描述当前源码，不重新宣称线上通过。
- [历史文档索引](existing-docs.md) 单独列出所有原有 `docs/` 文件，避免把设计、执行记录与实现混在一起。
