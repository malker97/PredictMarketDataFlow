# `infra/aws/host/crypto-hourly-validator.env`

源码：[infra/aws/host/crypto-hourly-validator.env](../../../../../infra/aws/host/crypto-hourly-validator.env) · 基线 `c676e9e`。

## 职责与关联

AWS validator 的 catalog 模式与 append-only 输出策略。

## 主要类型与约束

CATALOG_SOURCE=crypto-hourly；本机 Redis、公用 CLOB；OUTPUT 与 REFERENCE_FORK_OUTPUT 写入 validator 状态目录。EVIDENCE_DIR 是共享规范根，FRESHNESS_MS=90000；pending16、scan64GiB、重试1秒至60秒、pending age12小时、scan attempts1。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

校验周期30秒、摘要60秒，软运行上限108000秒；exchange freshness8秒、publication150秒、race5秒，Redis超时2秒、REST15秒。与通用示例10秒 exchange freshness 不同，应作为部署选择而非全局默认。只提供配置，不代表已启动或已有有效证据。

## 阅读与验证提示

对照 pm-validator.env.example、pm-validator@.service、audit-validator-rounds.py；需先建共享组与只读证据根。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
