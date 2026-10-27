# `infra/systemd/pm-recording-retention.env.example`

源码：[infra/systemd/pm-recording-retention.env.example](../../../../infra/systemd/pm-recording-retention.env.example) · 基线 `c676e9e`。

## 职责与关联

按source覆盖retention worker策略的样例；默认审计dry-run，删数据必须显式--apply。

## 主要类型与约束

MAX_AGE_SECS=604800、MAX_MANAGED_BYTES=53687091200（50GiB），MIN_CLOSED_AGE_SECS=86400保护最近24h closed epochs。LOW/HIGH/HARD百分比分别70/75/90；MODE只能--dry-run或--apply。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

年龄与字节先到者生效，不是保证保存7天；apply在75%压力时删最旧合格closed epochs直到实际使用<=70%。active/受保护/legacy占用可能阻止达标，状态报告且apply退出1；根层legacy证据不自动收养或删除。本页不运行删除器。

## 阅读与验证提示

对照pm-recording-retention@.service/timer以及worker二进制实现；先审dry-run再批准应用是操作要求，不是本次执行。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
