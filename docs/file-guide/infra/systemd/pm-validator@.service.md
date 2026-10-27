# `infra/systemd/pm-validator@.service`

源码：[infra/systemd/pm-validator@.service](../../../../infra/systemd/pm-validator@.service) · 基线 `c676e9e`。

## 职责与关联

按source隔离状态的只读Redis/CLOB镜像validator参考unit。

## 主要类型与约束

simple/DynamicUser加入pm-reference-audit；StateDirectory/WorkingDirectory为pm-validator-%i，必需EnvironmentFile=/etc/pm-validator/%i.env，ExecStart为pm-validator。证据根ReadOnlyPaths，输出写自身状态目录；仅Wants/After network-online，无Redis强依赖。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

Restart=always每10秒重试，300秒最多5次启动；SIGTERM/120秒停机，stdout=null、stderr journal，结构化结果依赖OUTPUT而非stdout。UMask0027及NoNewPrivileges/PrivateTmp/ProtectHome/strict系统保护。Install无WantedBy，要求审查资产与freshness后显式start/可选启动目标配置；不能称已启用。

## 阅读与验证提示

对照env样例、sysusers/tmpfiles、host/storage.conf和collector选取run的规则；本次不查询systemd。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
