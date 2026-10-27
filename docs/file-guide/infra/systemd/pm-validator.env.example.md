# `infra/systemd/pm-validator.env.example`

源码：[infra/systemd/pm-validator.env.example](../../../../infra/systemd/pm-validator.env.example) · 基线 `c676e9e`。

## 职责与关联

validator环境模板，关联同source实例；支持catalog或显式assets二选一。

## 主要类型与约束

默认CATALOG_SOURCE=crypto-hourly，ASSETS仅注释示例。catalog启动必须有效非空/新鲜，临时刷新失败保留最后合法集合；Redis/CLOB为只读比较来源。OUTPUT相对工作目录写validation.jsonl；REFERENCE_FORK_OUTPUT独立append-only且只接受catalog模式。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

证据根必须规范逐字匹配publisher，unit只读挂载。证据freshness90秒、pending16、scan64GiB、重试1秒至60秒、最长pending12h/attempt1；校验30秒/摘要60秒、30h软期限（0关闭，排空时继续raw checks）。exchange10秒与publication150秒分离，race5秒，Redis2秒/REST15秒；旧FRESHNESS_MS兼容fallback可被新值覆盖，应去掉旧wrapper参数。env建议0600，不提交密码。

## 阅读与验证提示

对照pm-validator@.service、AWS host env的8秒exchange override与audit-validator-rounds.py；本次不运行validator。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
