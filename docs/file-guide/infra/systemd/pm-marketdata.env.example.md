# `infra/systemd/pm-marketdata.env.example`

源码：[infra/systemd/pm-marketdata.env.example](../../../../infra/systemd/pm-marketdata.env.example) · 基线 `c676e9e`。

## 职责与关联

marketdata 所有主要运行参数的通用样例，按source复制到/etc/pm-marketdata，实例名权威设置PM_MD_SOURCE。

## 主要类型与约束

PM_MD_CONFIG可给flat TOML，PM_MD_*覆盖文件。crypto symbols默认四币；Gamma分页limit500/max pages20/20秒超时（limit不是实际返回量）。WS包含稳定期60秒、ping10秒、入站30秒、操作15秒、close1秒、批finalize50毫秒、initial dump/level/custom feature。CLOB15秒超时。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

Redis URL空默认不发布但仍内存摄取/录制；队列1024、coalesce2毫秒，snapshot/top/health TTL与republish/heartbeat分别管理状态寿命和刷新，重试100毫秒至30秒，退役settle30秒/24小时。证据根规范路径须与validator逐字一致，rotation256MiB、队列8192；discovery窗口按source、周期60秒及WS/discovery退避；resync并发8/最多3次/请求预算100每秒，REST audit1秒并需5秒稳定确认。指标窗口1024/摘要30秒，可选SLO空表示不告警；health失败阈值和dirty时限独立，日志json。所有时间后缀区分秒/毫秒/微秒，不能混用；建议env0600且无密码。

## 阅读与验证提示

对照pm-marketdata@.service、AWS host env覆盖和validator共享证据根；无需运行daemon即可静态比较键名，示例不证明当前配置生效。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
