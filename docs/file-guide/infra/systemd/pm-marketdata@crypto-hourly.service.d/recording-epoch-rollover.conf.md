# `infra/systemd/pm-marketdata@crypto-hourly.service.d/recording-epoch-rollover.conf`

源码：[infra/systemd/pm-marketdata@crypto-hourly.service.d/recording-epoch-rollover.conf](../../../../../infra/systemd/pm-marketdata@crypto-hourly.service.d/recording-epoch-rollover.conf) · 基线 `c676e9e`。

## 职责与关联

crypto-hourly实例的受控epoch滚动drop-in，只有安装到对应systemd目录并reload才覆盖基础unit。

## 主要类型与约束

RuntimeMaxSec=30h；Restart=always覆盖基础on-failure，TimeoutStopSec=10m覆盖120秒。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

运行满30h要求按SIGTERM停止并给证据writer排空/close manifest留时间，再启动新单调编号epoch；注释指出resync退避可能达5分钟。显式systemctl stop仍压过自动restart。不能从参考文件推断线上已装或保证任何负载下都能成功flush。

## 阅读与验证提示

对照pm-marketdata@.service、validator的30h软期限和retention对closed epoch的要求；不执行滚动或安装。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
