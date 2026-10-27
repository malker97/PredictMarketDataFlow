# `infra/aws/host/polymarket-policy-rc.d`

源码：[infra/aws/host/polymarket-policy-rc.d](../../../../../infra/aws/host/polymarket-policy-rc.d) · 基线 `c676e9e`。

## 职责与关联

Debian 软件包服务生命周期拦截策略，由 cloud-init 安装并链接为 /usr/sbin/policy-rc.d。

## 主要类型与约束

位置参数1是服务名，参数2是动作，缺省空串；保护 marketdata/validator 模板、soak validator、dashboard、redis/redis-server 各别名。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

对 start/stop/force-stop/restart/try-restart/reload/force-reload 输出拒绝原因并退出101；其他服务或 status 等非变更动作退出0。只约束遵守 Debian policy 的包脚本，不限制直接 systemctl。set -eu，但没有具名 shell 函数。

## 阅读与验证提示

对照 test_maintenance_policy.sh 的服务×动作矩阵；本次不运行策略或安装链接。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
