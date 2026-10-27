# `infra/aws/host/99-polymarket-unattended-upgrades`

源码：[infra/aws/host/99-polymarket-unattended-upgrades](../../../../../infra/aws/host/99-polymarket-unattended-upgrades) · 基线 `c676e9e`。

## 职责与关联

APT unattended-upgrades drop-in，由 cloud-init 安装到 apt.conf.d。

## 主要类型与约束

Automatic-Reboot 与 Automatic-Reboot-WithUsers 均为 false；不改更新周期、允许源或包黑名单。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

只阻止无人值守自动 OS 重启，不拦管理员手动 reboot，也不独自阻止服务重启；需配合 needrestart 和 policy-rc.d。

## 阅读与验证提示

对照 test_maintenance_policy.sh 的静态断言及 cloud-init.sh 安装路径。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
