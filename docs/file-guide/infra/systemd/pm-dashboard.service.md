# `infra/systemd/pm-dashboard.service`

源码：[infra/systemd/pm-dashboard.service](../../../../infra/systemd/pm-dashboard.service) · 基线 `c676e9e`。

## 职责与关联

巡检dashboard的systemd服务参考unit；deploy-dashboard.sh安装后只daemon-reload，不启动或启用。

## 主要类型与约束

simple、DynamicUser；必需/etc/pm-dashboard/dashboard.env，ExecStart为/usr/local/bin/pm-dashboard。Wants network-online，After network-online/Redis/crypto-hourly marketdata，仅排序不等于Requires后两服务；300秒内最多5次启动。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

on-failure、10秒重试、SIGTERM/30秒停止；日志进journal，UMask0027、NoNewPrivileges/PrivateTmp/ProtectHome/strict只读系统。Install无WantedBy，LAN开放由操作者决定；不能称仓库unit已启用。

## 阅读与验证提示

对照env示例与deploy-dashboard.sh；只静态核对EnvironmentFile和依赖，未运行systemctl。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
