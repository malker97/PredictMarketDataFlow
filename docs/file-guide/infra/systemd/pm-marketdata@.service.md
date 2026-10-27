# `infra/systemd/pm-marketdata@.service`

源码：[infra/systemd/pm-marketdata@.service](../../../../infra/systemd/pm-marketdata@.service) · 基线 `c676e9e`。

## 职责与关联

按source实例化的marketdata daemon参考unit；deploy.sh安装模板并可显式restart，默认不start/enable。

## 主要类型与约束

%i用于env路径/syslog，Environment=PM_MD_SOURCE=%i为权威source。simple/DynamicUser，共享pm-reference-audit组、StateDirectory和WorkingDirectory为pm-marketdata；证据目录显式可写。network-online为Wants/After；300秒启动限流5次。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

on-failure每10秒重试，SIGTERM最多120秒停机排空；journal、UMask0007让setgid证据文件对共享组可写，支撑DynamicUser换UID后继续追加。NoNewPrivileges/PrivateTmp/ProtectHome/ProtectSystem=strict缩小写入边界。Install故意无WantedBy，安装≠开机启用；额外rollover drop-in会改变Restart/停止上限，须单独审查。

## 阅读与验证提示

对照sysusers/tmpfiles、env样例、deploy.sh及recording-epoch-rollover.conf；不运行systemctl。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
