# `infra/systemd/pm-maintenance-status.service`

源码：[infra/systemd/pm-maintenance-status.service](../../../../infra/systemd/pm-maintenance-status.service) · 基线 `c676e9e`。

## 职责与关联

运行maintenance-status.sh已安装副本的oneshot参考unit，供同名timer触发。

## 主要类型与约束

After local-fs与apt-daily-upgrade仅提供排序；ExecStart=/usr/local/libexec/pm-maintenance-status。RuntimeDirectory创建/run/polymarket-maintenance，0755且RuntimeDirectoryPreserve=yes，避免oneshot变inactive后status被删除。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

UMask0022与NoNewPrivileges/PrivateTmp/ProtectHome/ProtectSystem=strict；RuntimeDirectory是允许的运行写目录。不执行重启，只发布重启债务；本文件没有Install启用目标，cloud-init会显式启动它并启用timer，仓库存在本身不证明运行。

## 阅读与验证提示

对照maintenance-status.sh、timer和test_maintenance_policy.sh的preserve断言。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
