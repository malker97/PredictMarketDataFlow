# `infra/deploy-dashboard.sh`

源码：[infra/deploy-dashboard.sh](../../../infra/deploy-dashboard.sh) · 基线 `c676e9e`。

## 职责与关联

dashboard 安装入口，和 marketdata 部署共用预检但不安装证据目录配置。

## 主要类型与约束

仅接收必填 --host、可选 --dry-run 与帮助；无 restart/start/enable 选项，参数错误退出2。set -euo pipefail 传播预检/构建/SSH失败。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `usage` <!-- source-fn: usage@4 --> | 4 | 无参数 → 标准输出 | 打印 host/dry-run 用法和仅安装、不启动或启用的限制；无远端副作用。 |

### 顶层流程与边界

原生 Linux 同架构预检与离线构建、ELF验证后，上传 binary/unit/env example，远端建 /etc/pm-dashboard、安装并 daemon-reload。不会创建真正 dashboard.env，不会开放端口或启动服务；失败可能留下部分文件。dry-run 不连接主机或构建，不等于已完成目标验证。

## 阅读与验证提示

对照 deploy-preflight.sh 与 test_deploy.sh；只列回归命令 `bash infra/test_deploy.sh`，本次不执行。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
