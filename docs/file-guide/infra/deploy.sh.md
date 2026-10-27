# `infra/deploy.sh`

源码：[infra/deploy.sh](../../../infra/deploy.sh) · 基线 `c676e9e`。

## 职责与关联

marketdata 安装入口，复用 deploy-preflight.sh 的原生 Linux 构建/目标预检。

## 主要类型与约束

--host 必填；--dry-run 仅打印；只有 --restart 搭配 --source crypto-hourly 或 daily-temperature 才允许重启；错误参数退出2。set -euo pipefail 让构建、上传或远端安装失败停止后续流程。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `usage` <!-- source-fn: usage@4 --> | 4 | 无参数 → 帮助文本/成功状态 | 输出参数、原生构建限制和安装不自动启动的约定；不会触发构建或远端命令。 |

### 顶层流程与边界

先验证参数与平台，离线 release 构建并验 ELF；再经 SSH/rsync 上传二进制、unit/env 示例和证据 sysusers/tmpfiles。远端先建组和证据目录，再替换二进制/unit、daemon-reload；默认不 start/restart/enable，且只安装 env 示例，不创建真正实例 env。显式 restart 最后发生；写入会覆盖安装文件，没有完整回滚事务。dry-run 在非Linux主机仍拒绝，在Linux仅用uname而不验证真实远端/Rust/ELF。

## 阅读与验证提示

相关回归 `bash infra/test_deploy.sh`（仅列出，本次不运行）；阅读 deploy-preflight.sh 与 systemd unit。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
