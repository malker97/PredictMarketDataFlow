# `infra/aws/cloud-init.sh`

源码：[infra/aws/cloud-init.sh](../../../../infra/aws/cloud-init.sh) · 基线 `c676e9e`。

## 职责与关联

Terraform user_data 的 shell 模板，启动新主机时安装 SSH 访问与受控维护策略；不是应用发布脚本。

## 主要类型与约束

依赖 main.tf 注入七类维护脚本/配置文本；含固定 SSH 公钥身份，不在文档复制。authorized_keys 目录0700、文件0600；维护脚本0755、配置0644。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

set -eu 顺序执行：幂等追加授权公钥，安装禁止自动重启/受保护服务包脚本策略，已有不同 policy-rc.d 时拒绝覆盖并退出1，然后安装状态/维护工具与 unit，daemon-reload，显式 enable --now 状态 timer 并启动状态服务。失败可能留下前面已写入文件；无事务回滚。没有部署应用二进制、Redis、数据卷文件系统或业务 env。原模板应经 Terraform 渲染，不能直接运行。

## 阅读与验证提示

只静态对照 main.tf 的 templatefile 参数与 host 文件；不要运行 cloud-init 或该脚本。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
