# `infra/aws/README.md`

源码：[infra/aws/README.md](../../../../infra/aws/README.md) · 基线 `c676e9e`。

## 职责与关联

AWS 替代镜像的操作说明，连接 Terraform、host 配置、证据审计和受控维护。不是在线状态报告。

## 主要类型与约束

仅管理替代 EC2 与专用数据卷，VPC、子网、安全组、密钥对、KMS、SSM profile 均外部输入。说明本地 state、0600 权限及离根加密备份，不允许在变量/user data/state 放业务秘密。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

文中 init/plan/apply 是操作示例，不能当作已执行。host 文件须显式安装；user_data 更新会替换实例，不能用 apply 随意追补运行主机。维护先封证据，再按依赖停启；VM 维护结束旧的严格连续 soak 窗口，须重新建立窗口。安全更新仍安装，受保护进程的重启和 OS 重启债务留给批准窗口。

## 阅读与验证提示

对照 main.tf、cloud-init.sh、polymarket-maintenance.sh 和三个门禁回归脚本；本文列出的运维命令本次均不运行。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
